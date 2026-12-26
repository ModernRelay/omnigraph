//! Lowers a read `BoundPlan` to one DataFusion physical plan with the plan's
//! shape: every read node builds exactly one operator, and the lowered tree's
//! children are the node's inputs' operators. Relational nodes other than the
//! aggregate use omnigraph's operators too, so every operator counts its polls
//! and charges what it allocates; the aggregate is DataFusion's `AggregateExec`
//! over GQ expressions. A scan's `RankedAccess` and the bound values
//! parameterize its `ScanExec`; the `Pass` says how this pass widens or
//! prefilters it.

use std::collections::HashMap;
use std::sync::Mutex;

use super::planned_scans::PlannedScans;

use arrow_array::{Array, StringArray};
use arrow_schema::{Schema, SchemaRef};
use datafusion::datasource::sink::DataSinkExec;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::execution_plan::EmissionType;
use futures::StreamExt;
use omnigraph_compiler::ir::core::ScoreKind;
use omnigraph_compiler::ir::{DeltaClass, SubqueryPredicate};
use omnigraph_compiler::query::file::LoadStmtMode;
use omnigraph_compiler::traversal::EDGE_TYPE_COLUMN;
use omnigraph_planner::logical::{EDGE_TYPE_MEMBER, IDENTITY_MEMBER};
use omnigraph_planner::{
    Accumulator, AggregateFields, AntiJoinStrategy, BoundPlan, ColumnRef, ContainsJoinFields,
    CorrelateFields, CsvSourceFields, DeltaSourceFields, ExpandFields, FragmentWriteFields,
    FuseFields, HashJoinFields, HydratedBinding, Lower, NodeId, PhysicalNode, PhysicalPlan,
    PipelineShape, PlanError, Predicate, ROW_ADDRESS_PREFIX, RankedAccess, RuntimeFilterKind,
    RuntimeFilterSpec, ScanInput, ScanSpec, SideId, SortMergeJoinFields, ValidateFields,
    ValueTable, outer_scan_of,
};

use super::adapters::{FloatIdentityKey, GqProjectionExpr, LoweringId, Projected};
use super::collect_aggregate::{CollectUdaf, Finish};
use super::exact_aggregate::{
    EXACT_CARRIER, ExactFloatUdaf, ExactIntegerAvgUdaf, ExactIntegerUdaf,
};
use super::operators::{
    AntiJoinMaskExec, CatalogueExec, Choices, ContainsJoinExec, CorrelateExec, CorrelateGroup,
    CorrelateOuter, CorrelateRead, CrossJoinExec, CsvSourceExec, ExpandExec, ExpandExecution,
    ExpandStep, FilterExec, FuseExec, FuseMethod, GraphEnv, HashJoinExec, HydrateExec, KeptByKeys,
    LanceFragmentSink, LetExec, LimitExec, LookupSpec, MetadataCountExec, OptionalJoinExec,
    OuterReferenceExec, OuterSlot, PassChoices, ProjectionExec, RuntimeFilterSlot, ScanExec,
    ScanSource, ScoreExec, SortExec, SortKey, TargetCutExec, TypeOrder, UnionExec, ValidateExec,
    fresh_tag_column, tagged_schema,
};
use super::*;
use crate::loader::LoadMode;
use crate::loader::csv::target_arrow_schema;
use crate::validate::load::{JudgedSide, JudgedTable, RepeatRule, Report, WriteJudge};

type Plan = Arc<dyn ExecutionPlan>;
/// Named physical expressions: an aggregate's group keys or a projection.
type NamedExprs = Vec<(Arc<dyn PhysicalExpr>, String)>;

/// The prefix of a column the return projection carries for the sort above
/// it and the sort drops; no GQ alias or `binding.property` name starts with
/// it.
pub(super) const HIDDEN: &str = "~";

pub(super) struct Lowering<'a> {
    pub(super) plan: &'a PhysicalPlan,
    pub(super) values: &'a ValueTable,
    /// The graph storage the stored-type scans, counts, hydrations and
    /// traversals read; `None` under the catalogue-only scope.
    pub(super) snapshot: Option<&'a Snapshot>,
    pub(super) graph_index: &'a Arc<GraphIndexHandle>,
    pub(super) catalog: &'a Arc<Catalog>,
    pub(super) load: Option<&'a LoadFacts>,
    /// The Lance plans planning built, for the lowered scans to take.
    pub(super) planned: &'a PlannedScans,
}

pub(super) struct Lowered {
    pub(super) root: Plan,
    /// The one operator of every live node, the tree `root` heads.
    pub(super) operators: HashMap<NodeId, Plan>,
    /// What each nearest scan reported in this pass, by plan node: the
    /// overfetch ladder's input and the run's probe decisions.
    pub(super) report: Arc<Mutex<ScanReports>>,
    /// The run-time choices the pass's operators made at their declared
    /// switches.
    pub(super) choices: Arc<PassChoices>,
    /// The in-memory filter applications of the tree, one per conjunct.
    in_memory_filters: usize,
}

impl Lowered {
    /// Count this tree's in-memory filters, once per execution of it.
    pub(super) fn record_in_memory_filters(&self) {
        for _ in 0..self.in_memory_filters {
            crate::instrumentation::record_in_memory_filter();
        }
    }
}

/// What every operator of one lowering shares; the graph environment only
/// when the lowering has storage.
struct Scope {
    id: LoweringId,
    env: Option<Arc<GraphEnv>>,
    ctx: Arc<ProjectionContext>,
}

impl Scope {
    fn env(&self, what: &str) -> Lowers<Arc<GraphEnv>> {
        self.env
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| super::no_graph_storage(what).into())
    }
}

impl<'a> Lowering<'a> {
    /// `bound` lowered under `context`.
    pub(super) fn new(bound: &'a BoundPlan, context: &'a EngineContext<'a>) -> Self {
        Self {
            plan: &bound.plan,
            values: &bound.values,
            snapshot: context.snapshot,
            graph_index: &context.graph_index,
            catalog: context.catalog,
            load: context.load,
            planned: &context.planned,
        }
    }

    /// What an exact lexical scan of this lowering reads.
    fn lexical_source(&self) -> super::lexical::LexicalSource {
        super::lexical::LexicalSource::new(self.snapshot, self.catalog, self.params())
    }

    /// The expressions of node `id` with their full-text calls read as
    /// membership columns, and those columns, which the node's operator
    /// answers when it runs.
    fn lexical(
        &self,
        id: NodeId,
        exprs: &[IRExpr],
    ) -> Result<(Vec<IRExpr>, Option<Arc<super::lexical::LexicalColumns>>)> {
        self.lexical_source().columns(self.plan, id, exprs)
    }

    fn node(&self, id: NodeId) -> Result<&'a PhysicalNode> {
        self.plan.node(id).ok_or_else(|| {
            OmniError::manifest_internal(format!("physical node {id} is a tombstone"))
        })
    }

    /// The snapshot a storage-reading node needs, or the catalogue-only
    /// refusal naming `what`.
    fn snapshot(&self, what: &str) -> Result<&'a Snapshot> {
        self.snapshot.ok_or_else(|| super::no_graph_storage(what))
    }

    fn params(&self) -> &'a Arc<ParamMap> {
        &self.values.params
    }

    /// The ids the filtered far scan `node` keeps, for a pre-pass before the
    /// tree runs: the scan lowered alone and drained for its id column;
    /// `None` past `cap` rows, a set the gate would not admit anyway.
    pub(super) async fn far_scan_ids(
        &self,
        node: NodeId,
        ctx: &QueryContext,
        cap: usize,
    ) -> Result<Option<Vec<String>>> {
        let PhysicalNode::Scan {
            source: ScanInput::Table,
            spec,
            ranked: None,
            ..
        } = self.node(node)?
        else {
            return Err(OmniError::manifest_internal(format!(
                "far scan {node} is not an unranked table scan"
            )));
        };
        let source = ScanSource::Table {
            mode: Box::new(SearchMode::default()),
            report: Arc::new(Mutex::new(ScanReports::default())),
            node,
        };
        let id_column = self.lookup(spec)?.id_column();
        let scan: Plan = Arc::new(self.scan(source, spec)?);
        let mut stream = scan
            .execute(0, ctx.task_ctx())
            .map_err(|error| ctx.classify(error))?;
        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|error| ctx.classify(error))?;
            let column = batch
                .column_by_name(&id_column)
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "far scan {node} returned no `{id_column}` string column"
                    ))
                })?;
            for id in column.iter().flatten() {
                if ids.len() >= cap {
                    return Ok(None);
                }
                ids.push(id.to_string());
            }
        }
        Ok(Some(ids))
    }

    /// The whole tree for one pass, executable under the query's context.
    pub(super) fn lower_query(&self, pass: &Pass) -> Result<Lowered> {
        super::typed_value::validate_plan_values(self.plan, self.params(), self.catalog)?;
        let mut walk = Walk::new(self, pass);
        let root = self
            .plan
            .lower(&mut walk)
            .map_err(|LowerError(error)| error)?;
        if let Some(scan) = walk.runtime_filters.keys().min() {
            return Err(OmniError::manifest_internal(format!(
                "scan {scan} carries a runtime filter no contains join fills"
            )));
        }
        Ok(Lowered {
            root,
            operators: walk.operators,
            report: walk.report,
            choices: walk.choices,
            in_memory_filters: walk.in_memory_filters,
        })
    }

    /// The `SearchMode` scan `id` runs under in `pass`: the plan's ranking
    /// with its bound query value, widened or prefiltered as the pass says.
    fn search_mode(
        &self,
        id: NodeId,
        spec: &ScanSpec,
        ranked: &RankedAccess,
        pass: &Pass,
    ) -> Result<SearchMode> {
        let mut mode = SearchMode {
            answer_proven_empty: pass.is_proven_empty(id),
            eligible_ids: pass.eligible(id).cloned(),
            ..SearchMode::default()
        };
        let vector = self.values.vectors.get(&id).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "the nearest scan {id} of `{}` has no bound query vector",
                spec.table.type_key
            ))
        })?;
        let k = ranked.fetch.ok_or_else(|| {
            OmniError::manifest("a nearest scan needs its window `k`".to_string())
        })?;
        let rung = pass.rung(id);
        mode.nearest = Some(NearestTarget {
            property: ranked.property.clone(),
            vector: vector.clone(),
            k: rung.map_or(k, |rung| rung.k),
        });
        mode.ann_probe_budget = match rung {
            Some(rung) => rung.maximum,
            None => ranked.nprobes,
        };
        mode.nearest_exact = rung.is_some_and(|rung| rung.exact);
        mode.nearest_policy = ranked.policy;
        Ok(mode)
    }

    /// The type, binding and projection a scan of `spec` reads, the part of
    /// a lookup that needs no storage.
    fn lookup_columns(&self, spec: &ScanSpec) -> Result<ScanColumnsSpec> {
        let binding = spec.binding.as_deref().ok_or_else(|| {
            OmniError::manifest_internal(
                "a read plan's scan is bound to a match variable".to_string(),
            )
        })?;
        let type_name = spec
            .table
            .type_key
            .strip_prefix("node:")
            .unwrap_or(&spec.table.type_key);
        Ok(ScanColumnsSpec {
            type_name: type_name.to_string(),
            binding: binding.to_string(),
            projection: spec
                .projection
                .as_ref()
                .map(|columns| NeededColumns(columns.iter().cloned().collect())),
        })
    }

    /// What a scan of `spec` reads: the destination type, the binding, the
    /// pushed filters and the projection, on either side of a hash join too.
    fn lookup(&self, spec: &ScanSpec) -> Result<LookupSpec> {
        let ScanColumnsSpec {
            type_name,
            binding,
            projection,
        } = self.lookup_columns(spec)?;
        Ok(LookupSpec {
            type_name,
            binding,
            filters: spec
                .filter
                .as_ref()
                .map(Predicate::gq_filters)
                .unwrap_or_default(),
            projection,
            params: Arc::clone(self.params()),
            snapshot: self
                .snapshot(&format!("the scan of `{}`", spec.table.type_key))?
                .clone(),
            catalog: Arc::clone(self.catalog),
        })
    }

    fn scan(&self, mut source: ScanSource, spec: &ScanSpec) -> Result<ScanExec> {
        if let ScanSource::Table { mode, .. } = &mut source {
            mode.scalar_index = spec
                .access
                .as_ref()
                .and_then(|access| access.use_scalar_index());
        }
        let lookup = self.lookup(spec)?;
        ScanExec::try_new(
            source,
            lookup.type_name,
            lookup.binding,
            lookup.filters,
            lookup.projection,
            lookup.params,
            lookup.snapshot,
            lookup.catalog,
        )
        .map(|scan| scan.with_planned_scans(self.planned.clone()))
    }

    /// The edge the bulk CSR degree answers for a row-count block: one
    /// single-hop, filter-free, unbound expand from the outer binding (by id
    /// lookup, hash join, or no scan of its end); an undirected edge only for
    /// an existence test.
    fn bulk_row_count(
        &self,
        inner: NodeId,
        outer_var: &str,
        predicate: &SubqueryPredicate,
    ) -> Result<Option<(String, Direction)>> {
        if !predicate.is_row_count() {
            return Ok(None);
        }
        let inner = match self.node(inner)? {
            PhysicalNode::Scan {
                source: ScanInput::Dependent { input },
                spec,
                ..
            } if spec.filter.is_none() => *input,
            PhysicalNode::HashJoin { probe, build, .. }
                if matches!(
                    self.node(*build)?,
                    PhysicalNode::Scan { spec, .. } if spec.filter.is_none()
                ) =>
            {
                *probe
            }
            // A destination nothing reads beyond its identity has no scan.
            PhysicalNode::Expand { .. } => inner,
            _ => return Ok(None),
        };
        Ok(match self.node(inner)? {
            PhysicalNode::Expand {
                input,
                src,
                edges,
                policy,
                min_hops,
                max_hops,
                edge_binding: None,
                ..
            } if src == outer_var
                && *min_hops == 1
                && max_hops.unwrap_or(1) == 1
                && !matches!(policy, omnigraph_planner::ExpandPolicy::Budgeted)
                && matches!(self.node(*input)?, PhysicalNode::OuterReference { .. }) =>
            {
                edges
                    .named()
                    .filter(|member| {
                        member.direction != Direction::Both || predicate.is_existence_test()
                    })
                    .map(|member| (member.edge_type.clone(), member.direction))
            }
            _ => None,
        })
    }

    fn projection(&self, projected: Projected, scope: &Scope) -> Arc<dyn PhysicalExpr> {
        Arc::new(GqProjectionExpr::new(
            projected,
            Arc::clone(self.params()),
            Arc::clone(&scope.ctx),
            scope.id,
        ))
    }

    /// The `Sort` that consumes node `id`, when one does: the projection
    /// below it carries the sort's columns hidden.
    fn sort_above(&self, id: NodeId) -> Option<(&'a [IROrdering], &'a [ColumnRef])> {
        match self
            .plan
            .parent_of(id)
            .and_then(|parent| self.plan.node(parent))
        {
            Some(PhysicalNode::Sort {
                order_by, tiebreak, ..
            }) => Some((order_by.as_slice(), tiebreak.as_slice())),
            _ => None,
        }
    }

    /// The rows of the `Limit` directly over the projection over scan `id`:
    /// the scan sends its first batch once it has that many rows instead of
    /// gathering a full batch. Batch size never changes which rows reach the
    /// limit, only how many are read before it stops.
    fn limit_over_scan(&self, id: NodeId) -> Option<usize> {
        let projection = self.plan.parent_of(id)?;
        let Some(PhysicalNode::Projection { .. }) = self.plan.node(projection) else {
            return None;
        };
        match self.plan.node(self.plan.parent_of(projection)?)? {
            PhysicalNode::Limit { rows, .. } => Some(*rows),
            _ => None,
        }
    }

    /// The bindings a `HydrateColumns` over node `id` (through the `Sort`s
    /// and the `Limit` above it) fetches: the projection skips their columns
    /// and carries each binding's row address instead.
    fn hydration_above(&self, mut id: NodeId) -> &'a [HydratedBinding] {
        while let Some(parent) = self.plan.parent_of(id) {
            match self.plan.node(parent) {
                Some(PhysicalNode::Sort { .. } | PhysicalNode::Limit { .. }) => id = parent,
                Some(PhysicalNode::HydrateColumns { bindings, .. }) => return bindings,
                _ => break,
            }
        }
        &[]
    }
}

/// The engine's error with the planner walk's own refusals folded in.
pub(super) struct LowerError(OmniError);

impl From<OmniError> for LowerError {
    fn from(error: OmniError) -> Self {
        Self(error)
    }
}

impl From<PlanError> for LowerError {
    fn from(error: PlanError) -> Self {
        Self(OmniError::manifest_internal(error.to_string()))
    }
}

type Lowers<T> = std::result::Result<T, LowerError>;

/// The cut the plan declares over `node`'s input; none for a source, which
/// has no input to hold, or a `FragmentWrite`, whose `DataSinkExec` inherits
/// its input's emission.
fn declared_shape(node: &PhysicalNode) -> Option<PipelineShape> {
    let sink = matches!(node, PhysicalNode::FragmentWrite { .. });
    (!sink && !node.inputs().is_empty()).then(|| node.shape())
}

/// `Breaker` is `EmissionType::Final` and `Streaming` is `Incremental`; any
/// other pairing is refused, naming the node, the operator and both words.
fn shape_agrees(
    id: NodeId,
    node: &str,
    declared: PipelineShape,
    operator: &str,
    emission: EmissionType,
) -> Lowers<()> {
    let (agrees, claim) = match declared {
        PipelineShape::Breaker => (emission == EmissionType::Final, "is a pipeline breaker"),
        PipelineShape::Streaming => (emission == EmissionType::Incremental, "streams"),
    };
    if agrees {
        return Ok(());
    }
    Err(OmniError::manifest_internal(format!(
        "node {id} `{node}` {claim} in the plan's cut but `{operator}` emits {emission:?}"
    ))
    .into())
}

/// What an `AntiJoin` inner tree reads while the walk is inside it.
struct OuterScope {
    slot: Arc<OuterSlot>,
    schema: SchemaRef,
    tag_column: String,
}

/// The storage-free part of a scan's lookup.
struct ScanColumnsSpec {
    type_name: String,
    binding: String,
    projection: Option<NeededColumns>,
}

/// The state of one `PhysicalPlan::lower` call over a read plan.
struct Walk<'l, 'a> {
    lowering: &'l Lowering<'a>,
    pass: &'l Pass,
    scope: Scope,
    report: Arc<Mutex<ScanReports>>,
    choices: Arc<PassChoices>,
    outers: Vec<OuterScope>,
    operators: HashMap<NodeId, Plan>,
    in_memory_filters: usize,
    /// A scan below was proven empty by a gate, so the filters above it run
    /// on nothing and are not counted as applied.
    proven_empty: bool,
    /// The runtime filter of each marked table scan, from that scan's
    /// lowering until its `ContainsJoin`'s.
    runtime_filters: HashMap<NodeId, Arc<RuntimeFilterSlot>>,
}

impl<'l, 'a> Walk<'l, 'a> {
    fn new(lowering: &'l Lowering<'a>, pass: &'l Pass) -> Self {
        Self {
            lowering,
            pass,
            scope: Scope {
                id: LoweringId::next(),
                env: lowering.snapshot.map(|snapshot| {
                    Arc::new(GraphEnv {
                        graph_index: Arc::clone(lowering.graph_index),
                        snapshot: snapshot.clone(),
                        catalog: Arc::clone(lowering.catalog),
                    })
                }),
                ctx: Arc::new(ProjectionContext::for_plan(lowering.catalog, lowering.plan)),
            },
            report: Arc::new(Mutex::new(ScanReports::new())),
            choices: Arc::default(),
            outers: Vec::new(),
            operators: HashMap::new(),
            in_memory_filters: 0,
            proven_empty: false,
            runtime_filters: HashMap::new(),
        }
    }

    /// The slot the table scan `id` of `spec` reads its runtime `filter` from,
    /// as the plan marked it; the `ContainsJoin` above fills it.
    fn runtime_scan_filter(
        id: NodeId,
        spec: &ScanSpec,
        filter: &RuntimeFilterSpec,
    ) -> Result<RuntimeFilterSlot> {
        let binding = spec.binding.as_deref().ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "scan {id}: a runtime filter marks a scan bound to a match variable"
            ))
        })?;
        let RuntimeFilterKind::TextContainsAny = filter.kind;
        let (needle_binding, property) = &filter.needle;
        let needle = format!("{needle_binding}.{property}");
        Ok(RuntimeFilterSlot::new(binding, &filter.column, needle))
    }

    /// One declared aggregate over `input_schema` as `AggregateExec` runs
    /// it, under `name`: the stored implementation the planner selected,
    /// its argument and result checked against the signature. A `min` or
    /// `max` whose argument holds a float runs over the argument's
    /// [`FloatIdentityKey`], so it takes the least or greatest value in the
    /// fixed value order (`-0.0` before `0.0`) as grouping and `Order` do;
    /// the second value is then the type its column maps back to above the
    /// aggregate (`restore_identity_groups`).
    fn aggregate_expr(
        &self,
        expr: &IRExpr,
        spec: omnigraph_planner::AggregateSpec,
        input_schema: &SchemaRef,
        name: String,
    ) -> Lowers<(
        Arc<datafusion::physical_expr::aggregate::AggregateFunctionExpr>,
        Option<DataType>,
    )> {
        let IRExpr::Aggregate {
            func,
            distinct,
            arg,
            fraction,
            signature,
        } = expr
        else {
            return Err(
                OmniError::manifest_internal("an aggregate column is not an aggregate").into(),
            );
        };
        let spec = &spec;
        let projected = aggregate_argument(func, arg, &signature.arg);
        let mut argument = self.lowering.projection(projected, &self.scope);
        let data_type = argument
            .data_type(input_schema)
            .map_err(OmniError::datafusion)?;
        if let Some(expected) = signature.arg.to_arrow() {
            if data_type != expected {
                return Err(OmniError::manifest_internal(format!(
                    "aggregate argument has {data_type}, declared {expected}"
                ))
                .into());
            }
        }
        let mut result = signature
            .result
            .to_arrow()
            .ok_or_else(|| OmniError::manifest_internal("aggregate result must be scalar"))?;
        let mut restored = None;
        if matches!(func, AggFunc::Min | AggFunc::Max)
            && FloatIdentityKey::key_type(&data_type) != data_type
        {
            argument = Arc::new(FloatIdentityKey::new(argument, data_type.clone()));
            let key = FloatIdentityKey::key_type(&result);
            restored = Some(std::mem::replace(&mut result, key));
        }
        let udaf = match (func, spec.accumulator) {
            (AggFunc::Count, Accumulator::Count) => count_udaf(),
            (AggFunc::Sum, Accumulator::ExactInteger) => {
                argument = Arc::new(CastExpr::new(argument, EXACT_CARRIER, None));
                Arc::new(datafusion::logical_expr::AggregateUDF::from(
                    ExactIntegerUdaf::new(result.clone()),
                ))
            }
            (AggFunc::Avg, Accumulator::ExactInteger) => {
                argument = Arc::new(CastExpr::new(argument, EXACT_CARRIER, None));
                Arc::new(datafusion::logical_expr::AggregateUDF::from(
                    ExactIntegerAvgUdaf::new(result.clone()),
                ))
            }
            (AggFunc::Sum | AggFunc::Avg, Accumulator::Float64) => {
                argument = Arc::new(CastExpr::new(argument, DataType::Float64, None));
                Arc::new(datafusion::logical_expr::AggregateUDF::from(
                    ExactFloatUdaf::new(*func == AggFunc::Avg, result.clone()),
                ))
            }
            (AggFunc::Min, Accumulator::Extremum) => min_udaf(),
            (AggFunc::Max, Accumulator::Extremum) => max_udaf(),
            (AggFunc::Collect, Accumulator::List) => {
                Arc::new(datafusion::logical_expr::AggregateUDF::from(
                    CollectUdaf::new(data_type.clone(), result.clone()),
                ))
            }
            (AggFunc::Stddev, Accumulator::List) => {
                Arc::new(datafusion::logical_expr::AggregateUDF::from(
                    CollectUdaf::finishing(data_type.clone(), Finish::Stddev),
                ))
            }
            (AggFunc::Percentile, Accumulator::List) => {
                let p = self.percentile_fraction(fraction.as_deref())?;
                Arc::new(datafusion::logical_expr::AggregateUDF::from(
                    CollectUdaf::finishing(data_type.clone(), Finish::Percentile(p.to_bits())),
                ))
            }
            (
                AggFunc::Count,
                Accumulator::ExactInteger | Accumulator::Float64 | Accumulator::Extremum,
            )
            | (AggFunc::Sum, Accumulator::Count | Accumulator::Extremum)
            | (AggFunc::Avg, Accumulator::Count | Accumulator::Extremum)
            | (
                AggFunc::Min | AggFunc::Max,
                Accumulator::Count | Accumulator::ExactInteger | Accumulator::Float64,
            )
            | (
                AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max,
                Accumulator::List,
            )
            | (
                AggFunc::Collect | AggFunc::Stddev | AggFunc::Percentile,
                Accumulator::Count
                | Accumulator::ExactInteger
                | Accumulator::Float64
                | Accumulator::Extremum,
            ) => {
                return Err(OmniError::manifest_internal(
                    "aggregate function disagrees with declared accumulator",
                )
                .into());
            }
        };
        let aggregate = AggregateExprBuilder::new(udaf, vec![argument])
            .schema(Arc::clone(input_schema))
            .alias(name)
            .with_distinct(*distinct)
            .build()
            .map(Arc::new)
            .map_err(OmniError::datafusion)?;
        if aggregate.field().data_type() != &result {
            return Err(OmniError::manifest_internal(format!(
                "aggregate result has {}, declared {result}",
                aggregate.field().data_type()
            ))
            .into());
        }
        Ok((aggregate, restored))
    }

    /// `percentile`'s fraction `p`, a literal or a bound parameter, read
    /// once as the plan is lowered: a value outside [0, 1], `NaN` or null
    /// refuses the read before it reads a row (`E5`).
    fn percentile_fraction(&self, fraction: Option<&IRExpr>) -> Lowers<f64> {
        let p = fraction.ok_or_else(|| {
            OmniError::manifest_internal("a percentile aggregate without its fraction")
        })?;
        let value = match super::constant::evaluate_constant(p, self.lowering.params())? {
            Literal::Float(v) => Some(v),
            Literal::Integer(v) => Some(v as f64),
            Literal::Null => None,
            other => {
                return Err(OmniError::manifest_internal(format!(
                    "a percentile fraction evaluated to {other:?}"
                ))
                .into());
            }
        };
        let domain = |message: String| {
            OmniError::Compiler(omnigraph_compiler::error::CompilerError::query(
                omnigraph_compiler::query::diagnostic::QueryDiagnostic::execution(
                    omnigraph_compiler::query::codes::E5,
                    message,
                ),
            ))
        };
        match value {
            Some(v) if (0.0..=1.0).contains(&v) => Ok(v),
            Some(v) => {
                Err(domain(format!("`percentile`'s fraction p is {v}, outside [0, 1]")).into())
            }
            None => Err(domain("`percentile`'s fraction p is null".into()).into()),
        }
    }

    /// The order of an edge identity's type in this read's catalog.
    fn type_order(&self) -> Result<Arc<TypeOrder>> {
        TypeOrder::of(self.lowering.catalog).map(Arc::new)
    }

    fn not_a_pipeline_node(name: &str) -> LowerError {
        OmniError::manifest_internal(format!("`{name}` is not a pipeline node of a read plan"))
            .into()
    }

    /// The one operator of node `id`, its emission checked against the cut
    /// the plan declares over its streamed input: one fact, refused here when
    /// the two disagree (`declared_shape`, `shape_agrees`).
    fn built(&mut self, id: NodeId, operator: impl ExecutionPlan) -> Lowers<Plan> {
        self.built_plan(id, Arc::new(operator))
    }

    /// `built` for an operator already behind its `Arc`.
    fn built_plan(&mut self, id: NodeId, plan: Plan) -> Lowers<Plan> {
        let node = self.lowering.node(id)?;
        if let Some(declared) = declared_shape(node) {
            shape_agrees(
                id,
                node.name(),
                declared,
                plan.name(),
                plan.properties().emission_type,
            )?;
        }
        if matches!(
            node,
            PhysicalNode::Projection { .. }
                | PhysicalNode::Aggregate { .. }
                | PhysicalNode::MetadataCount { .. }
                | PhysicalNode::HydrateColumns { .. }
        ) {
            let declared = self.lowering.plan.properties(id).ok_or_else(|| {
                OmniError::manifest_internal("return operator has no declared schema")
            })?;
            let hidden = matches!(
                node,
                PhysicalNode::Projection { .. } | PhysicalNode::HydrateColumns { .. }
            );
            // A projection under `HydrateColumns` carries every declared
            // column but the deferred ones, which the hydration above adds.
            let deferred: Vec<usize> = if matches!(node, PhysicalNode::Projection { .. }) {
                self.lowering
                    .hydration_above(id)
                    .iter()
                    .flat_map(|binding| binding.columns.iter().map(|column| column.position))
                    .collect()
            } else {
                Vec::new()
            };
            let carried = Schema::new(
                declared
                    .schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(position, _)| !deferred.contains(position))
                    .map(|(_, field)| Arc::clone(field))
                    .collect::<Vec<_>>(),
            );
            super::typed_value::check_output_schema(plan.schema().as_ref(), &carried, hidden)?;
        }
        self.operators.insert(id, Arc::clone(&plan));
        Ok(plan)
    }
}

impl Lower for Walk<'_, '_> {
    type Op = Plan;
    type Error = LowerError;

    fn metadata_count(
        &mut self,
        id: NodeId,
        spec: &ScanSpec,
        _return_exprs: &[IRProjection],
    ) -> Lowers<Plan> {
        let properties = self.lowering.plan.properties(id).ok_or_else(|| {
            OmniError::manifest_internal("metadata count has no declared schema".to_string())
        })?;
        let count = MetadataCountExec::new(
            spec.table.type_key.clone(),
            self.lowering
                .snapshot(&format!("the metadata count of `{}`", spec.table.type_key))?
                .clone(),
            Arc::clone(&properties.schema),
        );
        self.built(id, count)
    }

    fn scan(
        &mut self,
        id: NodeId,
        source: &ScanInput,
        spec: &ScanSpec,
        ordered: bool,
        keys_only: bool,
        ranked: Option<&RankedAccess>,
        input: Option<Plan>,
    ) -> Lowers<Plan> {
        if ordered || keys_only {
            return Err(OmniError::manifest_internal(format!(
                "scan {id} declares an ordered or keys-only read the engine does not honour"
            ))
            .into());
        }
        if spec.table.is_catalogue() {
            if ranked.is_some()
                || spec.runtime_filter.is_some()
                || !matches!(source, ScanInput::Table)
                || input.is_some()
            {
                return Err(OmniError::manifest_internal(format!(
                    "scan {id} of `{}` asks the catalogue for a ranked, runtime-filtered or dependent read",
                    spec.table.type_key
                ))
                .into());
            }
            let lookup = self.lowering.lookup_columns(spec)?;
            let scan = CatalogueExec::try_new(
                &lookup.type_name,
                &lookup.binding,
                lookup.projection.as_ref(),
                self.lowering.catalog,
            )?;
            return self.built(id, scan);
        }
        let runtime = match (source, ranked, &spec.runtime_filter) {
            (ScanInput::Table, None, Some(filter)) => {
                Some(Arc::new(Self::runtime_scan_filter(id, spec, filter)?))
            }
            _ => None,
        };
        let source = match (input, source) {
            (Some(input), ScanInput::Dependent { .. }) => ScanSource::Dependent { input },
            (None, ScanInput::Table) => {
                let mode = match ranked {
                    Some(ranked) => self.lowering.search_mode(id, spec, ranked, self.pass)?,
                    None => SearchMode::default(),
                };
                self.proven_empty |= mode.answer_proven_empty;
                ScanSource::Table {
                    mode: Box::new(mode),
                    report: Arc::clone(&self.report),
                    node: id,
                }
            }
            _ => {
                return Err(OmniError::manifest_internal(format!(
                    "scan {id} was lowered with an input its source does not declare"
                ))
                .into());
            }
        };
        let mut scan = self.lowering.scan(source, spec)?;
        if let Some(rows) = self.lowering.limit_over_scan(id) {
            scan = scan.with_gather_rows(rows);
        }
        if let Some(filter) = runtime {
            scan = scan.with_runtime_filter(Some(Arc::clone(&filter)));
            self.runtime_filters.insert(id, filter);
        }
        self.built(id, scan)
    }

    fn hash_join(
        &mut self,
        id: NodeId,
        fields: HashJoinFields<'_>,
        probe: Plan,
        build: Plan,
    ) -> Lowers<Plan> {
        let lookup = self.lowering.lookup(fields.spec)?;
        if lookup.binding != fields.binding {
            return Err(OmniError::manifest_internal(format!(
                "hash join {id} joins `${}` over a scan of `${}`",
                fields.binding, lookup.binding
            ))
            .into());
        }
        let choices = Choices::of(id, &self.choices);
        let join = HashJoinExec::try_new(probe, build, fields.fallback, lookup, choices)?;
        self.built(id, join)
    }

    fn sort_merge_join(
        &mut self,
        _id: NodeId,
        _fields: SortMergeJoinFields<'_>,
        _left: Plan,
        _right: Plan,
    ) -> Lowers<Plan> {
        Err(Self::not_a_pipeline_node("SortMergeJoin"))
    }

    fn hydrate_by_address(&mut self, _id: NodeId, _side: SideId, _input: Plan) -> Lowers<Plan> {
        Err(Self::not_a_pipeline_node("HydrateByAddress"))
    }

    fn hydrate_columns(
        &mut self,
        id: NodeId,
        bindings: &[HydratedBinding],
        input: Plan,
    ) -> Lowers<Plan> {
        if !self.outers.is_empty() {
            return Err(Self::not_a_pipeline_node("HydrateColumns"));
        }
        let declared = self.lowering.plan.properties(id).ok_or_else(|| {
            OmniError::manifest_internal("`HydrateColumns` has no declared schema")
        })?;
        let hydrate = HydrateExec::try_new(
            input,
            bindings.to_vec(),
            self.lowering
                .snapshot("the hydration of return columns")?
                .clone(),
            self.lowering.catalog,
            declared.schema.as_ref(),
        )?;
        self.built(id, hydrate)
    }

    fn row_compare(&mut self, _id: NodeId, _input: Plan) -> Lowers<Plan> {
        Err(Self::not_a_pipeline_node("RowCompare"))
    }

    fn classify_three_way(&mut self, _id: NodeId, _input: Plan) -> Lowers<Plan> {
        Err(Self::not_a_pipeline_node("ClassifyThreeWay"))
    }

    fn limit(&mut self, id: NodeId, rows: usize, input: Plan) -> Lowers<Plan> {
        let drains = self.lowering.plan.can_fail_below(id);
        self.built(id, LimitExec::new(input, rows, drains))
    }

    fn target_cut(
        &mut self,
        id: NodeId,
        binding: &str,
        targets: usize,
        input: Plan,
    ) -> Lowers<Plan> {
        let name = format!("{binding}.{}", self.lowering.catalog.system_columns.id);
        let schema = input.schema();
        let hidden = format!("{HIDDEN}{name}");
        let column = if schema.column_with_name(&hidden).is_some() {
            hidden
        } else if schema.column_with_name(&name).is_some() {
            name
        } else {
            return Err(OmniError::manifest_internal(format!(
                "the window's target identity '{name}' is not in its input"
            ))
            .into());
        };
        self.built(id, TargetCutExec::new(input, column, targets))
    }

    fn score(
        &mut self,
        id: NodeId,
        binding: &str,
        property: &str,
        kind: ScoreKind,
        query: &IRExpr,
        fallback: Option<omnigraph_planner::Bm25Pass>,
        input: Plan,
    ) -> Lowers<Plan> {
        if kind != ScoreKind::Bm25 && fallback.is_some() {
            return Err(OmniError::manifest_internal(format!(
                "the `distance` score {id} of `${binding}.{property}` declares a fallback"
            ))
            .into());
        }
        if kind == ScoreKind::Bm25 {
            let PhysicalNode::Score { type_name, .. } = self.lowering.node(id)? else {
                return Err(OmniError::manifest_internal(format!(
                    "the score {id} of `${binding}.{property}` is not a Score node"
                ))
                .into());
            };
            let scores = self.lowering.lexical_source().score(type_name, query);
            // The scan scores every matching document; a row takes its score
            // by its identity.
            let name = format!("{binding}.{}", self.lowering.catalog.system_columns.id);
            let schema = input.schema();
            let hidden = format!("{HIDDEN}{name}");
            let id_column = if schema.column_with_name(&hidden).is_some() {
                hidden
            } else if schema.column_with_name(&name).is_some() {
                name
            } else {
                return Err(OmniError::manifest_internal(format!(
                    "the exact `bm25`'s identity '{name}' is not in its input"
                ))
                .into());
            };
            let score = format!(
                "{binding}.{}",
                omnigraph_compiler::query::value::SCORE_COLUMN
            );
            let exec = ScoreExec::bm25(input, id_column, score, scores, fallback)?;
            return self.built(id, exec);
        }
        let column = format!("{binding}.{property}");
        let vector = self.lowering.values.vectors.get(&id).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "the score {id} of `${binding}.{property}` has no bound query vector"
            ))
        })?;
        let score = format!(
            "{binding}.{}",
            omnigraph_compiler::query::value::DISTANCE_COLUMN
        );
        let PhysicalNode::Score { type_name, .. } = self.lowering.node(id)? else {
            return Err(OmniError::manifest_internal(format!(
                "the score {id} of `${binding}.{property}` is not a Score node"
            ))
            .into());
        };
        let distance = self
            .lowering
            .catalog
            .node_types
            .get(type_name)
            .map(|node_type| node_type.vector_distance(property))
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "the score {id} reads `{type_name}.{property}`, which the catalog does not declare"
                ))
            })?;
        let exec = ScoreExec::try_new(input, column, score, Arc::new(vector.clone()), distance)?;
        self.built(id, exec)
    }

    fn let_value(&mut self, id: NodeId, name: &str, value: &IRExpr, input: Plan) -> Lowers<Plan> {
        let (mut value, lexical) = self.lowering.lexical(id, std::slice::from_ref(value))?;
        let exec = LetExec::new(
            input,
            name.to_string(),
            value.pop().expect("one value"),
            Arc::clone(self.lowering.params()),
            lexical,
        )?;
        self.built(id, exec)
    }

    fn page(
        &mut self,
        _id: NodeId,
        _rows: usize,
        _bytes: u64,
        _resume: Option<&str>,
        _input: Plan,
    ) -> Lowers<Plan> {
        Err(Self::not_a_pipeline_node("Page"))
    }

    fn cross_join(
        &mut self,
        id: NodeId,
        filters: &[IRExpr],
        left: Plan,
        right: Plan,
    ) -> Lowers<Plan> {
        if !self.proven_empty {
            self.in_memory_filters += filters.len();
        }
        let join = CrossJoinExec::try_new(
            left,
            right,
            filters.to_vec(),
            Arc::clone(self.lowering.params()),
        )?;
        self.built(id, join)
    }

    /// The `contains` conjunct and the residual ones all run in the join.
    fn contains_join(
        &mut self,
        id: NodeId,
        fields: ContainsJoinFields<'_>,
        left: Plan,
        right: Plan,
    ) -> Lowers<Plan> {
        if !self.proven_empty {
            self.in_memory_filters += fields.residual.len() + 1;
        }
        let PhysicalNode::ContainsJoin { right: scan, .. } = self.lowering.node(id)? else {
            return Err(Self::not_a_pipeline_node("ContainsJoin"));
        };
        let filter = self.runtime_filters.remove(scan).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "contains join {id}: its right scan {scan} carries no runtime filter"
            ))
        })?;
        let needle = format!("{}.{}", fields.needle.0, fields.needle.1);
        if filter.column() != fields.haystack.1 || filter.needle() != needle {
            return Err(OmniError::manifest_internal(format!(
                "contains join {id} pairs `{}` by `{needle}`, but its right scan {scan} is marked `{}`",
                fields.haystack.1,
                filter.display()
            ))
            .into());
        }
        let join = ContainsJoinExec::try_new(
            left,
            right,
            fields,
            Arc::clone(self.lowering.params()),
            filter,
        )?;
        self.built(id, join)
    }

    fn filter(&mut self, id: NodeId, filters: &[IRExpr], input: Plan) -> Lowers<Plan> {
        if !self.proven_empty {
            self.in_memory_filters += filters.len();
        }
        let (filters, lexical) = self.lowering.lexical(id, filters)?;
        let filter = FilterExec::new(input, filters, Arc::clone(self.lowering.params()), lexical);
        self.built(id, filter)
    }

    fn expand(&mut self, id: NodeId, fields: ExpandFields<'_>, input: Plan) -> Lowers<Plan> {
        let step = ExpandStep {
            src: fields.src.to_string(),
            dst: fields.dst.to_string(),
            execution: ExpandExecution::new(fields.edges.clone(), fields.mode, fields.policy)?,
            src_type: fields.src_type.to_string(),
            dst_type: fields.dst_type.to_string(),
            min_hops: fields.min_hops,
            max_hops: fields.max_hops.ok_or_else(|| {
                OmniError::manifest_internal("the read engine requires a bounded traversal")
            })?,
            edge_binding: fields.edge_binding.map(str::to_string),
            frontier_estimate: fields.frontier_estimate,
        };
        let env = self.scope.env("a traversal")?;
        let expand = ExpandExec::try_new(input, step, env, Choices::of(id, &self.choices))?;
        self.built(id, expand)
    }

    fn correlate_outer(&mut self, _id: NodeId, _outer_var: &str, outer: &Plan) -> Lowers<()> {
        let outer_schema = outer.schema();
        let tag_column = fresh_tag_column(&outer_schema);
        self.outers.push(OuterScope {
            slot: Arc::new(OuterSlot::default()),
            schema: tagged_schema(&outer_schema, &tag_column),
            tag_column,
        });
        Ok(())
    }

    fn anti_join(&mut self, id: NodeId, outer_var: &str, outer: Plan, inner: Plan) -> Lowers<Plan> {
        let scope = self.outers.pop().ok_or_else(|| {
            OmniError::manifest_internal("AntiJoin closed with no outer scope open".to_string())
        })?;
        let PhysicalNode::AntiJoin {
            input: outer_id,
            inner: inner_id,
            predicate,
            aggregate,
            strategy,
            fallback,
            ..
        } = self.lowering.node(id)?
        else {
            return Err(Self::not_a_pipeline_node("AntiJoin"));
        };
        predicate.check_types().map_err(OmniError::from)?;
        let expected = omnigraph_planner::plan_block_aggregate(&predicate.left)
            .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
        if *aggregate != expected {
            return Err(OmniError::manifest_internal(
                "block aggregate specification differs from its signature",
            )
            .into());
        }
        let bulk = match strategy {
            AntiJoinStrategy::Correlated => self
                .lowering
                .bulk_row_count(*inner_id, outer_var, predicate)?,
            AntiJoinStrategy::KeySet => None,
        };
        let kept_by_keys = match fallback {
            None => None,
            Some(_) => {
                let outer_scan = outer_scan_of(self.lowering.plan, *outer_id, outer_var);
                let spec = outer_scan
                    .map(|spec| self.lowering.lookup(spec))
                    .transpose()?;
                let table_rows = outer_scan.and_then(|spec| {
                    self.lowering
                        .snapshot
                        .and_then(|snapshot| snapshot.dataset(&spec.table.type_key))
                        .map(|dataset| dataset.entity_count)
                });
                KeptByKeys::declared(
                    *fallback, *strategy, predicate, &outer, outer_var, spec, table_rows,
                )?
            }
        };
        let mask = AntiJoinMaskExec::new(
            outer,
            inner,
            outer_var.to_string(),
            predicate.clone(),
            *aggregate,
            Arc::clone(self.lowering.params()),
            scope.tag_column,
            scope.slot,
            *strategy,
            bulk,
            kept_by_keys,
            Arc::clone(self.lowering.catalog),
            Arc::clone(self.lowering.graph_index),
            Choices::of(id, &self.choices),
        );
        self.built(id, mask)
    }

    fn union(&mut self, id: NodeId, bindings: &[String], left: Plan, right: Plan) -> Lowers<Plan> {
        let union = UnionExec::try_new(left, right, bindings.to_vec())?;
        self.built(id, union)
    }

    fn optional_join(
        &mut self,
        id: NodeId,
        outer_var: &str,
        outer: Plan,
        inner: Plan,
    ) -> Lowers<Plan> {
        let scope = self.outers.pop().ok_or_else(|| {
            OmniError::manifest_internal("OptionalJoin closed with no outer scope open".to_string())
        })?;
        let join = OptionalJoinExec::try_new(
            outer,
            inner,
            outer_var.to_string(),
            scope.tag_column,
            scope.slot,
        )?;
        self.built(id, join)
    }

    /// The read's group is an `AggregateExec` over the inner rows, built
    /// here and fed from its own slot: grouped by the outer tag
    /// (correlated), each key (a reference by its identity) and every
    /// aggregate, with each group's first inner row, which carries a
    /// reference key's columns.
    fn correlate(
        &mut self,
        id: NodeId,
        fields: CorrelateFields<'_>,
        outer: Option<Plan>,
        inner: Plan,
    ) -> Lowers<Plan> {
        let CorrelateFields {
            outer_var,
            read,
            tiebreak,
        } = fields;
        let scope = match outer_var {
            Some(_) => Some(self.outers.pop().ok_or_else(|| {
                OmniError::manifest_internal(
                    "Correlate closed with no outer scope open".to_string(),
                )
            })?),
            None => None,
        };
        let id_column = self.lowering.catalog.system_columns.id;
        let inner_schema = inner.schema();
        let group = match &read.group {
            Some(items) => {
                let row_column = fresh_column(&inner_schema, "~correlate_row");
                let mut fields: Vec<arrow_schema::Field> = inner_schema
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .collect();
                fields.push(arrow_schema::Field::new(
                    &row_column,
                    DataType::UInt64,
                    false,
                ));
                let rows_schema = Arc::new(Schema::new(fields));
                let slot = Arc::new(OuterSlot::default());
                let leaf: Plan = Arc::new(OuterReferenceExec::new(
                    "correlated read".to_string(),
                    Arc::clone(&slot),
                    Arc::clone(&rows_schema),
                ));
                let mut groups: NamedExprs = Vec::new();
                if let Some(scope) = &scope {
                    let index = rows_schema
                        .index_of(&scope.tag_column)
                        .map_err(OmniError::arrow_internal)?;
                    groups.push((
                        Arc::new(Column::new(&scope.tag_column, index)),
                        scope.tag_column.clone(),
                    ));
                }
                let first_column = fresh_column(&rows_schema, "~correlate_first");
                let index = rows_schema
                    .index_of(&row_column)
                    .map_err(OmniError::arrow_internal)?;
                let first = AggregateExprBuilder::new(
                    min_udaf(),
                    vec![Arc::new(Column::new(&row_column, index))],
                )
                .schema(Arc::clone(&rows_schema))
                .alias(&first_column)
                .build()
                .map(Arc::new)
                .map_err(OmniError::datafusion)?;
                let mut aggregates = vec![first];
                let mut restored_aggregates: Vec<Option<DataType>> = vec![None];
                let mut carried = Vec::new();
                let mut outputs = Vec::new();
                let mut counts = Vec::new();
                let mut keyed = false;
                for item in items {
                    let column = format!("{}.{}", read.values, item.column);
                    match &item.expr {
                        IRExpr::Aggregate {
                            func, signature, ..
                        } => {
                            let spec = omnigraph_planner::plan_aggregate(*func, signature)
                                .map_err(|e| OmniError::manifest_internal(e.to_string()))?;
                            let name = format!("~correlate_{}", item.column);
                            let (aggregate, restored) =
                                self.aggregate_expr(&item.expr, spec, &rows_schema, name.clone())?;
                            aggregates.push(aggregate);
                            restored_aggregates.push(restored);
                            if func.defined_on_empty() {
                                counts.push(column.clone());
                            }
                            outputs.push((name, column));
                        }
                        IRExpr::Variable(binding, _) => {
                            keyed = true;
                            let identity = format!("{binding}.{id_column}");
                            let index = rows_schema
                                .index_of(&identity)
                                .map_err(OmniError::arrow_internal)?;
                            groups.push((
                                Arc::new(Column::new(&identity, index)),
                                format!("~correlate_key_{binding}"),
                            ));
                            carried.push(binding.clone());
                        }
                        expr => {
                            keyed = true;
                            let name = format!("~correlate_{}", item.column);
                            groups.push((
                                self.lowering.projection(
                                    Projected::Expression(expr.clone(), item.ty.clone()),
                                    &self.scope,
                                ),
                                name.clone(),
                            ));
                            outputs.push((name, column));
                        }
                    }
                }
                let filters = vec![None; aggregates.len()];
                let (groups, mut restored) = identity_groups(groups, &rows_schema)?;
                restored.extend(restored_aggregates);
                let plan = AggregateExec::try_new(
                    AggregateMode::Single,
                    PhysicalGroupBy::new_single(groups),
                    aggregates,
                    filters,
                    leaf,
                    rows_schema,
                )
                .map_err(OmniError::datafusion)?;
                Some(CorrelateGroup {
                    slot,
                    plan: restore_identity_groups(Arc::new(plan), &restored)?,
                    row_column,
                    first_column,
                    carried,
                    outputs,
                    keyless: (!keyed).then_some(counts),
                })
            }
            None => None,
        };
        let mut values = Vec::new();
        let mut references = Vec::new();
        for column in &read.columns {
            match (&column.expr, column.ty.to_arrow()) {
                (IRExpr::Variable(name, _), _) => references.push(name.clone()),
                (expr, Some(data_type)) => values.push((
                    format!("{}.{}", read.values, column.column),
                    expr.clone(),
                    data_type,
                )),
                (_, None) => {
                    return Err(OmniError::manifest_internal(format!(
                        "the correlated read's column `{}` has no Arrow type",
                        column.column
                    ))
                    .into());
                }
            }
        }
        let tiebreak = tiebreak
            .iter()
            .map(|key| tiebreak_column(key, id_column))
            .collect::<Result<Vec<(String, bool)>>>()?;
        let identity_types = tiebreak.iter().any(|(_, identity_type)| *identity_type)
            || read.order_by.iter().any(|key| match &key.expr {
                IRExpr::PropAccess { property, .. } => property == EDGE_TYPE_MEMBER,
                IRExpr::AliasRef(_, ty) => ty.selects_several_edge_types(),
                _ => false,
            });
        let types = identity_types.then(|| self.type_order()).transpose()?;
        let scores = read
            .columns
            .iter()
            .filter_map(|column| match &column.expr {
                IRExpr::PropAccess {
                    variable, property, ..
                } if references.contains(variable)
                    && [
                        omnigraph_compiler::query::value::DISTANCE_COLUMN,
                        omnigraph_compiler::query::value::SCORE_COLUMN,
                        omnigraph_compiler::query::value::RRF_COLUMN,
                    ]
                    .contains(&property.as_str()) =>
                {
                    Some(format!("{variable}.{property}"))
                }
                _ => None,
            })
            .collect();
        let read = Arc::new(CorrelateRead {
            group,
            values,
            order_by: read.order_by.clone(),
            tiebreak,
            types,
            limit: read
                .limit
                .map(|limit| usize::try_from(limit).unwrap_or(usize::MAX)),
            window: match &read.window {
                Some(window) => Some((
                    format!("{}.{id_column}", window.binding),
                    window
                        .targets
                        .map(|k| usize::try_from(k).unwrap_or(usize::MAX))
                        .ok_or_else(|| {
                            OmniError::manifest_internal(
                                "a correlated read's window reached execution without its bound count",
                            )
                        })?,
                )),
                None => None,
            },
            limit_expr: read.limit_expr.clone(),
            references,
            scores,
            params: Arc::clone(self.lowering.params()),
        });
        let outer = match (outer, scope, outer_var) {
            (Some(plan), Some(scope), Some(outer_var)) => Some(CorrelateOuter {
                plan,
                outer_var: outer_var.to_string(),
                tag_column: scope.tag_column,
                slot: scope.slot,
            }),
            (None, None, None) => None,
            _ => {
                return Err(OmniError::manifest_internal(
                    "a correlated read without its outer rows and scope".to_string(),
                )
                .into());
            }
        };
        let exec = CorrelateExec::try_new(outer, inner, read)?;
        self.built(id, exec)
    }

    fn unit(&mut self, id: NodeId) -> Lowers<Plan> {
        use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
        self.built(id, PlaceholderRowExec::new(Arc::new(Schema::empty())))
    }

    fn outer_reference(&mut self, id: NodeId, outer_var: &str) -> Lowers<Plan> {
        let scope = self.outers.last().ok_or_else(|| {
            OmniError::manifest_internal(
                "OuterReference outside an AntiJoin inner tree".to_string(),
            )
        })?;
        let leaf = OuterReferenceExec::new(
            outer_var.to_string(),
            Arc::clone(&scope.slot),
            Arc::clone(&scope.schema),
        );
        self.built(id, leaf)
    }

    fn fuse(&mut self, id: NodeId, fields: FuseFields<'_>, arms: Vec<Plan>) -> Lowers<Plan> {
        let FuseFields {
            arms: declared,
            target,
            k,
            weights,
            partition,
        } = fields;
        // Partitioned, by the tag of the correlated read whose inner tree
        // holds it: the scope open around its arms.
        let partition = match partition {
            Some(_) => Some(
                self.outers
                    .last()
                    .ok_or_else(|| {
                        OmniError::manifest_internal(
                            "a partitioned Fuse outside every correlated read".to_string(),
                        )
                    })?
                    .tag_column
                    .clone(),
            ),
            None => None,
        };
        let method = FuseMethod {
            k: resolve_rrf_k(k, self.lowering.params())?,
            weights: resolve_rrf_weights(weights, declared.len())?,
        };
        let fuse = FuseExec::try_new(
            arms,
            method,
            target,
            self.lowering.catalog.system_columns.id,
            partition,
        )?;
        self.built(id, fuse)
    }

    /// The return expressions, each under its alias or its own name, and
    /// when a `Sort` consumes this node, the sort's columns hidden after them.
    fn projection(
        &mut self,
        id: NodeId,
        return_exprs: &[IRProjection],
        input: Plan,
    ) -> Lowers<Plan> {
        if !self.outers.is_empty() {
            return Err(Self::not_a_pipeline_node("Projection"));
        }
        if return_exprs.is_empty() {
            return Err(OmniError::manifest("query has no return projections".to_string()).into());
        }
        let input_schema = input.schema();
        let hydrated = self.lowering.hydration_above(id);
        let deferred: Vec<usize> = hydrated
            .iter()
            .flat_map(|binding| binding.columns.iter().map(|column| column.position))
            .collect();
        let mut exprs: NamedExprs = Vec::with_capacity(return_exprs.len() + hydrated.len());
        for (position, proj) in return_exprs.iter().enumerate() {
            if deferred.contains(&position) {
                continue;
            }
            let projected = Projected::Expression(proj.expr.clone(), proj.ty.clone());
            let name = return_name(proj);
            exprs.push((self.lowering.projection(projected, &self.scope), name));
        }
        for binding in hydrated {
            let name = format!("{}.{}", binding.binding, lance_core::ROW_ADDR);
            let (index, _) = input_schema.column_with_name(&name).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "the scan of `${}` carries no row address for `HydrateColumns`",
                    binding.binding
                ))
            })?;
            exprs.push((
                Arc::new(Column::new(&name, index)),
                format!("{ROW_ADDRESS_PREFIX}{}", binding.binding),
            ));
        }
        if let Some((keys, tiebreak)) = self.lowering.sort_above(id) {
            let hidden = hidden_columns(
                keys,
                tiebreak,
                &input_schema,
                self.lowering.catalog.system_columns.id,
            )?;
            for name in hidden {
                let (index, _) = input_schema
                    .column_with_name(&name)
                    .expect("hidden columns come from the input schema");
                exprs.push((
                    Arc::new(Column::new(&name, index)),
                    format!("{HIDDEN}{name}"),
                ));
            }
            // A computed key no return item computes is evaluated here, beside
            // the return items, under its text.
            let mut computed: Vec<String> = Vec::new();
            for key in keys {
                if computed_key(&key.expr) {
                    let name = format!("{HIDDEN}{}", key.expr);
                    if computed.contains(&name) {
                        continue;
                    }
                    let projected = Projected::Expression(key.expr.clone(), key.expr.ty().clone());
                    exprs.push((
                        self.lowering.projection(projected, &self.scope),
                        name.clone(),
                    ));
                    computed.push(name);
                }
            }
        }
        let projection = ProjectionExec::try_new(exprs, input).map_err(OmniError::datafusion)?;
        self.built(id, projection)
    }

    /// Execute the declared aggregate arithmetic; `AggregateExec` emits groups
    /// first and `run_plan` restores the return order.
    fn aggregate(&mut self, id: NodeId, fields: AggregateFields<'_>, input: Plan) -> Lowers<Plan> {
        if !self.outers.is_empty() {
            return Err(Self::not_a_pipeline_node("Aggregate"));
        }
        let input_schema = input.schema();
        let mut groups: NamedExprs = Vec::new();
        let mut aggregates = Vec::new();
        let mut restored_aggregates: Vec<Option<DataType>> = Vec::new();
        if fields.return_exprs.len() != fields.aggregates.len() {
            return Err(OmniError::manifest_internal(
                "aggregate specification count differs from return expressions",
            )
            .into());
        }
        for (proj, spec) in fields.return_exprs.iter().zip(fields.aggregates) {
            let name = return_name(proj);
            match (&proj.expr, spec) {
                (IRExpr::Aggregate { .. }, Some(spec)) => {
                    let (aggregate, restored) =
                        self.aggregate_expr(&proj.expr, *spec, &input_schema, name)?;
                    aggregates.push(aggregate);
                    restored_aggregates.push(restored);
                }
                (IRExpr::Aggregate { .. }, None) => {
                    return Err(
                        OmniError::manifest_internal("aggregate has no specification").into(),
                    );
                }
                (
                    IRExpr::PropAccess { .. }
                    | IRExpr::Nearest { .. }
                    | IRExpr::Variable(_, _)
                    | IRExpr::Param(_, _)
                    | IRExpr::Literal(_, _)
                    | IRExpr::AliasRef(_, _)
                    | IRExpr::Binary { .. }
                    | IRExpr::Not(_, _)
                    | IRExpr::Cast { .. }
                    | IRExpr::Neg { .. }
                    | IRExpr::Call { .. }
                    | IRExpr::IsNull { .. },
                    Some(_),
                ) => {
                    return Err(OmniError::manifest_internal(
                        "group key has an aggregate specification",
                    )
                    .into());
                }
                (
                    IRExpr::PropAccess { .. }
                    | IRExpr::Nearest { .. }
                    | IRExpr::Variable(_, _)
                    | IRExpr::Param(_, _)
                    | IRExpr::Literal(_, _)
                    | IRExpr::AliasRef(_, _)
                    | IRExpr::Binary { .. }
                    | IRExpr::Not(_, _)
                    | IRExpr::Cast { .. }
                    | IRExpr::Neg { .. }
                    | IRExpr::Call { .. }
                    | IRExpr::IsNull { .. },
                    None,
                ) => {
                    let projected = Projected::Expression(proj.expr.clone(), proj.ty.clone());
                    groups.push((self.lowering.projection(projected, &self.scope), name));
                }
            }
        }
        let filters = vec![None; aggregates.len()];
        let (groups, mut restored) = identity_groups(groups, &input_schema)?;
        restored.extend(restored_aggregates);
        let aggregate = AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(groups),
            aggregates,
            filters,
            input,
            input_schema,
        )
        .map_err(OmniError::datafusion)?;
        if restored.iter().all(Option::is_none) {
            return self.built(id, aggregate);
        }
        let restored = restore_identity_groups(Arc::new(aggregate), &restored)?;
        self.built_plan(id, restored)
    }

    /// The node's keys over the columns its input carries (hidden under the
    /// projection below, plain over an aggregate or a count), then the
    /// declared tie-break columns, ascending in the fixed value order.
    fn sort(
        &mut self,
        id: NodeId,
        order_by: &[IROrdering],
        fetch: Option<usize>,
        tiebreak: &[ColumnRef],
        input: Plan,
    ) -> Lowers<Plan> {
        if !self.outers.is_empty() {
            return Err(Self::not_a_pipeline_node("Sort"));
        }
        let schema = input.schema();
        let carried = |name: &str| -> Option<String> {
            let hidden = format!("{HIDDEN}{name}");
            if schema.column_with_name(&hidden).is_some() {
                Some(hidden)
            } else if schema.column_with_name(name).is_some() {
                Some(name.to_string())
            } else {
                None
            }
        };
        let mut keys = Vec::with_capacity(order_by.len() + tiebreak.len());
        for key in order_by {
            let mut types = None;
            let column = match &key.expr {
                IRExpr::PropAccess {
                    variable,
                    property,
                    ty: _,
                } => {
                    let (name, identity_type) = key_column(variable, property);
                    let column = carried(&name).ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "the planned sort key column '{name}' is not in the sort input"
                        ))
                    })?;
                    if identity_type {
                        types = Some(self.type_order()?);
                    }
                    column
                }
                IRExpr::AliasRef(alias, ty) => {
                    // A returned edge over several types orders by its
                    // identity, its type by stable type id.
                    if ty.selects_several_edge_types() {
                        types = Some(self.type_order()?);
                    }
                    carried(alias).ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "the planned sort alias '{alias}' is not in the sort input"
                        ))
                    })?
                }
                expr if computed_key(expr) => {
                    let name = expr.to_string();
                    carried(&name).ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "the planned computed sort key '{name}' is not in the sort input"
                        ))
                    })?
                }
                IRExpr::Nearest { .. }
                | IRExpr::Variable(_, _)
                | IRExpr::Param(_, _)
                | IRExpr::Literal(_, _)
                | IRExpr::Aggregate { .. }
                | IRExpr::Binary { .. }
                | IRExpr::Not(_, _)
                | IRExpr::Cast { .. }
                | IRExpr::Neg { .. }
                | IRExpr::Call { .. }
                | IRExpr::IsNull { .. } => {
                    return Err(OmniError::manifest_internal(
                        "the planned sort key is not a property or an alias".to_string(),
                    )
                    .into());
                }
            };
            keys.push(SortKey {
                column,
                descending: key.descending,
                nulls_first: key.places_nulls_first(),
                types,
            });
        }
        for key in tiebreak {
            let (name, identity_type) =
                tiebreak_column(key, self.lowering.catalog.system_columns.id)?;
            let column = carried(&name).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "the planned tie-break column '{name}' is not in the sort input"
                ))
            })?;
            keys.push(SortKey {
                column,
                descending: false,
                nulls_first: IROrdering::fixed_nulls_first(false),
                types: identity_type.then(|| self.type_order()).transpose()?,
            });
        }
        let drains = self.lowering.plan.can_fail_below(id);
        let sort = SortExec::try_new(input, keys, fetch, drains)?;
        self.built(id, sort)
    }

    fn delta_source(&mut self, _id: NodeId, fields: DeltaSourceFields<'_>) -> Lowers<Plan> {
        Err(OmniError::manifest_internal(format!(
            "`DeltaSource` of {} is the executor's staged delta; a write plan's `Validate` \
             runs on the executor's judge, never through the engine",
            fields.spec.table
        ))
        .into())
    }

    fn csv_source(&mut self, id: NodeId, fields: CsvSourceFields<'_>) -> Lowers<Plan> {
        let load = self.lowering.load.ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "CsvSource {id}: the lowering carries no load statement"
            ))
        })?;
        let table = load.request.target.table_key();
        if table != fields.spec.table {
            return Err(OmniError::manifest_internal(format!(
                "CsvSource {id}: the plan loads {} and the statement {table}",
                fields.spec.table
            ))
            .into());
        }
        let schema = target_arrow_schema(self.lowering.catalog, &load.request.target)?;
        let declared = self.lowering.plan.properties(id).ok_or_else(|| {
            OmniError::manifest_internal(format!("CsvSource {id} has no declared schema"))
        })?;
        if declared.schema.fields() != schema.fields() {
            return Err(OmniError::manifest_internal(format!(
                "CsvSource {id}: the plan's schema is not the typed delta of {table}"
            ))
            .into());
        }
        self.built(
            id,
            CsvSourceExec::new(
                load.request.clone(),
                Arc::clone(&load.bytes),
                Arc::clone(self.lowering.catalog),
                schema,
                if load.single_partition {
                    1
                } else {
                    usize::try_from(fields.max_partitions).unwrap_or(1)
                },
                load.slice_bytes,
                Arc::clone(&load.source_refused),
            ),
        )
    }

    fn validate(&mut self, id: NodeId, fields: ValidateFields<'_>, input: Plan) -> Lowers<Plan> {
        let load = self.lowering.load.ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "Validate {id}: the lowering carries no load statement"
            ))
        })?;
        let table = load.request.target.table_key();
        if table != fields.table {
            return Err(OmniError::manifest_internal(format!(
                "Validate {id}: the plan judges {} and the statement loads {table}",
                fields.table
            ))
            .into());
        }
        let write = load.write.as_ref().ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "Validate {id}: the lowering carries no write transaction"
            ))
        })?;
        if load.request.mode != LoadMode::Overwrite {
            return Err(OmniError::manifest_internal(format!(
                "Validate {id}: a {} load runs its plan's node on the executor's judge",
                load.request.mode.as_str()
            ))
            .into());
        }
        let judge = WriteJudge {
            tables: vec![JudgedTable {
                table,
                checks: fields.checks.to_vec(),
                removal: fields.removal,
                delta: DeltaClass::Replace,
                deleted_ids: Vec::new(),
            }],
            committed: JudgedSide::Base(self.lowering.snapshot("load validation")?.clone()),
            write_budget: write.write_budget,
            catalog: Arc::clone(self.lowering.catalog),
            report: Report::First,
            repeat: RepeatRule::AcrossInput,
        };
        let streams = omnigraph_planner::validate_streams(fields.checks, fields.removal);
        self.built(
            id,
            ValidateExec::new(input, judge, Arc::clone(&write.db), streams),
        )
    }

    fn fragment_write(
        &mut self,
        id: NodeId,
        fields: FragmentWriteFields<'_>,
        input: Plan,
    ) -> Lowers<Plan> {
        let load = self.lowering.load.ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "FragmentWrite {id}: the lowering carries no load statement"
            ))
        })?;
        let write = load.write.as_ref().ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "FragmentWrite {id}: the lowering carries no write transaction"
            ))
        })?;
        if fields.spec.mode != LoadStmtMode::Overwrite {
            return Err(OmniError::manifest_internal(format!(
                "FragmentWrite {id}: {} routes to the executor's keyed adapters",
                fields.spec.mode.as_str()
            ))
            .into());
        }
        let table = load.request.target.table_key();
        if table != fields.spec.table {
            return Err(OmniError::manifest_internal(format!(
                "FragmentWrite {id}: the plan writes {} and the statement loads {table}",
                fields.spec.table
            ))
            .into());
        }
        let sink =
            LanceFragmentSink::new(table, input.schema(), write.clone(), fields.max_input_bytes);
        self.built(id, DataSinkExec::new(input, Arc::new(sink), None))
    }

    fn finish(&mut self, _root: NodeId, op: Plan) -> Lowers<Plan> {
        Ok(op)
    }
}

/// The argument a GQ aggregate runs over: `count($v)` counts the binding's
/// identity, every other aggregate its expression.
fn aggregate_argument(
    func: &AggFunc,
    arg: &IRExpr,
    ty: &omnigraph_compiler::types::ExprType,
) -> Projected {
    match arg {
        IRExpr::Variable(variable, _) if *func == AggFunc::Count => {
            Projected::Identity(variable.clone())
        }
        IRExpr::PropAccess { .. }
        | IRExpr::Nearest { .. }
        | IRExpr::Variable(_, _)
        | IRExpr::Param(_, _)
        | IRExpr::Literal(_, _)
        | IRExpr::Aggregate { .. }
        | IRExpr::AliasRef(_, _)
        | IRExpr::Binary { .. }
        | IRExpr::Not(_, _)
        | IRExpr::Cast { .. }
        | IRExpr::Neg { .. }
        | IRExpr::Call { .. }
        | IRExpr::IsNull { .. } => Projected::Expression(arg.clone(), ty.clone()),
    }
}

/// The compiler-owned column name of a return projection.
fn return_name(proj: &IRProjection) -> String {
    proj.column.clone()
}

/// The wide columns the return projection carries for the sort above it, each
/// once: the `PropAccess` keys and the declared tie-break columns, which the same
/// planner pass projects, so a missing one is a planner defect.
fn hidden_columns(
    keys: &[IROrdering],
    tiebreak: &[ColumnRef],
    input_schema: &Schema,
    id_column: &str,
) -> Result<Vec<String>> {
    let mut hidden: Vec<String> = Vec::new();
    for key in keys {
        match &key.expr {
            IRExpr::PropAccess {
                variable,
                property,
                ty: _,
            } => {
                let (name, _) = key_column(variable, property);
                if input_schema.column_with_name(&name).is_none() {
                    return Err(OmniError::manifest_internal(format!(
                        "the planned sort key column '{name}' is not in the sort input"
                    )));
                }
                if !hidden.contains(&name) {
                    hidden.push(name);
                }
            }
            IRExpr::AliasRef(_, _) => {}
            expr if computed_key(expr) => {}
            IRExpr::Nearest { .. }
            | IRExpr::Variable(_, _)
            | IRExpr::Param(_, _)
            | IRExpr::Literal(_, _)
            | IRExpr::Aggregate { .. }
            | IRExpr::Binary { .. }
            | IRExpr::Not(_, _)
            | IRExpr::Cast { .. }
            | IRExpr::Neg { .. }
            | IRExpr::Call { .. }
            | IRExpr::IsNull { .. } => {
                return Err(OmniError::manifest_internal(
                    "the planned sort key is not a property or an alias".to_string(),
                ));
            }
        }
    }
    for key in tiebreak {
        let (name, _) = tiebreak_column(key, id_column)?;
        if input_schema.column_with_name(&name).is_none() {
            return Err(OmniError::manifest_internal(format!(
                "the planned tie-break column '{name}' is not in the sort input"
            )));
        }
        if !hidden.contains(&name) {
            hidden.push(name);
        }
    }
    Ok(hidden)
}

/// Resolve a tie-break key declared by the plan to its runtime column: an
/// identity or edge type, or a value column a correlated read or a union
/// carries (`values.column`); with whether it is an identity's edge type,
/// compared by stable type id.
fn tiebreak_column(key: &ColumnRef, id_column: &str) -> Result<(String, bool)> {
    match key.property.as_deref() {
        Some(IDENTITY_MEMBER) => Ok((format!("{}.{id_column}", key.binding), false)),
        Some(property) => Ok(key_column(&key.binding, property)),
        None => Err(OmniError::manifest_internal(format!(
            "the planned tie-break '{key}' names no column"
        ))),
    }
}

/// The column a sort key on `variable.property` reads, and whether it is the
/// type part of an edge identity, [`EDGE_TYPE_MEMBER`], which reads the
/// type's name from [`EDGE_TYPE_COLUMN`] and orders it by stable type id; a
/// name read as a value (`$e.@type`, bound to `EDGE_TYPE_COLUMN`) orders as
/// text.
pub(crate) fn key_column(variable: &str, property: &str) -> (String, bool) {
    if property == EDGE_TYPE_MEMBER {
        (format!("{variable}.{EDGE_TYPE_COLUMN}"), true)
    } else {
        (format!("{variable}.{property}"), false)
    }
}

/// A sort key the projection below computes beside the return items: an
/// expression over the read's columns, not a column or an alias.
fn computed_key(expr: &IRExpr) -> bool {
    matches!(
        expr,
        IRExpr::Binary { .. }
            | IRExpr::Not(_, _)
            | IRExpr::Cast { .. }
            | IRExpr::Neg { .. }
            | IRExpr::Call { .. }
            | IRExpr::IsNull { .. }
    )
}

/// A column name `schema` does not hold, from `base`.
fn fresh_column(schema: &Schema, base: &str) -> String {
    let mut n = 0usize;
    loop {
        let candidate = format!("{base}_{n}");
        if schema.column_with_name(&candidate).is_none() {
            return candidate;
        }
        n += 1;
    }
}

/// The columns of `batch` in `names`' order, for a root whose operator emits
/// them in another: DataFusion's aggregate puts its group keys first.
pub(super) fn in_order(batch: RecordBatch, names: &[String]) -> Result<RecordBatch> {
    let schema = batch.schema();
    let current: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    if current.iter().copied().eq(names.iter().map(String::as_str)) {
        return Ok(batch);
    }
    let indices = names
        .iter()
        .map(|name| {
            schema.index_of(name).map_err(|_| {
                OmniError::manifest_internal(format!(
                    "the result carries no column '{name}' the return declares"
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    batch.project(&indices).map_err(OmniError::arrow_internal)
}

/// The return's column names in return order when the result node under the
/// root's sort and limit is an `Aggregate`; a `Projection` root, including one
/// above an aggregate, already emits its columns in order.
pub(super) fn return_order(plan: &PhysicalPlan) -> Option<Vec<String>> {
    let mut id = plan.root();
    loop {
        match plan.node(id)? {
            PhysicalNode::Sort { input, .. }
            | PhysicalNode::Limit { input, .. }
            | PhysicalNode::Page { input, .. } => id = *input,
            PhysicalNode::Aggregate { return_exprs, .. } => {
                return Some(return_exprs.iter().map(return_name).collect());
            }
            _ => return None,
        }
    }
}

/// `groups` keyed by value identity (`FloatIdentityKey`): a key whose type
/// holds a float groups by its bit pattern, so `-0.0` and `0.0` are two
/// groups as the reference's `identical` has them, where DataFusion's
/// grouping folds them into one. Each key's entry in the second vector is
/// the value type `restore_identity_groups` maps it back to, `None` for a
/// key grouped as it is.
fn identity_groups(
    groups: NamedExprs,
    schema: &Schema,
) -> Result<(NamedExprs, Vec<Option<arrow_schema::DataType>>)> {
    let mut keyed = Vec::with_capacity(groups.len());
    let mut restored = Vec::with_capacity(groups.len());
    for (expr, name) in groups {
        let value_type = expr
            .return_field(schema)
            .map_err(OmniError::datafusion)?
            .data_type()
            .clone();
        if FloatIdentityKey::key_type(&value_type) == value_type {
            keyed.push((expr, name));
            restored.push(None);
        } else {
            keyed.push((
                Arc::new(FloatIdentityKey::new(expr, value_type.clone())) as Arc<dyn PhysicalExpr>,
                name,
            ));
            restored.push(Some(value_type));
        }
    }
    Ok((keyed, restored))
}

/// The aggregate `plan`, or with any key `identity_groups` or a float
/// extremum (`aggregate_expr`) made, the operator that maps those columns
/// back to their values; `restored` holds one entry per output column, the
/// group keys first and then the aggregates.
fn restore_identity_groups(
    plan: Arc<dyn ExecutionPlan>,
    restored: &[Option<arrow_schema::DataType>],
) -> Result<Arc<dyn ExecutionPlan>> {
    if restored.iter().all(Option::is_none) {
        return Ok(plan);
    }
    Ok(Arc::new(super::operators::IdentityKeyAggregateExec::new(
        plan,
        restored.to_vec(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The pairings `built` admits and refuses. No `.gqt` case reaches a
    /// refusal, since every planned node agrees with its operator.
    #[test]
    fn a_declared_cut_must_match_the_operator_emission() {
        let refusal = |declared, emission| {
            shape_agrees(7, "Sort", declared, "SortExec", emission)
                .err()
                .map(|LowerError(error)| error.to_string())
        };
        assert_eq!(refusal(PipelineShape::Breaker, EmissionType::Final), None);
        assert_eq!(
            refusal(PipelineShape::Streaming, EmissionType::Incremental),
            None
        );
        let held = refusal(PipelineShape::Streaming, EmissionType::Final).unwrap();
        assert!(
            held.contains("node 7 `Sort` streams in the plan's cut but `SortExec` emits Final"),
            "{held}"
        );
        let leaked = refusal(PipelineShape::Breaker, EmissionType::Incremental).unwrap();
        assert!(
            leaked.contains(
                "`Sort` is a pipeline breaker in the plan's cut but `SortExec` emits Incremental"
            ),
            "{leaked}"
        );
        assert!(refusal(PipelineShape::Streaming, EmissionType::Both).is_some());
    }

    /// Which nodes carry a cut: every node with an input but the sink. A
    /// `declared_shape` that answered `None` would switch the check off.
    #[test]
    fn every_node_with_an_input_but_the_sink_declares_its_cut() {
        let source = PhysicalNode::OuterReference {
            outer_var: String::new(),
        };
        assert_eq!(declared_shape(&source), None);
        let filter = PhysicalNode::Filter {
            input: 0,
            filters: Vec::new(),
        };
        assert_eq!(declared_shape(&filter), Some(PipelineShape::Streaming));
        let sort = PhysicalNode::Sort {
            input: 0,
            order_by: Vec::new(),
            fetch: None,
            tiebreak: Vec::new(),
        };
        assert_eq!(declared_shape(&sort), Some(PipelineShape::Breaker));
        let join = PhysicalNode::HashJoin {
            probe: 0,
            build: 1,
            binding: String::new(),
            fallback: None,
        };
        assert_eq!(declared_shape(&join), Some(PipelineShape::Streaming));
        let sink = PhysicalNode::FragmentWrite {
            input: 0,
            spec: Box::new(omnigraph_planner::logical::FragmentWriteSpec {
                table: String::new(),
                version: None,
                mode: LoadStmtMode::Insert,
            }),
            max_input_bytes: 0,
            max_workers: 1,
        };
        assert_eq!(declared_shape(&sink), None);
    }
}

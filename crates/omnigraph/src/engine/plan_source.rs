//! The planner's view of a read query: the catalog and the pinned snapshot
//! behind `PlanSource`, the parameters behind the scanner's pushability
//! verdict, and the physical plan the engine's runner executes.

pub(super) mod indexes;
mod scan_access;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use lance::dataset::statistics::DatasetStatisticsExt;
use lance::datatypes::Field;
use lance_file::version::ConcreteFileVersion;
use omnigraph_compiler::CheckedRead;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::ir::{IRExpr, IROp, ParamMap, QueryIR};
use omnigraph_compiler::query::ast::Literal;
use omnigraph_compiler::settings::{DecisionPin, RrfPlan, SessionSettings, Traversal};
use omnigraph_compiler::types::Direction;
use omnigraph_planner::{
    AcceptInput, AcceptedBoundPlan, AcceptedPlan, AdjacencyProof, Bounds, DatasetPin,
    EXPAND_INDEXED_MAX_FRONTIER_ENV, EXPAND_INDEXED_MAX_HOPS_ENV, ExpandStatistics, Explain,
    FragmentStat, FullTextCoverage, GatePolicy, IndexFact, KeyIds, NodeTypeSpec, Operation, PassId,
    PlanError, PlanSource, PrefilterMode, ReplayEnvelope, ReplayRefusal, SideId, TableRef,
    Unrouted, ValidationLimits,
};

use super::ResolvedParams;
use super::planned_scans::PlannedScans;
use super::scan::ir_expr_to_df_expr;
use super::{fill_declared_params, validate_params};
use crate::db::Snapshot;
use crate::error::{OmniError, Result};
use crate::runtime_cache::CompiledQuery;
use crate::seams::{decide_seam, fail};

const KEY_WIDTH_BYTES: u64 = 8 + 8 + 32;

decide_seam! {
    /// Planning is about to open a query table to load its index metadata.
    /// Tests fail here to prove gathering fails rather than planning on an
    /// empty catalog.
    pub static QUERY_INDEX_FACTS_PRE_LOAD = ("query_index_facts.pre_load", Unreachable, [Fail]);
}

decide_seam! {
    /// The planner asked the source to split a filtered scan and the pinned
    /// table is not open yet. Tests fail here to prove the source's own error
    /// class reaches the caller.
    pub static QUERY_SCAN_ACCESS_PRE_TABLE_OPEN = ("query_scan_access.pre_table_open", Unreachable, [Fail]);
}

/// Max source-row frontier for which Expand uses the BTREE-indexed path.
/// Larger frontiers fall back to the in-memory CSR (dense / whole-graph). See
/// `docs/dev/execution.md`.
const DEFAULT_EXPAND_INDEXED_MAX_FRONTIER: u64 = 1024;

/// Max hop count for the indexed path (each hop is one indexed scan; very deep
/// traversals fan out toward whole-graph and are better served by CSR).
const DEFAULT_EXPAND_INDEXED_MAX_HOPS: u32 = 6;

/// The two indexed-path ceilings as the environment set them when the plan
/// was gathered, read once here and carried on every `Expand`'s cost inputs
/// and in the plan's assumptions.
#[derive(Debug, Clone, Copy)]
struct ExpandCaps {
    max_frontier: u64,
    max_hops: u32,
}

impl ExpandCaps {
    fn from_env() -> Self {
        Self {
            max_frontier: std::env::var(EXPAND_INDEXED_MAX_FRONTIER_ENV)
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(DEFAULT_EXPAND_INDEXED_MAX_FRONTIER),
            max_hops: std::env::var(EXPAND_INDEXED_MAX_HOPS_ENV)
                .ok()
                .and_then(|v| v.parse::<u32>().ok())
                .filter(|&v| v > 0)
                .unwrap_or(DEFAULT_EXPAND_INDEXED_MAX_HOPS),
        }
    }
}

/// The prefilter gates' policy as this process and session set it: the
/// `rrf_plan` setting and the two admission thresholds, read once here and
/// carried on the plan.
fn gate_policy(settings: &SessionSettings) -> GatePolicy {
    let defaults = GatePolicy::default();
    GatePolicy {
        mode: match settings.rrf_plan() {
            RrfPlan::Auto => PrefilterMode::Auto,
            RrfPlan::ForcePrefilter => PrefilterMode::ForcePrefilter,
            RrfPlan::ForcePostfilter => PrefilterMode::ForcePostfilter,
        },
        ratio: std::env::var("OMNIGRAPH_RRF_GATE_RATIO")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|r| r.is_finite() && *r >= 0.0)
            .unwrap_or(defaults.ratio),
        max_ids: std::env::var("OMNIGRAPH_RRF_GATE_MAX_IDS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(defaults.max_ids),
    }
}

/// The one gathered view a read plans from, shared by the run and by its
/// explain: everything the planner reads, and the binding the run lowers with.
pub(crate) struct QuerySource<'a> {
    /// The compiled query with every constant of a filter position folded to
    /// its bound value (`engine::constant`); the planner reads no other form.
    pub ir: QueryIR,
    /// The declaration `ir` was lowered from, as the type checker accepted
    /// it: acceptance derives the query's requirements from it.
    pub checked: CheckedRead,
    pub catalog: &'a Arc<Catalog>,
    /// The pinned snapshot of the user graph; `None` under the
    /// catalogue-only scope, where every table the planner asks for is a
    /// catalogue table and every storage statistic is absent.
    pub snapshot: Option<&'a Snapshot>,
    pub params: ResolvedParams,
    pub settings: &'a SessionSettings,
    memory_limit: u64,
    gate_policy: GatePolicy,
    expand_caps: ExpandCaps,
    table_stats: HashMap<String, TableStatistics>,
    /// The error the source met answering the planner's last lookup, handed
    /// back to the caller in place of the planner's wrapper.
    source_failure: std::sync::Mutex<Option<OmniError>>,
    /// The Lance plans `scan_access` builds to inspect, handed on to the run.
    planned: PlannedScans,
}

/// What one pinned table version says of itself before any query is asked:
/// derived from the immutable version alone, so computed once per pin.
struct PinnedTableFacts {
    file_bytes: Option<u64>,
    index_facts: Vec<IndexFact>,
    fragments: usize,
}

/// The stored bytes of each column of one pinned table version, by column
/// name (empty when Lance keeps no per-column statistics for its file format).
struct PinnedColumnBytes(HashMap<String, u64>);

struct TableStatistics {
    file_bytes: Option<u64>,
    column_bytes: HashMap<String, u64>,
    index_facts: Vec<IndexFact>,
    /// The pinned version's current fragments: one with none holds no row a
    /// full-text call could answer differently.
    fragments: usize,
}

impl<'a> QuerySource<'a> {
    /// The only I/O before planning: binds the parameters, reads the effective
    /// memory limit, the gate policy and the indexed-path ceilings once, and
    /// loads the Lance statistics the planner asks for.
    pub(crate) async fn gather(
        query: &CompiledQuery,
        catalog: &'a Arc<Catalog>,
        snapshot: Option<&'a Snapshot>,
        params: &ParamMap,
        settings: &'a SessionSettings,
    ) -> Result<QuerySource<'a>> {
        Self::gather_at(query, catalog, snapshot, params, settings, &query_clock()?).await
    }

    /// [`Self::gather`] under a clock reading taken before, for a request that
    /// runs several reads at one time.
    pub(crate) async fn gather_at(
        query: &CompiledQuery,
        catalog: &'a Arc<Catalog>,
        snapshot: Option<&'a Snapshot>,
        params: &ParamMap,
        settings: &'a SessionSettings,
        now: &Literal,
    ) -> Result<QuerySource<'a>> {
        let params = resolve_params(&query.ir, params, now)?;
        let ir = super::constant::fold_query_constants(&query.ir, params.shared())?;
        let table_stats = match snapshot {
            Some(snapshot) => query_table_statistics(&ir, snapshot).await?,
            None => HashMap::new(),
        };
        let mut source = QuerySource {
            ir,
            checked: query.checked.clone(),
            catalog,
            snapshot,
            params,
            settings,
            memory_limit: crate::instrumentation::query_memory_limit()
                .unwrap_or_else(|| settings.query_memory_bytes()),
            gate_policy: gate_policy(settings),
            expand_caps: ExpandCaps::from_env(),
            table_stats,
            source_failure: std::sync::Mutex::new(None),
            planned: PlannedScans::default(),
        };
        source
            .load_column_statistics(&Operation::Query(Box::new(source.ir.clone())))
            .await?;
        Ok(source)
    }

    /// The memory constants the planner declares against: the change-feed
    /// values, so one explain document reads the same on every operation, and
    /// the memory limit `gather` captured, which sizes the run's pool.
    /// The scan plans planning builds on this source, for the run to take.
    pub(crate) fn planned(&self) -> PlannedScans {
        self.planned.clone()
    }

    pub(crate) fn bounds(&self) -> Bounds {
        engine_bounds(
            self.memory_limit,
            crate::storage_layer::KEYED_WRITE_MAX_BYTES,
            1,
        )
    }

    fn take_source_failure(&self) -> Option<OmniError> {
        self.take_source_failure_inner()
    }
}

/// The engine's bounds for one plan: the change-feed constants, the pool
/// `memory_limit` sizes, the bound on one staged load input (the session's
/// `write_max_bytes` for a load, the keyed constant for a query's document),
/// and the workers one load phase runs at once (the session's
/// `stage_write_concurrency` for a load, 1 for a query's document).
pub(crate) fn engine_bounds(
    memory_limit: u64,
    load_write_max_bytes: u64,
    load_workers_max: usize,
) -> Bounds {
    Bounds {
        hydration_chunk_hard_bytes: 2 * crate::storage_layer::KEYED_WRITE_MAX_BYTES,
        key_width_bytes: KEY_WIDTH_BYTES,
        ordered_scan_memory_bytes: crate::table_store::ORDERED_SCAN_MEMORY_BYTES,
        ordered_scan_max_input_batch_bytes: crate::table_store::ORDERED_SCAN_MAX_INPUT_BATCH_BYTES,
        query_memory_pool_bytes: memory_limit,
        late_materialization_only: false,
        load_workers_max: u32::try_from(load_workers_max).unwrap_or(u32::MAX).max(1),
        load_write_max_bytes,
        source_partition_bytes: u64::try_from(super::csv_slice_bytes()).unwrap_or(u64::MAX),
    }
}

impl<'a> QuerySource<'a> {
    fn take_source_failure_inner(&self) -> Option<OmniError> {
        self.source_failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// The pinned snapshot, or the catalogue-only refusal naming `what`.
    pub(super) fn snapshot(&self, what: &str) -> Result<&'a Snapshot> {
        self.snapshot.ok_or_else(|| super::no_graph_storage(what))
    }

    async fn load_column_statistics(&mut self, operation: &Operation) -> Result<()> {
        let Some(snapshot) = self.snapshot else {
            return Ok(());
        };
        if self.table_stats.is_empty() {
            return Ok(());
        }
        let tables = omnigraph_planner::optimizer::column_statistics_needed(operation, self)
            .map_err(plan_error)?;
        for type_key in tables {
            if !self.table_stats.contains_key(&type_key) {
                continue;
            }
            let column_bytes = snapshot
                .derived_from_table(&type_key, |dataset| async move {
                    crate::instrumentation::record_table_fact_derivation();
                    if dataset.manifest().data_storage_format.lance_file_format()
                        == ConcreteFileVersion::V1
                    {
                        return Ok(PinnedColumnBytes(HashMap::new()));
                    }
                    let dataset = Arc::new(dataset);
                    let stats = dataset
                        .calculate_data_stats()
                        .await
                        .map_err(OmniError::storage)?;
                    let fields: HashMap<u32, u64> = stats
                        .fields
                        .into_iter()
                        .map(|field| (field.id, field.bytes_on_disk))
                        .collect();
                    Ok(PinnedColumnBytes(
                        dataset
                            .schema()
                            .fields
                            .iter()
                            .filter_map(|field| {
                                field_data_bytes(field, &fields)
                                    .map(|size| (field.name.clone(), size))
                            })
                            .collect(),
                    ))
                })
                .await;
            let column_bytes = match column_bytes {
                Ok(column_bytes) => column_bytes,
                Err(error) => {
                    tracing::debug!(%error, %type_key, "column statistics unavailable; using manifest estimate");
                    continue;
                }
            };
            if let Some(stats) = self.table_stats.get_mut(&type_key) {
                stats.column_bytes.extend(
                    column_bytes
                        .0
                        .iter()
                        .map(|(name, size)| (name.clone(), *size)),
                );
            }
        }
        Ok(())
    }
}

impl PlanSource for QuerySource<'_> {
    /// A table the snapshot does not hold has no rows, so nothing is refused;
    /// otherwise the coverage its pinned index facts and fragments establish,
    /// the rule replay applies to the same version.
    fn full_text_coverage(&self, type_key: &str, property: &str) -> FullTextCoverage {
        match self.table_stats.get(type_key) {
            Some(stats) => {
                FullTextCoverage::of_table(&stats.index_facts, property, stats.fragments)
            }
            None => FullTextCoverage::Full,
        }
    }

    fn canonical_key_id(
        &self,
        type_key: &str,
        value: &IRExpr,
    ) -> std::result::Result<Option<String>, PlanError> {
        let literal = match value {
            IRExpr::Literal(value, _) => Some(value),
            IRExpr::Param(name, _) => self.params.shared().get(name),
            _ => None,
        };
        let Some(literal) = literal else {
            return Ok(None);
        };
        canonical_key_id_of(self.catalog, type_key, literal, value.ty())
            .map_err(|error| PlanError::Internal(error.to_string()))
    }

    fn scan_runtime_input(
        &self,
        scan: &omnigraph_planner::ScanSpec,
    ) -> Option<omnigraph_planner::RuntimeInput> {
        scan.filter
            .as_ref()
            .is_some_and(|predicate| {
                predicate
                    .gq_filters()
                    .iter()
                    .any(super::search::is_search_filter)
            })
            .then_some(omnigraph_planner::RuntimeInput::SearchFilter)
    }

    fn index_split<'a>(
        &'a self,
        scan: &'a omnigraph_planner::ScanSpec,
    ) -> omnigraph_planner::IndexSplitFuture<'a> {
        Box::pin(async move {
            let split = async {
                fail(&QUERY_SCAN_ACCESS_PRE_TABLE_OPEN)?;
                scan_access::index_split(self, scan).await
            };
            split.await.map_err(|error| {
                let detail = error.to_string();
                *self
                    .source_failure
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error);
                PlanError::Source { detail }
            })
        })
    }

    fn index_facts(&self, dataset_key: &str) -> Vec<IndexFact> {
        self.table_stats
            .get(dataset_key)
            .map(|stats| stats.index_facts.clone())
            .unwrap_or_default()
    }

    fn traversal_work_limit(&self) -> Option<u64> {
        self.ir
            .has_edge_selections()
            .then(|| self.settings.traversal_work_limit())
    }

    fn schema(&self, side: SideId) -> std::result::Result<SchemaRef, PlanError> {
        Err(PlanError::Unresolved {
            detail: format!("a query plan names its scans by type, not by side {side:?}"),
        })
    }

    fn fragments(&self, _side: SideId) -> Vec<FragmentStat> {
        Vec::new()
    }

    fn adjacency_proof(&self) -> Option<&AdjacencyProof> {
        None
    }

    /// The pool every breaker of this query reserves from.
    fn query_memory_pool_bytes(&self) -> u64 {
        self.memory_limit
    }

    fn table_data_bytes(&self, type_key: &str) -> Option<u64> {
        self.table_stats.get(type_key)?.file_bytes
    }

    fn column_data_bytes(&self, type_key: &str, column: &str) -> Option<u64> {
        self.table_stats
            .get(type_key)?
            .column_bytes
            .get(column)
            .copied()
    }

    /// The scan keeps the catalog's key (`node:<type_name>`), never the
    /// entry's own: a historical read view binds a renamed type's old dataset
    /// under its current name, and the old name is unknown to the catalog.
    fn node_type(&self, type_name: &str) -> std::result::Result<NodeTypeSpec, PlanError> {
        let node_type =
            self.catalog
                .query_node_type(type_name)
                .ok_or_else(|| PlanError::Unresolved {
                    detail: format!("unknown node type `{type_name}`"),
                })?;
        let type_key = format!("node:{type_name}");
        let (table, version, row_count) = if let Some(table) = super::catalogue::table(type_name) {
            (TableRef::catalogue(type_key), None, Some(table.row_count()))
        } else {
            let snapshot = self
                .snapshot(&format!("the stored type `{type_name}`"))
                .map_err(|error| PlanError::Unresolved {
                    detail: error.to_string(),
                })?;
            match snapshot.dataset(&type_key) {
                Some(entry) => (
                    TableRef::dataset(
                        type_key,
                        entry.dataset_path.clone(),
                        entry.native_dataset_branch.clone(),
                    ),
                    Some(
                        entry
                            .version_metadata
                            .staged_version()
                            .unwrap_or(entry.published_dataset_version),
                    ),
                    Some(entry.entity_count),
                ),
                None => (TableRef::dataset(type_key, String::new(), None), None, None),
            }
        };
        Ok(NodeTypeSpec {
            table,
            version,
            columns: self.catalog.system_columns,
            schema: node_type.arrow_schema.clone(),
            key: node_type.key.clone().unwrap_or_default(),
            object_columns: node_type
                .node_object_fields()
                .map(|field| field.name().clone())
                .collect(),
            object_fields: node_type
                .node_object_members()
                .map(|(member, field)| {
                    arrow_schema::Field::new(member, field.data_type().clone(), field.is_nullable())
                })
                .collect(),
            row_count,
        })
    }

    fn list_parameter_len(&self, name: &str) -> Option<usize> {
        match self.params.shared().get(name)? {
            Literal::List(items) => Some(items.len()),
            _ => None,
        }
    }

    /// The scan lowers exactly the conjuncts `ir_expr_to_df_expr` can express;
    /// the schema argument only types a literal, never the verdict.
    fn filter_pushable(&self, filter: &IRExpr) -> bool {
        ir_expr_to_df_expr(filter, self.params.shared(), None).is_some()
    }

    /// The manifest's `entity_count` of the edge type and its two endpoint
    /// types in the pinned snapshot; `None` when any of the three tables is
    /// absent from it.
    fn expand_statistics(&self, edge_type: &str, direction: Direction) -> Option<ExpandStatistics> {
        let edge_def = self.catalog.edge_types.get(edge_type)?;
        let snapshot = self.snapshot?;
        let edge_count = snapshot.dataset(&format!("edge:{edge_type}"))?.entity_count;
        let (src_type, dst_type) = match direction {
            Direction::Out | Direction::Both => (&edge_def.from_type, &edge_def.to_type),
            Direction::In => (&edge_def.to_type, &edge_def.from_type),
        };
        let node_count = |type_name: &str| {
            snapshot
                .dataset(&format!("node:{type_name}"))
                .map(|entry| entry.entity_count)
        };
        Some(ExpandStatistics {
            edge_count,
            src_node_count: node_count(src_type)?,
            dst_node_count: node_count(dst_type)?,
            max_frontier_cap: self.expand_caps.max_frontier,
            max_hops_cap: self.expand_caps.max_hops,
        })
    }

    fn edge_dataset(&self, edge_type: &str) -> Option<DatasetPin> {
        self.snapshot?
            .dataset(&super::edge_table_key(edge_type))
            .map(super::dataset_pin)
    }

    fn catalogue_fingerprint(&self, type_key: &str) -> Option<String> {
        super::catalogue::table_of_key(type_key).map(|table| table.fingerprint.clone())
    }

    fn traversal(&self) -> Traversal {
        self.settings.traversal()
    }

    fn pinned_choice(&self, pass: PassId, bindings: &[&str], choices: &[&str]) -> Option<usize> {
        DecisionPin::choice_among(self.settings.pins(), pass.name(), bindings, choices)
    }

    fn ann_nprobes(&self) -> Option<usize> {
        self.settings.ann_nprobes()
    }

    fn gate_policy(&self) -> GatePolicy {
        self.gate_policy
    }

    fn explain_dump_dir(&self) -> Option<std::path::PathBuf> {
        self.settings
            .explain_dump_dir()
            .map(std::path::PathBuf::from)
    }
}

/// A query shape the planner refuses by design: the caller's error, a bad
/// request carrying the planner's diagnostic on every door.
fn unsupported_query(diagnostic: Box<omnigraph_compiler::QueryDiagnostic>) -> OmniError {
    OmniError::Compiler(omnigraph_compiler::error::CompilerError::Query(diagnostic))
}

/// A planning failure outside the gate: a refusal by design keeps its
/// diagnostic, a full-text index with no segment is the typed conflict (as
/// in the gate's [`unaccepted`]), anything else is a planner defect.
fn plan_error(error: PlanError) -> OmniError {
    match error {
        PlanError::Unsupported(diagnostic) => unsupported_query(diagnostic),
        PlanError::FullTextIndexRequired { index } => OmniError::FullTextIndexRequired { index },
        other => no_plan(other),
    }
}

fn no_plan(reason: impl std::fmt::Display) -> OmniError {
    OmniError::manifest_internal(format!(
        "the planner built no plan for this query: {reason}"
    ))
}

/// The query's parameters with every omitted nullable one bound to null and
/// `now()` bound to `now`; an omitted required one is the error the query
/// answers.
fn resolve_params(ir: &QueryIR, params: &ParamMap, now: &Literal) -> Result<ResolvedParams> {
    let mut resolved = params.clone();
    fill_declared_params(&mut resolved, &ir.params)?;
    let now_name = omnigraph_compiler::query::ast::NOW_PARAM_NAME;
    if resolved.contains_key(now_name) {
        return Err(OmniError::manifest(format!(
            "param '{now_name}': reserved for now() and cannot be bound"
        )));
    }
    resolved.insert(now_name.to_string(), now.clone());
    validate_params(&resolved, &ir.params)?;
    Ok(ResolvedParams(Arc::new(resolved)))
}

/// The clock as `now()` reads it.
pub(crate) fn query_clock() -> Result<Literal> {
    time::OffsetDateTime::from(crate::dst_clock::system_time_now())
        .truncate_to_millisecond()
        .format(&time::format_description::well_known::Rfc3339)
        .map(Literal::DateTime)
        .map_err(|error| OmniError::manifest(format!("failed to format now(): {error}")))
}

/// The canonical id of the node of `type_key` whose single String key is
/// `value` (typed `ty`), as every write path derives it; `None` when the
/// type is not keyed by one String property or the value is no String.
pub(crate) fn canonical_key_id_of(
    catalog: &Catalog,
    type_key: &str,
    value: &Literal,
    ty: &omnigraph_compiler::ExprType,
) -> Result<Option<String>> {
    use omnigraph_compiler::{ExprType, ScalarType};
    let Some(node) = type_key
        .strip_prefix("node:")
        .and_then(|name| catalog.query_node_type(name))
    else {
        return Ok(None);
    };
    let Some([key]) = node.key.as_deref() else {
        return Ok(None);
    };
    let string_key = node
        .properties
        .get(key)
        .is_some_and(|property| property.scalar == ScalarType::String && !property.list);
    let string_value = matches!(
        ty,
        ExprType::Value {
            scalar: ScalarType::String,
            list: false,
            ..
        }
    );
    if !string_key || !string_value || !matches!(value, Literal::String(_)) {
        return Ok(None);
    }
    let array = super::typed_value::typed_literal_to_array(value, ty, 1)?;
    crate::loader::canonical_key_id(&[array], 0)
}

/// Acceptance's derivation of a key's canonical id: the same function the
/// plan source narrows a key with, so a narrowed id is re-derived. A value
/// the derivation fails on yields no id, so acceptance refuses the narrowed
/// conjunct rather than admitting it.
struct CatalogKeys<'c>(&'c Catalog);

impl KeyIds for CatalogKeys<'_> {
    fn canonical_key_id(
        &self,
        type_key: &str,
        value: &Literal,
        ty: &omnigraph_compiler::ExprType,
    ) -> Option<String> {
        canonical_key_id_of(self.0, type_key, value, ty)
            .ok()
            .flatten()
    }
}

/// The failure of a read's planning or acceptance: a refusal by design is the
/// caller's error with its diagnostic, a full-text index with no segment is
/// the typed conflict, an exhausted validation limit is a resource outcome,
/// and anything else is a planner defect.
fn unaccepted(reason: Unrouted) -> OmniError {
    match reason {
        Unrouted::UnsupportedQuery { diagnostic } => unsupported_query(diagnostic),
        Unrouted::FullTextIndexRequired { index } => OmniError::FullTextIndexRequired { index },
        Unrouted::ValidationExhausted { limit, value } => OmniError::ResourceLimitExceeded {
            resource: format!("plan validation {limit}"),
            limit: value,
            actual: value.saturating_add(1),
        },
        reason => no_plan(reason.to_json()),
    }
}

impl QuerySource<'_> {
    /// A failed planning or acceptance as the caller sees it: the error the
    /// source met answering the planner, when it met one, else the
    /// planner's own reason.
    fn unaccepted(&self, reason: Unrouted) -> OmniError {
        self.take_source_failure()
            .unwrap_or_else(|| unaccepted(reason))
    }

    fn accept_input<'s>(&'s self, keys: &'s CatalogKeys<'s>) -> AcceptInput<'s> {
        AcceptInput {
            checked: &self.checked,
            catalog: self.catalog,
            ir: &self.ir,
            params: self.params.shared(),
            keys,
            limits: ValidationLimits::DEFAULT,
        }
    }
}

/// Plan the read and accept the plan, without explain diagnostics.
pub(crate) async fn accept_query(source: &QuerySource<'_>) -> Result<AcceptedPlan> {
    let keys = CatalogKeys(source.catalog);
    omnigraph_planner::accept_query(&source.accept_input(&keys), source, &source.bounds())
        .await
        .map_err(|reason| source.unaccepted(reason))
}

/// Accept a replayed plan: `query` recompiled against the replay target's
/// catalog, its constants folded under the plan's own parameter values, and
/// the plan checked against the requirements derived from it.
pub(crate) fn accept_replay(
    query: &CompiledQuery,
    envelope: ReplayEnvelope,
    catalog: &Arc<Catalog>,
) -> Result<AcceptedBoundPlan> {
    let params = Arc::clone(&envelope.plan.values.params);
    let ir = super::constant::fold_query_constants(&query.ir, &params)?;
    let keys = CatalogKeys(catalog);
    let input = AcceptInput {
        checked: &query.checked,
        catalog,
        ir: &ir,
        params: &params,
        keys: &keys,
        limits: ValidationLimits::DEFAULT,
    };
    omnigraph_planner::accept_replay(envelope, &input).map_err(replay_refused)
}

/// Re-establish from the pinned snapshot every full-text coverage fact a
/// replayed plan records, since a serialized fact cannot vouch for itself:
/// a pinned dataset version fixes its index coverage, so a recorded value
/// that differs, or one for a table the plan pins no version of, is invalid
/// evidence. The dataset pins are checked first (`plan_pins_snapshot`).
pub(crate) async fn replayed_coverage_holds(
    plan: &omnigraph_planner::PhysicalPlan,
    snapshot: &Snapshot,
) -> Result<()> {
    let refuse = |reason: String| replay_refused(ReplayRefusal::InvalidEvidence { reason });
    for (key, recorded) in &plan.assumptions().full_text {
        let Some((type_key, property)) = key.rsplit_once('.') else {
            return Err(refuse(format!(
                "the plan records full-text coverage under `{key}`, which names no table property"
            )));
        };
        if !plan.assumptions().datasets.contains_key(type_key) {
            return Err(refuse(format!(
                "the plan records full-text coverage of `{key}` without pinning `{type_key}`"
            )));
        }
        let actual = match snapshot.dataset(type_key) {
            Some(_) => {
                let dataset = snapshot.open_lance_dataset(type_key).await?;
                FullTextCoverage::of_table(
                    &indexes::gather(&dataset).await?,
                    property,
                    dataset.get_fragments().len(),
                )
            }
            None => FullTextCoverage::Full,
        };
        if actual != *recorded {
            return Err(refuse(format!(
                "the plan records full-text coverage {recorded:?} of `{key}`; the pinned snapshot holds {actual:?}"
            )));
        }
    }
    Ok(())
}

/// A refused replay as the caller sees it: replanning is a conflict to
/// resolve by resubmitting the query, invalid evidence is a bad request, an
/// exhausted limit is a resource outcome.
pub(crate) fn replay_refused(refusal: ReplayRefusal) -> OmniError {
    match refusal {
        ReplayRefusal::ReplanRequired { reason } => {
            OmniError::manifest_conflict(format!("the saved plan cannot be replayed: {reason}"))
        }
        ReplayRefusal::IncompatibleFacts { prerequisite } => OmniError::manifest_conflict(format!(
            "the saved plan's facts changed; replan the query: {prerequisite}"
        )),
        ReplayRefusal::InvalidEvidence { reason } => {
            OmniError::manifest(format!("the saved plan is not accepted: {reason}"))
        }
        ReplayRefusal::Exhausted { limit, value } => OmniError::ResourceLimitExceeded {
            resource: format!("plan validation {limit}"),
            limit: value,
            actual: value.saturating_add(1),
        },
    }
}

/// What one acceptance built for a compiled query: the explain document of
/// the accepted plan and the plan the runner executes.
pub(crate) struct ExplainedQuery {
    pub explain: Explain,
    pub accepted: AcceptedPlan,
}

/// [`accept_query`] with the accepted plan's explain document, rendered from
/// the same planning run; it validates exactly what a run validates.
pub(crate) async fn explain_query(source: &QuerySource<'_>) -> Result<ExplainedQuery> {
    let keys = CatalogKeys(source.catalog);
    let (accepted, explain) = omnigraph_planner::accept_query_explained(
        &source.accept_input(&keys),
        source,
        &source.bounds(),
    )
    .await
    .map_err(|reason| source.unaccepted(reason))?;
    Ok(ExplainedQuery { explain, accepted })
}

/// Index metadata from the accepted table version; no table payload is read.
pub(crate) async fn load_index_facts(
    snapshot: &Snapshot,
    type_key: &str,
) -> Result<Vec<IndexFact>> {
    let dataset = snapshot.open_lance_dataset(type_key).await?;
    indexes::gather(&dataset).await
}

async fn query_table_statistics(
    ir: &QueryIR,
    snapshot: &Snapshot,
) -> Result<HashMap<String, TableStatistics>> {
    let mut types = BTreeMap::new();
    let mut pending = vec![ir.pipeline.as_slice()];
    while let Some(ops) = pending.pop() {
        for op in ops {
            match op {
                IROp::NodeScan {
                    type_name,
                    variable: _,
                    filters: _,
                } => {
                    types.entry(format!("node:{type_name}")).or_insert(false);
                }
                IROp::Expand {
                    edges,
                    src_type,
                    dst_type,
                    src_var: _,
                    dst_var: _,
                    min_hops: _,
                    max_hops: _,
                    dst_filters: _,
                    edge_binding: _,
                } => {
                    types.entry(format!("node:{src_type}")).or_insert(false);
                    types.insert(format!("node:{dst_type}"), true);
                    for member in edges.members() {
                        types
                            .entry(format!("edge:{}", member.edge_type))
                            .or_insert(false);
                    }
                }
                IROp::AntiJoin {
                    inner,
                    outer_var: _,
                    predicate: _,
                } => pending.push(inner),
                IROp::Filter(_) => {}
            }
        }
    }
    let mut bytes = HashMap::new();
    for (type_key, destination) in types {
        if super::catalogue::table_of_key(&type_key).is_some()
            || snapshot.dataset(&type_key).is_none()
        {
            continue;
        }
        fail(&QUERY_INDEX_FACTS_PRE_LOAD)?;
        let base = snapshot
            .derived_from_table(&type_key, |dataset| async move {
                crate::instrumentation::record_table_fact_derivation();
                let size = dataset
                    .get_fragments()
                    .iter()
                    .flat_map(|fragment| fragment.metadata().files.iter())
                    .try_fold(0u64, |total, file| {
                        file.file_size_bytes
                            .get()
                            .map(|size| total.saturating_add(size.get()))
                    });
                Ok(PinnedTableFacts {
                    file_bytes: size,
                    index_facts: indexes::gather(&dataset).await?,
                    fragments: dataset.get_fragments().len(),
                })
            })
            .await?;
        bytes.insert(
            type_key,
            TableStatistics {
                file_bytes: destination.then_some(base.file_bytes).flatten(),
                column_bytes: HashMap::new(),
                index_facts: base.index_facts.clone(),
                fragments: base.fragments,
            },
        );
    }
    Ok(bytes)
}

/// A projected parent includes each nested field's physical storage.
fn field_data_bytes(field: &Field, bytes: &HashMap<u32, u64>) -> Option<u64> {
    let own = *bytes.get(&u32::try_from(field.id).ok()?)?;
    field.children.iter().try_fold(own, |total, child| {
        field_data_bytes(child, bytes).map(|size| total.saturating_add(size))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::DataType;

    use crate::db::{Omnigraph, ReadTarget};
    use crate::engine::context::QueryContext;
    use crate::engine::expr::{ProjectionContext, collect_node_bindings};
    use crate::engine::lower::Lowering;
    use crate::engine::{EmbeddingResolver, EngineContext, GraphIndexHandle};
    use crate::instrumentation::with_query_memory_limit;

    const SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I64
}
node Doc {
    title: String @key
}
edge Likes: Person -> Doc
"#;

    const QUERIES: &str = r#"
query liked() {
    match { $p: Person $p likes $d }
    return { $p.name, $d.title }
}
query nobody_older() {
    match {
        $p: Person
        not {
            $q: Person
            $q.age > $p.age
        }
    }
    return { $p.name }
}
query likes_nothing() {
    match { $p: Person not { $p likes $d } }
    return { $p.name }
}
query people() { match { $p: Person } return { count($p) as n } }
"#;

    fn compile(catalog: &Catalog, name: &str) -> CompiledQuery {
        let statement = omnigraph_compiler::find_read_statement(QUERIES, name).unwrap();
        let checked = CheckedRead::check(catalog, statement.decl()).unwrap();
        let ir = omnigraph_compiler::lower_query(catalog, checked.query()).unwrap();
        CompiledQuery {
            ir: Arc::new(ir),
            checked,
        }
    }

    /// GQT cannot inspect gathered facts or the catalog's version origin.
    #[tokio::test]
    async fn index_facts_cover_root_edge_and_nested_reads_at_the_pinned_version() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
                .await
                .unwrap(),
        );
        let session = crate::Session::from_defaults(Arc::clone(&db), SessionSettings::default());
        session
            .load_jsonl(
                concat!(
                    "{\"type\":\"Person\",\"data\":{\"name\":\"a\",\"age\":1}}\n",
                    "{\"type\":\"Doc\",\"data\":{\"title\":\"d\"}}\n",
                    "{\"edge\":\"Likes\",\"from\":\"a\",\"to\":\"d\"}\n"
                ),
                crate::loader::LoadMode::Overwrite,
            )
            .await
            .unwrap();
        session.ensure_indices_as(None).await.unwrap();
        let settings = SessionSettings::default();
        let (view, catalog) = db
            .capture_read_view(ReadTarget::branch("main"))
            .await
            .unwrap();
        for (name, expected) in [
            ("people", vec!["node:Person"]),
            ("liked", vec!["edge:Likes", "node:Doc", "node:Person"]),
            (
                "likes_nothing",
                vec!["edge:Likes", "node:Doc", "node:Person"],
            ),
        ] {
            let ir = compile(&catalog, name);
            let source = QuerySource::gather(
                &ir,
                &catalog,
                Some(&view.snapshot),
                &ParamMap::new(),
                &settings,
            )
            .await
            .unwrap();
            let mut keys: Vec<_> = source.table_stats.keys().map(String::as_str).collect();
            keys.sort_unstable();
            assert_eq!(keys, expected, "{name}");
            let operation = Operation::Query(Box::new(source.ir.clone()));
            let decision = omnigraph_planner::route(
                &operation,
                &source,
                omnigraph_planner::RouteOverride::Registry,
                &source.bounds(),
            );
            let decision = decision.finalize(&source).await;
            let statistics = decision.explain().unwrap().statistics.as_ref().unwrap();
            for key in expected {
                let facts = source.index_facts(key);
                assert!(!facts.is_empty(), "{name} {key}");
                let statistic = statistics
                    .iter()
                    .filter(|s| s.statistic == format!("index_facts({key})"))
                    .collect::<Vec<_>>();
                assert_eq!(statistic.len(), 1, "{name} {key}");
                assert_eq!(
                    serde_json::from_str::<Vec<IndexFact>>(&statistic[0].value).unwrap(),
                    facts
                );
                assert!(statistic[0].origin.contains(&format!(
                    "version {}",
                    super::super::dataset_pin(view.snapshot.dataset(key).unwrap()).version
                )));
            }
        }
    }

    /// Rust and not `.gqt`: the claim is which map the lowering projects a bare
    /// binding through, and rows cannot tell the plan's map from the IR's.
    #[tokio::test]
    async fn plan_bindings_equal_the_ir_pipeline_bindings() {
        let dir = tempfile::tempdir().unwrap();
        let db = Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap();
        let (view, catalog) = db
            .capture_read_view(ReadTarget::branch("main"))
            .await
            .unwrap();
        let settings = SessionSettings::default();
        for (name, bound) in [
            ("liked", 2),
            ("nobody_older", 2),
            ("likes_nothing", 2),
            ("people", 1),
        ] {
            let query = compile(&catalog, name);
            let source = QuerySource::gather(
                &query,
                &catalog,
                Some(&view.snapshot),
                &ParamMap::new(),
                &settings,
            )
            .await
            .unwrap();
            let accepted = accept_query(&source).await.unwrap();
            let plan = accepted.plan();
            let mut from_ir = HashMap::new();
            collect_node_bindings(&query.ir.pipeline, &mut from_ir);
            assert_eq!(from_ir.len(), bound, "{name}");
            assert_eq!(
                ProjectionContext::for_plan(&catalog, plan).bindings(),
                &from_ir,
                "{name}"
            );
        }
    }

    /// Rust and not `.gqt`: a case cannot change the ambient limit between
    /// gathering and running, which is the only time the two reads differ.
    #[tokio::test]
    async fn the_limit_gather_captured_sizes_the_plan_the_lowering_and_the_pool() {
        const CAPTURED: u64 = 3 * 1024 * 1024;
        let dir = tempfile::tempdir().unwrap();
        let db = Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap();
        let (view, catalog) = db
            .capture_read_view(ReadTarget::branch("main"))
            .await
            .unwrap();
        let settings = SessionSettings::default();
        let query = compile(&catalog, "liked");
        let source = with_query_memory_limit(
            CAPTURED,
            QuerySource::gather(
                &query,
                &catalog,
                Some(&view.snapshot),
                &ParamMap::new(),
                &settings,
            ),
        )
        .await
        .unwrap();
        with_query_memory_limit(2 * CAPTURED, async {
            assert_eq!(source.bounds().query_memory_pool_bytes, CAPTURED);
            assert_eq!(source.query_memory_pool_bytes(), CAPTURED);
            let accepted = accept_query(&source).await.unwrap();
            assert_eq!(accepted.plan().assumptions().memory_limit, CAPTURED);
            let accepted =
                crate::engine::bind::bind(accepted, &source, &EmbeddingResolver::explain())
                    .await
                    .unwrap();
            let bound = accepted.bound();
            let context = EngineContext {
                snapshot: Some(&view.snapshot),
                catalog: &catalog,
                graph_index: Arc::new(GraphIndexHandle::none()),
                load: None,
                planned: Default::default(),
            };
            let lowering = Lowering::new(bound, &context);
            assert_eq!(lowering.plan.assumptions().memory_limit, CAPTURED);
            let ctx = QueryContext::new(bound.plan.assumptions().memory_limit).unwrap();
            assert_eq!(ctx.memory_limit(), CAPTURED);
        })
        .await;
    }

    #[test]
    fn nested_field_statistics_follow_ids_and_require_every_child() {
        let arrow = arrow_schema::Field::new(
            "renamed",
            DataType::List(Arc::new(arrow_schema::Field::new(
                "item",
                DataType::Utf8,
                true,
            ))),
            true,
        );
        let mut field = Field::try_from(&arrow).unwrap();
        field.id = 4;
        field.children[0].id = 9;
        assert_eq!(
            field_data_bytes(&field, &HashMap::from([(4, 8), (9, 40)])),
            Some(48)
        );
        assert_eq!(field_data_bytes(&field, &HashMap::from([(4, 8)])), None);
        assert_eq!(
            field_data_bytes(&field, &HashMap::from([(4, 0), (9, 0)])),
            Some(0)
        );
    }
}

#[cfg(test)]
mod key_tests;

//! Executable read planning and diagnostic routing. Read planning returns a
//! physical plan or a typed failure; routing includes explain diagnostics and
//! sends unsupported operations to the executor with a typed reason.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io::Write;

use arrow_schema::SchemaRef;
use omnigraph_compiler::ir::{IRExpr, QueryIR};
use omnigraph_compiler::query::ast::LoadStmtMode;
use omnigraph_compiler::settings::{DecisionPin, SettingId, Traversal};
use omnigraph_compiler::types::Direction;
use serde_json::{Value, json};

use crate::error::PlanError;
use crate::explain::{EntrySummary, Explain, OperationSummary};
use crate::logical::{Census, LogicalPlan};
use crate::operation::{Operation, TableSource};
use crate::optimizer::{
    Bounds, Optimized, physical_plan, physical_plan_with, resolve, rewrite, rewrite_with,
};
use crate::passes::PassId;
use crate::physical::{
    Assumptions, DatasetPin, GatePolicy, NodeId, PhysicalNode, PhysicalPlan, StatisticSource,
};
use crate::registry::{Coverage, Entry, Route, coverage, lookup};
use crate::route::RouteOverride;
use crate::source::{
    AdjacencyProof, EXPAND_INDEXED_MAX_FRONTIER_ENV, EXPAND_INDEXED_MAX_HOPS_ENV, ExpandStatistics,
    FragmentStat, FullTextCoverage, IndexFact, NodeTypeSpec, PlanSource, SideId,
};
use crate::validate::subset::{Role, Rule, Tracer};
use crate::validate::{self, AcceptInput, AcceptedPlan, ValidationError};

/// A `PlanSource` that records what the planner read through it: the
/// parameter names of every filter it asked about and every setting, so the
/// plan can carry them as its `Assumptions`.
struct Recorded<'s> {
    source: &'s dyn PlanSource,
    read: RefCell<Assumptions>,
}

impl<'s> Recorded<'s> {
    fn new(source: &'s dyn PlanSource, has_wildcard_traversal: bool) -> Self {
        let read = Assumptions {
            has_wildcard_traversal,
            ..Assumptions::default()
        };
        Self {
            source,
            read: RefCell::new(read),
        }
    }

    /// Everything read so far, with the policy and the limit the plan runs
    /// under.
    fn assumptions(&self, bounds: &Bounds) -> Assumptions {
        let mut assumptions = self.read.borrow().clone();
        assumptions.gate_policy = self.source.gate_policy();
        assumptions.memory_limit = bounds.query_memory_pool_bytes;
        assumptions
    }

    fn index_statistics(&self) -> Vec<StatisticSource> {
        self.read
            .borrow()
            .datasets
            .iter()
            .map(|(key, pin)| StatisticSource {
                statistic: format!("index_facts({key})"),
                value: json!(self.source.index_facts(key)).to_string(),
                origin: match pin {
                    Some(pin) => format!("{} at version {}", pin.dataset_path, pin.version),
                    None => "table absent at the pinned snapshot".to_string(),
                },
            })
            .collect()
    }
}

impl PlanSource for Recorded<'_> {
    fn index_facts(&self, dataset_key: &str) -> Vec<IndexFact> {
        self.source.index_facts(dataset_key)
    }

    fn is_unique_property(&self, type_key: &str, property: &str) -> bool {
        self.source.is_unique_property(type_key, property)
    }

    fn distinct_count(&self, type_key: &str, property: &str) -> Option<u64> {
        self.source.distinct_count(type_key, property)
    }

    fn list_parameter_len(&self, name: &str) -> Option<usize> {
        self.read.borrow_mut().params.insert(name.to_string());
        self.source.list_parameter_len(name)
    }

    fn table_data_bytes(&self, type_key: &str) -> Option<u64> {
        self.source.table_data_bytes(type_key)
    }

    fn column_data_bytes(&self, type_key: &str, column: &str) -> Option<u64> {
        self.source.column_data_bytes(type_key, column)
    }

    fn query_memory_pool_bytes(&self) -> u64 {
        self.source.query_memory_pool_bytes()
    }

    fn schema(&self, side: SideId) -> Result<SchemaRef, PlanError> {
        self.source.schema(side)
    }

    fn fragments(&self, side: SideId) -> Vec<FragmentStat> {
        self.source.fragments(side)
    }

    fn adjacency_proof(&self) -> Option<&AdjacencyProof> {
        self.source.adjacency_proof()
    }

    fn node_type(&self, type_name: &str) -> Result<NodeTypeSpec, PlanError> {
        let spec = self.source.node_type(type_name)?;
        let mut read = self.read.borrow_mut();
        match &spec.table.source {
            TableSource::Dataset {
                dataset_path,
                native_branch,
            } => {
                read.datasets.insert(
                    spec.table.type_key.clone(),
                    spec.version.map(|version| DatasetPin {
                        dataset_path: dataset_path.clone(),
                        native_branch: native_branch.clone(),
                        version,
                    }),
                );
            }
            TableSource::Catalogue => {
                let fingerprint = self
                    .source
                    .catalogue_fingerprint(&spec.table.type_key)
                    .ok_or_else(|| PlanError::Unresolved {
                        detail: format!(
                            "catalogue table `{}` has no fingerprint at this source",
                            spec.table.type_key
                        ),
                    })?;
                read.catalogue
                    .insert(spec.table.type_key.clone(), fingerprint);
            }
        }
        Ok(spec)
    }

    fn catalogue_fingerprint(&self, type_key: &str) -> Option<String> {
        self.source.catalogue_fingerprint(type_key)
    }

    fn filter_pushable(&self, filter: &IRExpr) -> bool {
        let mut read = self.read.borrow_mut();
        params_of_expr(filter, &mut read.params);
        drop(read);
        self.source.filter_pushable(filter)
    }

    fn expand_statistics(&self, edge_type: &str, direction: Direction) -> Option<ExpandStatistics> {
        let statistics = self.source.expand_statistics(edge_type, direction)?;
        let mut read = self.read.borrow_mut();
        read.env.insert(
            EXPAND_INDEXED_MAX_FRONTIER_ENV.to_string(),
            statistics.max_frontier_cap.to_string(),
        );
        read.env.insert(
            EXPAND_INDEXED_MAX_HOPS_ENV.to_string(),
            statistics.max_hops_cap.to_string(),
        );
        Some(statistics)
    }

    fn edge_dataset(&self, edge_type: &str) -> Option<DatasetPin> {
        let pin = self.source.edge_dataset(edge_type);
        self.read
            .borrow_mut()
            .datasets
            .insert(format!("edge:{edge_type}"), pin.clone());
        pin
    }

    fn traversal(&self) -> Traversal {
        let traversal = self.source.traversal();
        self.read
            .borrow_mut()
            .settings
            .insert("traversal".to_string(), traversal.as_str().to_string());
        traversal
    }

    /// Recorded when the session pins this decision, so the plan lists every
    /// pin it took as `pin.<pass>.<bindings>`.
    fn pinned_choice(&self, pass: PassId, bindings: &[&str], choices: &[&str]) -> Option<usize> {
        let taken = self.source.pinned_choice(pass, bindings, choices)?;
        let choice = choices.get(taken)?;
        self.read.borrow_mut().settings.insert(
            DecisionPin::setting_key(pass.name(), bindings),
            choice.to_string(),
        );
        Some(taken)
    }

    fn traversal_work_limit(&self) -> Option<u64> {
        let limit = self.source.traversal_work_limit();
        self.read.borrow_mut().traversal_work_limit = limit;
        limit
    }

    /// Recorded as the setting spells it: `0` is no cap.
    fn ann_nprobes(&self) -> Option<usize> {
        let nprobes = self.source.ann_nprobes();
        self.read.borrow_mut().settings.insert(
            SettingId::AnnNprobes.name().to_string(),
            nprobes.unwrap_or_default().to_string(),
        );
        nprobes
    }

    fn gate_policy(&self) -> GatePolicy {
        self.source.gate_policy()
    }

    fn full_text_coverage(&self, type_key: &str, property: &str) -> FullTextCoverage {
        let coverage = self.source.full_text_coverage(type_key, property);
        self.read
            .borrow_mut()
            .full_text
            .insert(Assumptions::full_text_key(type_key, property), coverage);
        coverage
    }
}

/// Every parameter name `expr` names.
fn params_of_expr(expr: &IRExpr, out: &mut BTreeSet<String>) {
    match expr {
        IRExpr::Param(name, _) => {
            out.insert(name.clone());
        }
        IRExpr::Nearest { query, .. } => params_of_expr(query, out),
        IRExpr::Search { field, query, .. }
        | IRExpr::MatchText { field, query, .. }
        | IRExpr::Bm25 { field, query, .. } => {
            params_of_expr(field, out);
            params_of_expr(query, out);
        }
        IRExpr::Fuzzy {
            field,
            query,
            max_edits,
            ..
        } => {
            params_of_expr(field, out);
            params_of_expr(query, out);
            if let Some(max_edits) = max_edits {
                params_of_expr(max_edits, out);
            }
        }
        IRExpr::Rrf {
            primary,
            secondary,
            k,
            ..
        } => {
            params_of_expr(primary, out);
            params_of_expr(secondary, out);
            if let Some(k) = k {
                params_of_expr(k, out);
            }
        }
        IRExpr::Aggregate { arg, .. } => params_of_expr(arg, out),
        IRExpr::Binary { left, right, .. } => {
            params_of_expr(left, out);
            params_of_expr(right, out);
        }
        IRExpr::Not(inner, _)
        | IRExpr::IsNull { expr: inner, .. }
        | IRExpr::Cast { expr: inner, .. } => params_of_expr(inner, out),
        IRExpr::PropAccess { .. }
        | IRExpr::Variable(_, _)
        | IRExpr::Literal(_, _)
        | IRExpr::AliasRef(_, _) => {}
    }
}

/// Why the gate built no routed plan. A change-feed or merge operation then
/// runs on the executor; a read query has no executor behind it, so
/// [`plan_query`]'s caller returns the reason as a failed query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unrouted {
    /// The plan holds a node kind the coverage list refuses by name.
    UnregisteredNode { kind: String },
    /// Every kind is routable, the combination is not registered.
    NoMatchingEntry { census: Census },
    /// The matched entry routes to the executor, or sits behind the flag
    /// under the default override.
    RegistryRouteExecutor { entry: &'static str },
    /// The built plan declares more retained memory than its bound allows.
    DeclaredBytesOverBound { node: NodeId },
    /// The operator forced the executor.
    Override,
    /// Resolution or a pass failed: an unknown name in the plan source, or a
    /// planner defect. A read query fails with this message.
    PlannerError { message: String },
    /// A well-formed query shape the planner refuses by design
    /// (`PlanError::Unsupported`); the caller's error, not a planner defect,
    /// with the diagnostic the caller answers with.
    UnsupportedQuery {
        diagnostic: Box<omnigraph_compiler::QueryDiagnostic>,
    },
    /// Plan acceptance ran out of a configured validation limit before it
    /// finished: a resource outcome, not evidence the plan is invalid.
    ValidationExhausted { limit: &'static str, value: u64 },
    /// The plan source failed while answering a lookup
    /// (`PlanError::Source`); the engine returns the source's own error.
    SourceError { message: String },
    /// A load mode the executor's keyed adapters still own: the plan is
    /// built and explained, the executor runs the statement.
    ModeOnExecutor { mode: &'static str },
    /// A write the executor stages (a JSONL load, a mutation, a blob cell, a
    /// branch merge): the plan's `Validate` is built and decided here and run
    /// by the executor's judge; the write itself never enters a plan.
    WriteOnExecutor { kind: &'static str },
    /// A full-text call reads a declared index with no segment at the
    /// pinned snapshot (`PlanError::FullTextIndexRequired`): a conflict the
    /// engine returns with its typed detail.
    FullTextIndexRequired { index: String },
}

impl Unrouted {
    /// The route of a planning failure: an unsupported shape keeps its class,
    /// everything else is a planner error.
    fn of(error: PlanError) -> Self {
        match error {
            PlanError::Unsupported(diagnostic) => Self::UnsupportedQuery { diagnostic },
            PlanError::Source { detail } => Self::SourceError { message: detail },
            PlanError::FullTextIndexRequired { index } => Self::FullTextIndexRequired { index },
            other => Self::PlannerError {
                message: other.to_string(),
            },
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::UnregisteredNode { .. } => "unregistered_node",
            Self::NoMatchingEntry { .. } => "no_matching_entry",
            Self::RegistryRouteExecutor { .. } => "registry_route_executor",
            Self::DeclaredBytesOverBound { .. } => "declared_bytes_over_bound",
            Self::Override => "override",
            Self::PlannerError { .. } => "planner_error",
            Self::UnsupportedQuery { .. } => "unsupported_query",
            Self::ValidationExhausted { .. } => "validation_exhausted",
            Self::SourceError { .. } => "source_error",
            Self::ModeOnExecutor { .. } => "mode_on_executor",
            Self::WriteOnExecutor { .. } => "write_on_executor",
            Self::FullTextIndexRequired { .. } => "full_text_index_required",
        }
    }

    pub fn to_json(&self) -> Value {
        match self {
            Self::UnregisteredNode { kind } => json!({ "kind": self.kind(), "node": kind }),
            Self::NoMatchingEntry { census } => {
                json!({ "kind": self.kind(), "census": census.to_string() })
            }
            Self::RegistryRouteExecutor { entry } => json!({ "kind": self.kind(), "entry": entry }),
            Self::DeclaredBytesOverBound { node } => json!({ "kind": self.kind(), "node": node }),
            Self::Override => json!({ "kind": self.kind() }),
            Self::PlannerError { message } | Self::SourceError { message } => {
                json!({ "kind": self.kind(), "message": message })
            }
            Self::UnsupportedQuery { diagnostic } => json!({
                "kind": self.kind(),
                "code": diagnostic.code.as_str(),
                "message": diagnostic.message,
            }),
            Self::ValidationExhausted { limit, value } => {
                json!({ "kind": self.kind(), "limit": limit, "value": value })
            }
            Self::ModeOnExecutor { mode } => json!({ "kind": self.kind(), "mode": mode }),
            Self::WriteOnExecutor { kind } => json!({ "kind": self.kind(), "write": kind }),
            Self::FullTextIndexRequired { index } => {
                json!({ "kind": self.kind(), "index": index })
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum Decision {
    PendingQuery(Box<PreparedQuery>),
    /// A registered change-feed or merge shape: the engine's push operators
    /// (`engine/push/`) run `plan`.
    Routed {
        plan: PhysicalPlan,
        entry: &'static Entry,
        explain: Explain,
    },
    /// A GQ query or an overwrite load: the engine's `engine/lower.rs`
    /// executes `plan`, lowered one-to-one from `logical`. Never consults
    /// the registry.
    Engine {
        plan: PhysicalPlan,
        logical: LogicalPlan,
        explain: Explain,
    },
    Executor {
        reason: Unrouted,
        explain: Explain,
        /// The rewritten logical plan, when one was built before the miss;
        /// empty when the operation was refused before a plan existed.
        logical: LogicalPlan,
        /// The physical plan the executor runs by hand: a write's `Validate`
        /// node with its decided access, executed by the executor's judge
        /// while the keyed adapters write; `None` when none was built.
        physical: Option<PhysicalPlan>,
    },
}

impl Decision {
    pub fn explain(&self) -> Option<&Explain> {
        match self {
            Self::PendingQuery(_) => None,
            Self::Routed { explain, .. }
            | Self::Engine { explain, .. }
            | Self::Executor { explain, .. } => Some(explain),
        }
    }

    pub async fn finalize(self, source: &(dyn PlanSource + Sync)) -> Self {
        let Self::PendingQuery(query) = self else {
            return self;
        };
        let PreparedQuery {
            logical,
            mut optimized,
            operation,
            override_,
            initial,
        } = *query;
        let decision = match crate::scan_access::finalize_scan_access(&mut optimized, source).await
        {
            Err(error) => executor(
                Unrouted::of(error),
                Explain::without_plan(operation, override_),
                logical,
            ),
            Ok(_) => {
                let explain = LogicalView::of(&logical)
                    .explain(
                        operation,
                        override_,
                        None,
                        Some(&optimized),
                        &optimized.fired,
                        Some(&initial),
                    )
                    .engine();
                Self::Engine {
                    plan: optimized.physical,
                    logical,
                    explain,
                }
            }
        };
        if let Some(explain) = decision.explain() {
            dump_explain(source, explain);
        }
        decision
    }
}

#[derive(Debug, Clone)]
pub struct PreparedQuery {
    logical: LogicalPlan,
    optimized: Optimized,
    operation: OperationSummary,
    override_: RouteOverride,
    /// `logical`'s pre-rewrite JSON, for the explain the finalize renders.
    initial: Value,
}

/// Build an executable read plan without rendering explain diagnostics.
pub async fn plan_query(
    query: &QueryIR,
    source: &(dyn PlanSource + Sync),
    bounds: &Bounds,
) -> Result<PhysicalPlan, Unrouted> {
    let mut optimized = {
        let operation = Operation::Query(Box::new(query.clone()));
        let recorded = Recorded::new(source, query.has_wildcard_traversal());
        let mut logical = resolve(&operation, &recorded).map_err(Unrouted::of)?;
        let mut optimized =
            crate::optimizer::optimize(&mut logical, &recorded, bounds).map_err(Unrouted::of)?;
        optimized
            .physical
            .set_assumptions(recorded.assumptions(bounds));
        optimized
    };
    crate::scan_access::finalize_scan_access(&mut optimized, source)
        .await
        .map_err(Unrouted::of)?;
    Ok(optimized.physical)
}

/// Plan a read query and accept the plan: the one path from a query to an
/// executable plan, shared by ordinary execution and every explain.
pub async fn accept_query(
    input: &AcceptInput<'_>,
    source: &(dyn PlanSource + Sync),
    bounds: &Bounds,
) -> Result<AcceptedPlan, Unrouted> {
    plan_and_accept(input, source, bounds, false)
        .await
        .map(|(accepted, _)| accepted)
}

/// [`accept_query`] with the explain document of the accepted plan, rendered
/// from the same planning run.
pub async fn accept_query_explained(
    input: &AcceptInput<'_>,
    source: &(dyn PlanSource + Sync),
    bounds: &Bounds,
) -> Result<(AcceptedPlan, Explain), Unrouted> {
    let (accepted, explain) = plan_and_accept(input, source, bounds, true).await?;
    let explain = explain.ok_or_else(|| Unrouted::PlannerError {
        message: "an explained acceptance rendered no document".to_string(),
    })?;
    Ok((accepted, explain))
}

/// One traced planning run of a read query: the rewritten logical plan, the
/// optimized physical plan with its assumptions and the passes that fired,
/// and the derivation the optimizer recorded for an exact-fragment chain.
pub(crate) struct Traced {
    pub logical: LogicalPlan,
    pub optimized: Optimized,
    pub tracer: Tracer,
    /// `logical`'s pre-rewrite JSON, captured only when a render was asked.
    pub initial: Option<Value>,
}

impl Traced {
    /// The derivation recorded so far.
    #[cfg(test)]
    pub(crate) fn derivation(&self) -> Option<crate::validate::subset::Derivation> {
        self.tracer.derivation()
    }
}

pub(crate) fn plan_traced(
    query: &QueryIR,
    source: &dyn PlanSource,
    bounds: &Bounds,
    explain: bool,
) -> Result<Traced, Unrouted> {
    let operation = Operation::Query(Box::new(query.clone()));
    let recorded = Recorded::new(source, query.has_wildcard_traversal());
    let mut logical = resolve(&operation, &recorded).map_err(Unrouted::of)?;
    let initial = explain.then(|| logical.to_json());
    let mut tracer = Tracer::for_plan(&logical);
    let fired = rewrite_with(&mut logical, &recorded, &mut tracer).map_err(Unrouted::of)?;
    let mut optimized =
        physical_plan_with(&mut logical, &recorded, bounds, fired.clone(), &mut tracer)
            .map_err(Unrouted::of)?;
    optimized
        .physical
        .set_assumptions(recorded.assumptions(bounds));
    optimized.statistics.extend(recorded.index_statistics());
    Ok(Traced {
        logical,
        optimized,
        tracer,
        initial,
    })
}

async fn plan_and_accept(
    input: &AcceptInput<'_>,
    source: &(dyn PlanSource + Sync),
    bounds: &Bounds,
    explain: bool,
) -> Result<(AcceptedPlan, Option<Explain>), Unrouted> {
    let operation = Operation::Query(Box::new(input.ir.clone()));
    let Traced {
        logical,
        mut optimized,
        mut tracer,
        initial,
    } = plan_traced(input.ir, source, bounds, explain)?;
    // Scan access is part of the plan acceptance checks: a key narrowing it
    // adds is a recorded rule of an exact-fragment chain, and a predicate
    // the invariants re-derive.
    let narrowed = crate::scan_access::finalize_scan_access(&mut optimized, source)
        .await
        .map_err(Unrouted::of)?;
    if let [conjunct] = narrowed.as_slice() {
        tracer.record(
            &[Role::Scan],
            Rule::NarrowKey {
                conjunct: crate::mirror::ExprMirror::from(conjunct),
            },
            &[],
        );
    }
    let derivation = tracer.finish();
    let rendered = explain.then(|| {
        LogicalView::of(&logical)
            .explain(
                OperationSummary::of(&operation),
                RouteOverride::Registry,
                None,
                Some(&optimized),
                &optimized.fired,
                initial.as_ref(),
            )
            .engine()
    });
    let accepted = validate::accept(optimized.physical, input, derivation)
        .map_err(ValidationError::into_unrouted)?;
    let rendered = rendered.map(|mut explain| {
        explain.validation = Some(accepted.summary());
        explain
    });
    if let Some(explain) = &rendered {
        dump_explain(source, explain);
    }
    Ok((accepted, rendered))
}

/// Decide the route of one operation. The census is computed from the
/// operation and the plan source only; the override is applied after the
/// registry lookup. The logical plan is built for every operation and the
/// optimizer runs whenever the registry names the shape, whatever its route,
/// so explain shows the candidate plan even for an executor run.
pub fn route(
    op: &Operation,
    source: &dyn PlanSource,
    override_: RouteOverride,
    bounds: &Bounds,
) -> Decision {
    let decision = route_decision(op, source, override_, bounds);
    if let Some(explain) = decision.explain() {
        dump_explain(source, explain);
    }
    decision
}

fn route_decision(
    op: &Operation,
    source: &dyn PlanSource,
    override_: RouteOverride,
    bounds: &Bounds,
) -> Decision {
    let operation = OperationSummary::of(op);
    let wildcard = matches!(op, Operation::Query(query) if query.has_wildcard_traversal());
    let recorded = Recorded::new(source, wildcard);
    let source = &recorded;
    let mut plan = match resolve(op, source) {
        Ok(plan) => plan,
        Err(error) => {
            return executor(
                Unrouted::of(error),
                Explain::without_plan(operation, override_),
                LogicalPlan::new(),
            );
        }
    };
    let census = plan.census();
    let initial = plan.to_json();
    let fired = match rewrite(&mut plan, source) {
        Ok(fired) => fired,
        Err(error) => {
            let explain = LogicalView::of(&plan).explain(
                operation,
                override_,
                None,
                None,
                &[],
                Some(&initial),
            );
            return executor(Unrouted::of(error), explain, plan);
        }
    };
    if matches!(op, Operation::Query(_)) {
        let lowered = physical_plan(&mut plan, source, bounds, fired.clone());
        return match lowered {
            Ok(mut optimized) => {
                optimized
                    .physical
                    .set_assumptions(recorded.assumptions(bounds));
                optimized.statistics.extend(recorded.index_statistics());
                Decision::PendingQuery(Box::new(PreparedQuery {
                    logical: plan,
                    optimized,
                    operation,
                    override_,
                    initial,
                }))
            }
            Err(error) => executor(
                Unrouted::of(error),
                LogicalView::of(&plan).explain(
                    operation,
                    override_,
                    None,
                    None,
                    &fired,
                    Some(&initial),
                ),
                plan,
            ),
        };
    }
    if let Operation::Write { kind, .. } = op {
        let lowered = physical_plan(&mut plan, source, bounds, fired.clone());
        let logical = LogicalView::of(&plan);
        return match lowered {
            Ok(mut optimized) => {
                optimized
                    .physical
                    .set_assumptions(recorded.assumptions(bounds));
                let explain = logical.explain(
                    operation,
                    override_,
                    None,
                    Some(&optimized),
                    &fired,
                    Some(&initial),
                );
                executor_planned(
                    Unrouted::WriteOnExecutor {
                        kind: kind.as_str(),
                    },
                    explain,
                    plan,
                    optimized.physical,
                )
            }
            Err(error) => executor(
                Unrouted::of(error),
                logical.explain(operation, override_, None, None, &fired, Some(&initial)),
                plan,
            ),
        };
    }
    if let Operation::Load { ir, .. } = op {
        let lowered = physical_plan(&mut plan, source, bounds, fired.clone());
        let logical = LogicalView::of(&plan);
        return match lowered {
            Ok(mut optimized) => {
                optimized
                    .physical
                    .set_assumptions(recorded.assumptions(bounds));
                let explain = logical.explain(
                    operation,
                    override_,
                    None,
                    Some(&optimized),
                    &fired,
                    Some(&initial),
                );
                match ir.mode {
                    LoadStmtMode::Overwrite => Decision::Engine {
                        plan: optimized.physical,
                        logical: plan,
                        explain: explain.engine(),
                    },
                    LoadStmtMode::Append | LoadStmtMode::Replace | LoadStmtMode::Upsert => {
                        executor_planned(
                            Unrouted::ModeOnExecutor {
                                mode: ir.mode.as_str(),
                            },
                            explain,
                            plan,
                            optimized.physical,
                        )
                    }
                }
            }
            Err(error) => executor(
                Unrouted::of(error),
                logical.explain(operation, override_, None, None, &fired, Some(&initial)),
                plan,
            ),
        };
    }
    let refused = plan
        .live()
        .map(|(_, node)| node.kind())
        .find(|kind| coverage(*kind) == Coverage::RefusedByName);
    if let Some(kind) = refused {
        return executor(
            Unrouted::UnregisteredNode {
                kind: kind.name().to_string(),
            },
            LogicalView::of(&plan).explain(
                operation,
                override_,
                None,
                None,
                &fired,
                Some(&initial),
            ),
            plan,
        );
    }
    let Some(entry) = lookup(&census) else {
        return executor(
            Unrouted::NoMatchingEntry { census },
            LogicalView::of(&plan).explain(
                operation,
                override_,
                None,
                None,
                &fired,
                Some(&initial),
            ),
            plan,
        );
    };
    let lowered = physical_plan(&mut plan, source, bounds, fired.clone());
    let logical = LogicalView::of(&plan);
    let optimized = match lowered {
        Ok(optimized) => optimized,
        Err(error) => {
            return executor(
                Unrouted::of(error),
                logical.explain(
                    operation,
                    override_,
                    Some(entry),
                    None,
                    &fired,
                    Some(&initial),
                ),
                plan,
            );
        }
    };
    if let Some(node) = over_bound(&optimized.physical, bounds) {
        return executor(
            Unrouted::DeclaredBytesOverBound { node },
            logical.explain(
                operation,
                override_,
                Some(entry),
                Some(&optimized),
                &fired,
                Some(&initial),
            ),
            plan,
        );
    }
    let explain = logical.explain(
        operation,
        override_,
        Some(entry),
        Some(&optimized),
        &fired,
        Some(&initial),
    );
    match (entry.route, override_) {
        (Route::Executor, _) => executor(
            Unrouted::RegistryRouteExecutor { entry: entry.name },
            explain,
            plan,
        ),
        (Route::PlannerBehindFlag, RouteOverride::Registry) => executor(
            Unrouted::RegistryRouteExecutor { entry: entry.name },
            explain,
            plan,
        ),
        (Route::Planner | Route::PlannerBehindFlag, RouteOverride::ForceExecutor) => {
            executor(Unrouted::Override, explain, plan)
        }
        (Route::Planner, RouteOverride::Registry)
        | (Route::Planner | Route::PlannerBehindFlag, RouteOverride::ForcePlanner) => {
            Decision::Routed {
                plan: optimized.physical,
                entry,
                explain: explain.routed(),
            }
        }
    }
}

fn executor(reason: Unrouted, explain: Explain, logical: LogicalPlan) -> Decision {
    let explain = explain.with_reason(&reason);
    Decision::Executor {
        reason,
        explain,
        logical,
        physical: None,
    }
}

/// An executor decision that hands the executor the physical plan it runs by
/// hand: a write's decided `Validate` node.
fn executor_planned(
    reason: Unrouted,
    explain: Explain,
    logical: LogicalPlan,
    physical: PhysicalPlan,
) -> Decision {
    let explain = explain.with_reason(&reason);
    Decision::Executor {
        reason,
        explain,
        logical,
        physical: Some(physical),
    }
}

/// Write one finished explain document into the source's dump directory,
/// named `<operation>_<logical_hash>.explain.json`. The write is a
/// diagnostic: a failure is reported on stderr and never fails the operation.
fn dump_explain(source: &dyn PlanSource, explain: &Explain) {
    let Some(dir) = source.explain_dump_dir() else {
        return;
    };
    let hash = explain.logical_hash.as_deref().unwrap_or("none");
    let path = dir.join(format!("{}_{hash}.explain.json", explain.operation.kind));
    let document = serde_json::to_string_pretty(&explain.to_value()).expect("a JSON value prints");
    let written = (|| -> std::io::Result<()> {
        std::fs::create_dir_all(&dir)?;
        let mut file = tempfile::NamedTempFile::new_in(&dir)?;
        file.write_all(document.as_bytes())?;
        file.persist(&path).map_err(|error| error.error)?;
        Ok(())
    })();
    if let Err(error) = written {
        let _ = writeln!(
            std::io::stderr().lock(),
            "explain dump to {} failed: {error}",
            path.display()
        );
    }
}

/// The first node whose declared retained-memory limit exceeds the bound its
/// operator enforces: a build side wider than the executor's key cap (the
/// limit comes from manifest rows), or a hydration declared wider than its
/// chunk ceiling. A node kind with no operator bound is never compared.
pub fn over_bound(plan: &PhysicalPlan, bounds: &Bounds) -> Option<NodeId> {
    plan.live().map(|(id, _)| id).find(|id| {
        let bound = match plan.node(*id) {
            Some(PhysicalNode::SortMergeJoin { build: true, .. }) => bounds
                .key_width_bytes
                .saturating_mul(bounds.build_key_cap_rows),
            Some(PhysicalNode::HydrateByAddress { .. }) => bounds.hydration_chunk_hard_bytes,
            _ => return false,
        };
        plan.properties(*id)
            .and_then(|properties| properties.retained_limit)
            .is_some_and(|limit| limit > bound)
    })
}

struct LogicalView {
    json: Value,
    hash: u64,
}

impl LogicalView {
    fn of(plan: &LogicalPlan) -> Self {
        #[cfg(test)]
        EXPLAIN_RENDERS.with(|count| count.set(count.get() + 1));
        Self {
            json: plan.to_json(),
            hash: plan.structural_hash(),
        }
    }

    fn explain(
        &self,
        operation: OperationSummary,
        override_: RouteOverride,
        entry: Option<&'static Entry>,
        optimized: Option<&Optimized>,
        rewritten: &[&'static str],
        initial: Option<&Value>,
    ) -> Explain {
        Explain {
            route: "executor",
            override_,
            reason: None,
            entry: entry.map(EntrySummary::of),
            operation,
            logical_plan_initial: initial.cloned(),
            logical_plan: Some(self.json.clone()),
            logical_hash: Some(format!("{:016x}", self.hash)),
            physical_plan: optimized.map(|optimized| optimized.physical.to_json()),
            pipelines: optimized.map(|optimized| optimized.physical.pipelines_json()),
            statistics: optimized.map(|optimized| optimized.statistics.clone()),
            decisions: optimized
                .map(|optimized| optimized.decisions.clone())
                .unwrap_or_default(),
            passes: optimized
                .map(|optimized| optimized.fired.clone())
                .unwrap_or_else(|| rewritten.to_vec()),
            ..Explain::without_plan(OperationSummary::empty(), override_)
        }
    }
}

#[cfg(test)]
thread_local! {
    static EXPLAIN_RENDERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemorySource, NodeTypeSpec, TableRef};
    use arrow_schema::{DataType, Field, Schema};
    use omnigraph_compiler::SYSTEM_COLUMNS_V3;
    use omnigraph_compiler::ir::{IRExpr, IROp, IRProjection};
    use std::sync::Arc;

    use crate::fixture_bounds::BOUNDS;

    /// GQT can inspect explain output but cannot count diagnostic rendering.
    #[test]
    fn execution_planning_does_not_render_explain() {
        let dir = tempfile::tempdir().unwrap();
        let source = MemorySource::default().with_node_type(
            "Doc",
            NodeTypeSpec {
                table: TableRef::dataset("node:Doc", "node/Doc", None),
                version: Some(1),
                columns: SYSTEM_COLUMNS_V3,
                schema: Arc::new(Schema::new(vec![Field::new("__id", DataType::Utf8, false)])),
                key: vec![],
                object_columns: vec!["__id".into()],
                object_fields: vec![Field::new("@id", DataType::Utf8, false)].into(),
                row_count: None,
            },
        );
        let query = QueryIR {
            name: "documents".into(),
            params: vec![],
            pipeline: vec![IROp::NodeScan {
                variable: "d".into(),
                type_name: "Doc".into(),
                filters: vec![],
            }],
            return_exprs: vec![IRProjection {
                expr: IRExpr::Variable(
                    "d".into(),
                    omnigraph_compiler::ExprType::Node {
                        type_name: "Doc".into(),
                    },
                ),
                alias: None,
                column: "d".into(),
                ty: omnigraph_compiler::ExprType::Node {
                    type_name: "Doc".into(),
                },
            }],
            distinct: false,
            order_by: vec![],
            limit: None,
        };
        let source = source.with_explain_dump_dir(dir.path().to_path_buf());
        EXPLAIN_RENDERS.with(|count| count.set(0));
        let physical =
            futures::executor::block_on(plan_query(&query, &source, &BOUNDS)).expect("read plan");
        assert_eq!(
            EXPLAIN_RENDERS.with(|count| count.get()),
            0,
            "ordinary query planning rendered explain"
        );
        let decision = route(
            &Operation::Query(Box::new(query.clone())),
            &source,
            RouteOverride::Registry,
            &BOUNDS,
        );
        assert!(decision.explain().is_none());
        assert_eq!(EXPLAIN_RENDERS.with(|count| count.get()), 0);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        let decision = futures::executor::block_on(decision.finalize(&source));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        assert_eq!(
            EXPLAIN_RENDERS.with(|count| count.get()),
            1,
            "explicit explain must render diagnostics"
        );
        assert_eq!(
            decision.explain().unwrap().physical_plan.as_ref(),
            Some(&physical.to_json())
        );
        let missing = MemorySource::default();
        let expected = route(
            &Operation::Query(Box::new(query.clone())),
            &missing,
            RouteOverride::Registry,
            &BOUNDS,
        );
        let Decision::Executor { reason, .. } = expected else {
            panic!("missing type must fail planning")
        };
        assert_eq!(
            futures::executor::block_on(plan_query(&query, &missing, &BOUNDS)).unwrap_err(),
            reason
        );
    }
}

#[cfg(test)]
mod cast_parameter_tests {
    use super::*;
    use omnigraph_compiler::{ExprType, PropType, ScalarType};

    #[test]
    fn a_cast_keeps_its_parameter_dependency() {
        let expr = IRExpr::Cast {
            expr: Box::new(IRExpr::Param(
                "age".into(),
                ExprType::from_prop(&PropType::scalar(ScalarType::I64, true)),
            )),
            ty: ExprType::from_prop(&PropType::scalar(ScalarType::F64, true)),
        };
        let mut names = BTreeSet::new();
        params_of_expr(&expr, &mut names);
        assert_eq!(names, BTreeSet::from(["age".to_string()]));
    }
}

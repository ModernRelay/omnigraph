//! The explain document: what the gate decided and why, with the plans it
//! built. A request mode on the engine surfaces, a plain value here.

use serde::Serialize;
use serde_json::Value;

use crate::decision::CostDecision;
use crate::gate::Unrouted;
use crate::operation::{Operation, PageBudgetSpec, ScopeSpec};
use crate::physical::StatisticSource;
use crate::registry::{Entry, Route};
use crate::route::RouteOverride;
use crate::validate::ValidationSummary;

/// Incremented when a field's meaning changes, or when a node kind is added
/// or removed; additive keys do not bump it. Version 2: the logical `Filter`
/// node's `predicate` key became `conjuncts`, one entry per conjunct. Version
/// 3: the physical `ContainsJoin` node kind was added, and a physical
/// `CrossJoin` may carry `filters`, the conjuncts it tests on its pairs.
/// Version 4: `Expand` carries typed `edges`, `src_type` and per-member
/// `versions` instead of one `edge_type`, `direction` and `version`; `Sort`
/// declares exact metadata tie-break keys, including edge type.
/// Version 5: `pipelines` entries carry identity, pipeline `id` and
/// `depends_on`, with `source`, `operators` and `sink` as objects whose `id`
/// joins the `physical_plan` nodes; the additive `logical_plan_initial`
/// arrived with the same bump.
/// Version 6: the load node kinds `CsvSource`, `Validate` and
/// `FragmentWrite` were added, and `operation` carries `mode` for a load.
/// Version 7: `pipelines` is present on every planned document and is cut at
/// every node whose operator holds its whole input, not only at a join's
/// build side; a pipeline's `sink` may name such a breaker node.
/// Version 8: the write node kind `DeltaSource` was added (a write's staged
/// delta of one table, the leaf under its `Validate`), and `operation`
/// carries `write` and `committed` for a write.
/// Version 9: in the `inputs` of an `Expand`'s `fanout` estimate, `fanout` on
/// an undirected hop counts every edge at both of its ends, where it counted
/// each once, and `ceiling` counts them the same way and multiplies them by
/// the input's rows per source.
/// Version 10 (Omnigraph 0.19.0): the node kind `RankFuse` was removed and `Fuse` added,
/// a fusion of 2 to 16 arm subtrees, each naming how it ranks its targets,
/// and the node kinds `TargetCut`, `Score`, `Let`, `Union`, `OptionalJoin`
/// and `Correlate` were added, and `TextSearch` was removed.
pub const EXPLAIN_VERSION: u32 = 10;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EntrySummary {
    pub name: &'static str,
    pub shape: String,
    pub route: Route,
    pub since: &'static str,
}

impl EntrySummary {
    pub fn of(entry: &'static Entry) -> Self {
        Self {
            name: entry.name,
            shape: entry.shape.census().to_string(),
            route: entry.route,
            since: entry.since,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableSummary {
    pub type_key: String,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OperationSummary {
    pub kind: &'static str,
    pub tables: Vec<TableSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<ScopeSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget: Option<PageBudgetSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<String>,
    /// A load's `mode`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<&'static str>,
    /// A write's statement kind (`load`, `mutation`, `blob_cell`,
    /// `branch_merge`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write: Option<&'static str>,
    /// The committed image a write's lookups read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committed: Option<&'static str>,
}

impl OperationSummary {
    pub fn of(op: &Operation) -> Self {
        let tables = op
            .sides()
            .into_iter()
            .map(|side| TableSummary {
                type_key: side.table.type_key.clone(),
                version: side.version,
            })
            .collect();
        let (scope, budget, resume) = match op {
            Operation::CommitDiff {
                scope,
                budget,
                resume,
                ..
            } => (Some(*scope), Some(*budget), resume.clone()),
            _ => (None, None, None),
        };
        let mode = match op {
            Operation::Load { ir, .. } => Some(ir.mode.as_str()),
            _ => None,
        };
        let (write, committed) = match op {
            Operation::Write {
                kind, committed, ..
            } => (Some(kind.as_str()), Some(committed.as_str())),
            _ => (None, None),
        };
        Self {
            kind: op.kind(),
            tables,
            scope,
            budget,
            resume,
            mode,
            write,
            committed,
        }
    }

    pub(crate) fn empty() -> Self {
        Self {
            kind: "",
            tables: Vec::new(),
            scope: None,
            budget: None,
            resume: None,
            mode: None,
            write: None,
            committed: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Explain {
    pub explain_version: u32,
    pub route: &'static str,
    #[serde(rename = "override")]
    pub override_: RouteOverride,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entry: Option<EntrySummary>,
    pub operation: OperationSummary,
    /// The logical plan as resolved, before rewrite passes ran;
    /// `logical_plan` is the rewritten one the physical plan lowers from.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logical_plan_initial: Option<Value>,
    pub logical_plan: Option<Value>,
    pub logical_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub physical_plan: Option<Value>,
    /// The physical plan cut into pipelines at every node that holds its whole
    /// input (`PhysicalPlan::pipelines`): per pipeline its source, its
    /// operators and its sink, in run order, on every planned route. Absent
    /// only when no physical plan was built.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipelines: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub statistics: Option<Vec<StatisticSource>>,
    /// One record per decision a cost rule made for the physical plan, with
    /// the inputs it read and the plan node whose rows its row estimate
    /// stands for.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<CostDecision>,
    pub passes: Vec<&'static str>,
    /// What acceptance checked, on a read query's accepted plan.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub validation: Option<ValidationSummary>,
}

impl Explain {
    pub fn without_plan(operation: OperationSummary, override_: RouteOverride) -> Self {
        Self {
            explain_version: EXPLAIN_VERSION,
            route: "executor",
            override_,
            reason: None,
            entry: None,
            operation,
            logical_plan_initial: None,
            logical_plan: None,
            logical_hash: None,
            physical_plan: None,
            pipelines: None,
            statistics: None,
            decisions: Vec::new(),
            passes: Vec::new(),
            validation: None,
        }
    }

    pub(crate) fn with_reason(mut self, reason: &Unrouted) -> Self {
        self.route = "executor";
        self.reason = Some(reason.to_json());
        self
    }

    pub(crate) fn routed(mut self) -> Self {
        self.route = "planner";
        self.reason = None;
        self
    }

    /// The engine's runner executes the physical plan (a GQ query).
    pub(crate) fn engine(mut self) -> Self {
        self.route = "engine";
        self.reason = None;
        self
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("explain serializes")
    }
}

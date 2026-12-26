use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use arrow_schema::SchemaRef;
use omnigraph_compiler::ir::core::ScoreKind;
use omnigraph_compiler::ir::{IRExpr, IROrdering, IRProjection, SubqueryPredicate};
use omnigraph_compiler::query::value::{BinaryOp, CompOp};
use omnigraph_compiler::traversal::EdgeSelection;
use omnigraph_compiler::types::Direction;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::aggregate::AggregateSpec;
use crate::cost::{
    AccessPath, AntiJoinStrategy, EstimateRecord, ExpandMode, ExpandPolicy, ValidateRemoval,
};
use crate::error::{PlanError, SET_TRAVERSAL_WORK_LIMIT};
use crate::logical::{
    ColumnRef, CsvSourceSpec, DeltaSourceSpec, FragmentWriteSpec, KeyJoinKind, LOGICAL_ID,
    Predicate, ScanSpec, ValidateSpec, csv_source_json, delta_source_json, filters_json,
    fragment_write_json, metadata_count_json, ordering_text, scan_json, tiebreak_text,
    validate_json,
};
use crate::mirror::EdgeSelectionMirror;
use crate::operation::TableRef;
use crate::source::SideId;
use omnigraph_compiler::query::codes::{P002, P003};

/// The index of a node in a [`PhysicalPlan`].
pub type NodeId = usize;

/// The name an exact `Score`'s kind takes in explain and in a saved plan.
pub fn score_kind_name(kind: ScoreKind) -> &'static str {
    match kind {
        ScoreKind::Distance => "distance",
        ScoreKind::Bm25 => "bm25",
    }
}

/// The column an exact `Score` of `kind` appends under its binding, and its
/// type: `distance`'s `_distance` (`F32`), `bm25_v1`'s `_score` (`F64`).
pub fn score_column(kind: ScoreKind) -> (&'static str, arrow_schema::DataType) {
    match kind {
        ScoreKind::Distance => (
            omnigraph_compiler::query::value::DISTANCE_COLUMN,
            arrow_schema::DataType::Float32,
        ),
        ScoreKind::Bm25 => (
            omnigraph_compiler::query::value::SCORE_COLUMN,
            arrow_schema::DataType::Float64,
        ),
    }
}

/// Where a ranked scan's rows go: the query's `order`, or a window drawn
/// as a pattern step (a `nearest` standing alone or a fusion arm).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RankScope {
    Order,
    /// A ranking drawn as a pattern step: the scan's candidates feed a
    /// `TargetCut` of the window `k` (its `fetch`), whose selected targets
    /// the overfetch ladder fills, not the read's `limit`.
    Window,
}

/// How the prefilter gates decide, as the session and the environment set it
/// when the plan was built: the `rrf_plan` setting and the admission
/// thresholds `OMNIGRAPH_RRF_GATE_RATIO` / `OMNIGRAPH_RRF_GATE_MAX_IDS`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct GatePolicy {
    pub mode: PrefilterMode,
    /// The prefilter plan runs when |eligible| / corpus is at or below this.
    pub ratio: f64,
    /// The prefilter plan runs when |eligible| is at or below this.
    pub max_ids: u64,
}

/// Prefilter admission ratio: the gate's selective plan runs when
/// |eligible| / corpus is at or below this. It is the conservative crossover
/// of the historical `rrf-gate` corpora retained under `benchmarks/deferred/`.
pub const DEFAULT_GATE_RATIO: f64 = 0.10;

/// Absolute ceiling on the eligible-id in-list: the in-list probe cost
/// ceiling that the ratio cannot see.
pub const DEFAULT_GATE_MAX_IDS: u64 = 100_000;

impl Default for GatePolicy {
    fn default() -> Self {
        Self {
            mode: PrefilterMode::Auto,
            ratio: DEFAULT_GATE_RATIO,
            max_ids: DEFAULT_GATE_MAX_IDS,
        }
    }
}

/// The `rrf_plan` session setting as the gates read it: decide by size, or
/// force one plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrefilterMode {
    Auto,
    ForcePrefilter,
    ForcePostfilter,
}

/// The identity of one dataset the planner read: its path, the Lance branch
/// it lives on, and its staged manifest version when present, otherwise its
/// published version. A replay is refused unless the snapshot holds this.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetPin {
    pub dataset_path: String,
    pub native_branch: Option<String>,
    pub version: u64,
}

/// What the planner read while it built the plan: the parameter names it
/// read through `filter_pushable`, every setting it read by name and
/// spelling, every environment variable it read by name and resolved value,
/// every dataset it read by table key (`None` for a table the snapshot did
/// not hold), the gate policy, and the memory limit the run's pool takes.
/// `bind` refuses a binding that lacks one of the names.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Assumptions {
    pub params: BTreeSet<String>,
    pub settings: BTreeMap<String, String>,
    pub env: BTreeMap<String, String>,
    pub datasets: BTreeMap<String, Option<DatasetPin>>,
    pub gate_policy: GatePolicy,
    pub memory_limit: u64,
    /// One shared traversal-work allowance, present for statements using edge selections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traversal_work_limit: Option<u64>,
    /// The rows the read's expansions may produce, every hop together,
    /// captured from the session for every read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_work_limit: Option<u64>,
    /// Retained even when rewrites remove an expansion, for historical replay admission.
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_wildcard_traversal: bool,
    /// The read's plan budget and the work typing, shaping and planning
    /// charged to it ([`omnigraph_compiler::budget`]): a function of the read
    /// and the schema, which a replay's compile must charge again exactly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_work: Option<omnigraph_compiler::budget::WorkRecord>,
    /// The fingerprint of every catalogue table the plan read, keyed by
    /// table key: the binary's rows and schema for that type. A replay is
    /// refused by a binary whose catalogue fingerprints differ.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub catalogue: BTreeMap<String, String>,
}

impl Assumptions {
    /// Validate the single captured traversal allowance before execution.
    /// Wildcard provenance survives rewrites, including an eliminated Expand.
    ///
    /// # Errors
    /// Returns an error for a duplicate settings entry, a limit outside
    /// `1..=i64::MAX`, or wildcard provenance without a captured limit.
    pub fn validated_traversal_work_limit(&self) -> Result<Option<NonZeroU64>, PlanError> {
        if self.settings.contains_key("traversal_work_limit") {
            return Err(PlanError::refused(
                P003,
                "traversal_work_limit must use the captured typed allowance, not a duplicate settings entry",
                None,
            ));
        }
        match self.traversal_work_limit {
            Some(limit) if limit == 0 || limit > i64::MAX as u64 => Err(PlanError::refused(
                P003,
                "traversal_work_limit must be in 1..=i64::MAX",
                Some("set `traversal_work_limit` to a value in 1..=9223372036854775807"),
            )),
            Some(limit) => Ok(NonZeroU64::new(limit)),
            None if self.has_wildcard_traversal => Err(PlanError::refused(
                P002,
                "wildcard traversal requires a finite traversal_work_limit",
                Some(SET_TRAVERSAL_WORK_LIMIT),
            )),
            None => Ok(None),
        }
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// One required first hop from a ranked binding: an `Expand` that leaves it
/// with `min_hops > 0`, reached from the ranked scan's scope through
/// [`PhysicalNode::required_inputs`] alone, so every row of that scope
/// traversed it. `far`,
/// declared on an exact single hop only, is the filtered `Scan` a required
/// `HashJoin` builds the hop's destination from: the pre-pass then admits
/// only the ranked rows with a neighbor that scan keeps, instead of any row
/// with a neighbor at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hop {
    pub edge_type: String,
    pub direction: Direction,
    pub far: Option<NodeId>,
}

/// A pre-pass the plan declares: before the tree runs, the run computes the
/// ids of `ranked_type` that have every hop in `hops` and ANDs them into the
/// scans `feeds` names as `id IN (...)`, when the gate policy admits the set.
/// Empty `hops` admits nothing: the run records the shape fallback and the
/// scans run as planned. Every hop is a required first hop of the ranked
/// rows' scope, so the eligible set holds every row that can survive it; a
/// hop only an `optional`, a negated block, a block read as a value, a
/// correlated read or one arm of a `union` writes is not one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prefilter {
    pub ranked_type: String,
    pub hops: Vec<Hop>,
    pub feeds: Vec<NodeId>,
}

/// The adaptive policy of a `nearest` scan, declared before it runs: what
/// the scan may do after an attempt leaves it short of `fetch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NearestPolicy {
    /// A short scan under a probe cap rescans under the cap times this,
    /// and uncapped once that reaches the ranked partitions.
    pub probe_factor: usize,
    /// Rows the prefilter admitted at `_distance = +inf` (the partition
    /// search did not reach them) are rescanned flat and exact.
    pub flat_rescan_on_unreached: bool,
    /// A short capped scan without Lance's partition counters rescans
    /// uncapped (fail closed).
    pub uncapped_on_missing_counters: bool,
    /// A scan whose eligible set is no larger than `fetch` scores flat from
    /// its first attempt.
    pub flat_when_eligible_within_fetch: bool,
}

impl NearestPolicy {
    /// The policy the planner declares: probe caps grow fourfold (20 → 80 →
    /// 320 → none), and every fallback is on.
    pub const DEFAULT: Self = Self {
        probe_factor: 4,
        flat_rescan_on_unreached: true,
        uncapped_on_missing_counters: true,
        flat_when_eligible_within_fetch: true,
    };
}

impl Prefilter {
    /// Whether the plan's shape admits an eligible set at all.
    pub fn admits(&self) -> bool {
        !self.hops.is_empty() && !self.feeds.is_empty()
    }
}

/// One rerun of a `nearest` scan's overfetch ladder, taken in order after a
/// full scan left the answer short of the limit. Report rung `r >= 1` names
/// `overfetch[r - 1]`; rung 0 is the scan as planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum OverfetchRung {
    /// Ask the index for `k` = `factor` times the planned fetch.
    Wider { factor: usize, k: usize },
    /// Every live row of the type, scored flat, no probe cap.
    Exact,
}

/// Per-rung multiplier and ceiling of the overfetch ladder (`k`, `4k`,
/// `16k`, then exact).
pub const OVERFETCH_STEP: usize = 4;
pub const OVERFETCH_MAX_FACTOR: usize = 16;

impl OverfetchRung {
    /// The ladder above a planned `fetch`: wider by `OVERFETCH_STEP` up to
    /// `OVERFETCH_MAX_FACTOR`, then the exact pass.
    pub fn ladder(fetch: usize) -> Vec<Self> {
        let mut ladder = Vec::new();
        let mut factor = OVERFETCH_STEP;
        while factor <= OVERFETCH_MAX_FACTOR {
            ladder.push(Self::Wider {
                factor,
                k: fetch.saturating_mul(factor),
            });
            factor = factor.saturating_mul(OVERFETCH_STEP);
        }
        ladder.push(Self::Exact);
        ladder
    }
}

/// The `nearest` ranking a Lance vector index computes while a scan runs:
/// the access path of the ranked binding's scan, not an operator over its
/// rows. The index appends the distance column
/// ([`DISTANCE_COLUMN`](omnigraph_compiler::query::value::DISTANCE_COLUMN)),
/// which the query sorts ascending. The query argument is carried as the
/// query wrote it; its value is in the bound plan's value table.
#[derive(Debug, Clone)]
pub struct RankedAccess {
    pub property: String,
    pub query: IRExpr,
    pub score: IRExpr,
    /// Candidates the scan asks the index for; `None` is every match.
    pub fetch: Option<usize>,
    /// The IVF partitions a `nearest` scan may probe per index delta, the
    /// `ann_nprobes` setting when the plan was built; `None` is no cap.
    pub nprobes: Option<usize>,
    pub scope: RankScope,
    /// The reruns the run may take above `fetch`; empty on a scan with no
    /// `fetch`.
    pub overfetch: Vec<OverfetchRung>,
    /// The pre-pass that feeds this scan; `None` when no traversal leaves
    /// the ranked binding.
    pub prefilter: Option<Prefilter>,
    /// The adaptive policy of the `nearest` scan, which acceptance requires.
    pub policy: Option<NearestPolicy>,
}

impl RankedAccess {
    /// The score ordering this ranking imposes on `binding`'s rows: the
    /// distance, nearest first.
    pub fn ordering(&self, _binding: &str) -> IROrdering {
        IROrdering::new(self.score.clone(), false)
    }

    /// The explain object; `kind` stays `nearest`, the documented name of
    /// the one ranking a scan computes.
    fn to_json(&self) -> Value {
        json!({
            "kind": "nearest",
            "property": self.property,
            "query": self.query.to_string(),
            "typed_query": crate::typed::expr(&self.query),
            "typed_score": crate::typed::expr(&self.score),
            "fetch": self.fetch,
            "scope": self.scope,
            "nprobes": self.nprobes,
            "policy": self.policy,
        })
    }
}

/// One arm of a [`PhysicalNode::Fuse`]: the subtree whose rows the arm
/// ranks, which arrive in the order `rank` states (`ArmRank`), and how it
/// ranks them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FuseArm {
    pub input: NodeId,
    pub rank: crate::read_shape::ArmRank,
}

/// A table scan, or the per-slice id lookup of a traversal's destination:
/// one Lance read per slice of the input's rows, `id IN (slice ids)`. The
/// other way to reach a destination is a [`PhysicalNode::HashJoin`] over a
/// table scan of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanInput {
    Table,
    Dependent { input: NodeId },
}

impl AccessPath {
    /// The path a run may take instead of `self`: `id_lookup` under a
    /// `hash_join`, nothing under an `id_lookup`.
    pub fn declared_fallback(self) -> Option<Self> {
        match self {
            Self::HashJoin => Some(Self::IdLookup),
            Self::IdLookup => None,
        }
    }
}

/// The `ScanSpec` of `input` when it is the unranked table scan of
/// `outer_var` under no runtime filter: the outer side an `exists` block under
/// `KeySet` may declare the `id_lookup` fallback over. Such a scan keeps
/// exactly the rows of the table its pushed filters admit, and every key the
/// block's inner tree yields names one of them, so the kept rows are the rows
/// of the tree's distinct keys: when they are few against the table, the run
/// fetches them by id through the scan's filters and projection and never
/// reads the table; otherwise it reads the scan and keeps its rows by the key
/// set. A `not` block keeps the complement and a count or aggregate block
/// whose comparison is not an existence test (`count {…} > 0`, `>= 1` and
/// `!= 0` are `exists` blocks) needs every match, so neither declares the
/// fallback. A scan whose filter holds a lexical conjunct (`match_terms`),
/// which the scan answers by its exact lexical evaluation over the rows it
/// reads, is not this scan either: the fallback reads no such evaluation.
pub fn outer_scan_of<'p>(
    plan: &'p PhysicalPlan,
    input: NodeId,
    outer_var: &str,
) -> Option<&'p ScanSpec> {
    let Some(PhysicalNode::Scan {
        source: ScanInput::Table,
        spec,
        ordered: false,
        keys_only: false,
        ranked: None,
    }) = plan.node(input)
    else {
        return None;
    };
    let bound_to_outer = spec.binding.as_deref() == Some(outer_var);
    let reads_text = spec.filter.as_ref().is_some_and(|predicate| {
        predicate.gq_filters().iter().any(|filter| {
            filter.lexical_predicate_field().is_some()
                || filter
                    .comparison_parts()
                    .is_some_and(|(left, _, _)| left.lexical_predicate_field().is_some())
        })
    });
    (bound_to_outer && spec.runtime_filter.is_none() && !spec.table.is_catalogue() && !reads_text)
        .then_some(spec.as_ref())
}

impl ScanInput {
    fn input(&self) -> Option<&NodeId> {
        match self {
            Self::Table => None,
            Self::Dependent { input, .. } => Some(input),
        }
    }

    fn input_mut(&mut self) -> Option<&mut NodeId> {
        match self {
            Self::Table => None,
            Self::Dependent { input, .. } => Some(input),
        }
    }
}

/// A row or byte estimate. An estimate is a plan property and by itself a
/// bound on nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Estimate {
    Known(u64),
    Unknown,
}

impl Estimate {
    /// The estimate capped at `cap`; an unknown estimate stays unknown.
    pub(crate) fn capped(self, cap: u64) -> Self {
        match self {
            Estimate::Known(rows) => Estimate::Known(rows.min(cap)),
            Estimate::Unknown => Estimate::Unknown,
        }
    }
}

/// One statistic a pass read, with where it came from; explain prints every
/// one so a reader can check the optimizer opened no data file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StatisticSource {
    pub statistic: String,
    pub value: String,
    pub origin: String,
}

/// One key of the order a node's output leaves in, typed: the comparator a
/// sort establishes, the score order a ranking scan produces, or the logical
/// id order of a diff or merge plan.
#[derive(Debug, Clone, PartialEq)]
pub enum OrderKey {
    /// A diff or merge plan's logical column, ascending.
    Column(String),
    /// An expression with its direction and null placement.
    Expr {
        expr: IRExpr,
        descending: bool,
        nulls_first: bool,
    },
    /// A binding's identity metadata key (`@id`, or `@type` of a selected
    /// edge): ascending, in the fixed value order, so a null reference (an
    /// `optional` that matched nothing) sorts last.
    Identity(ColumnRef),
}

impl OrderKey {
    /// A written or score sort key: its written null placement, else the
    /// fixed value order's ([`IROrdering::fixed_nulls_first`]).
    pub fn of(ordering: &IROrdering) -> Self {
        Self::Expr {
            expr: ordering.expr.clone(),
            descending: ordering.descending,
            nulls_first: ordering.places_nulls_first(),
        }
    }
}

impl std::fmt::Display for OrderKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Column(column) => f.write_str(column),
            Self::Expr {
                expr,
                descending,
                nulls_first,
            } => {
                write!(f, "{expr} {}", if *descending { "desc" } else { "asc" })?;
                // The placement is printed where it is not the fixed order's.
                if *nulls_first == IROrdering::fixed_nulls_first(*descending) {
                    Ok(())
                } else if *nulls_first {
                    f.write_str(" nulls first")
                } else {
                    f.write_str(" nulls last")
                }
            }
            Self::Identity(column) => write!(f, "${column} asc"),
        }
    }
}

/// The properties a physical node declares: derived after selection,
/// recomputed when a later pass changes the node, never recomputed by an
/// executor. Each is a bound the executor adapts within, never above.
/// `estimate` is the planner's row estimate of the logical node this one was
/// lowered from, with the rule that made it (a hash join's build scan carries
/// its own table read's, a column hydration its input's kept); `rows` is that number
/// where the record exists.
#[derive(Debug, Clone)]
pub struct Properties {
    pub schema: SchemaRef,
    pub ordering: Option<Vec<OrderKey>>,
    pub rows: Estimate,
    pub work_bytes: Estimate,
    pub retained_limit: Option<u64>,
    pub sources: Vec<StatisticSource>,
    pub estimate: Option<EstimateRecord>,
}

impl Properties {
    /// Result nodes declare their typed columns separately. Pipeline schemas
    /// remain conservative input schemas and are omitted for query plans.
    fn to_json(&self, query: bool) -> Value {
        let ordering: Option<Vec<String>> = self
            .ordering
            .as_ref()
            .map(|keys| keys.iter().map(ToString::to_string).collect());
        let mut value = json!({
            "ordering": ordering,
            "rows": self.rows,
            "work_bytes": self.work_bytes,
            "retained_limit": self.retained_limit,
            "sources": self.sources,
            "estimate": self.estimate,
        });
        if !query {
            let fields: Vec<&str> = self
                .schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect();
            value["schema"] = json!(fields);
        }
        value
    }
}

/// The prefix of the column a query's return projection carries for a
/// `HydrateColumns` above it: `^n` holds binding `n`'s row address. No GQ
/// alias or `binding.property` name starts with it.
pub const ROW_ADDRESS_PREFIX: &str = "^";

/// One binding whose return columns a `HydrateColumns` fetches: its pinned
/// table and the columns, each with the return position it fills.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HydratedBinding {
    pub binding: String,
    pub table: TableRef,
    pub columns: Vec<HydratedColumn>,
}

/// One deferred return item: `binding.property` under `output`, the return
/// column at `position`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HydratedColumn {
    pub position: usize,
    pub output: String,
    pub property: String,
}

/// A field of a [`PhysicalNode`] that holds the node's children: the ids it
/// holds now, and every count it can hold, which `@Operator.inputs` reads.
pub trait ChildSlots {
    const COUNTS: &'static [usize];
    fn ids(&self) -> Vec<NodeId>;
    fn ids_mut(&mut self) -> Vec<&mut NodeId>;
}

impl ChildSlots for NodeId {
    const COUNTS: &'static [usize] = &[1];

    fn ids(&self) -> Vec<NodeId> {
        vec![*self]
    }

    fn ids_mut(&mut self) -> Vec<&mut NodeId> {
        vec![self]
    }
}

impl ChildSlots for ScanInput {
    const COUNTS: &'static [usize] = &[0, 1];

    fn ids(&self) -> Vec<NodeId> {
        self.input().copied().into_iter().collect()
    }

    fn ids_mut(&mut self) -> Vec<&mut NodeId> {
        self.input_mut().into_iter().collect()
    }
}

impl ChildSlots for Option<NodeId> {
    const COUNTS: &'static [usize] = &[0, 1];

    fn ids(&self) -> Vec<NodeId> {
        self.iter().copied().collect()
    }

    fn ids_mut(&mut self) -> Vec<&mut NodeId> {
        self.iter_mut().collect()
    }
}

impl ChildSlots for Vec<FuseArm> {
    const COUNTS: &'static [usize] = &[2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];

    fn ids(&self) -> Vec<NodeId> {
        self.iter().map(|arm| arm.input).collect()
    }

    fn ids_mut(&mut self) -> Vec<&mut NodeId> {
        self.iter_mut().map(|arm| &mut arm.input).collect()
    }
}

/// Every sum of one count from `left` and one from `right`, sorted and
/// distinct: the input counts of a node with both child fields.
fn sum_counts(left: &[usize], right: &[usize]) -> Vec<usize> {
    let mut sums: Vec<usize> = left
        .iter()
        .flat_map(|a| right.iter().map(move |b| a + b))
        .collect();
    sums.sort_unstable();
    sums.dedup();
    sums
}

/// Declares the operator catalog once: the payload-bearing [`PhysicalNode`],
/// its fieldless [`PhysicalNodeKind`] with `ALL`, each kind's explain name,
/// and the child visitation and admitted child counts, all from one declaration.
macro_rules! physical_nodes {
    (
        $order_of:ident ;
        $(
            $(#[$meta:meta])*
            $variant:ident {
                $( $(#[$fmeta:meta])* $field:ident : $ty:ty ),* $(,)?
            } => $name:literal [ $( $child:ident : $cty:ty ),* ]
                shape: $shape:expr, sides: $sides:expr, required: $required:expr, cut: $cut:expr, order: $order:expr ;
        )*
    ) => {
        /// The operator catalog. The change-feed and merge nodes (`Scan`,
        /// `SortMergeJoin`, `HydrateByAddress`, `RowCompare`, `ClassifyThreeWay`,
        /// `Page`) each have one push operator in the engine's `engine/push/`; the
        /// read nodes (`CrossJoin` and `ContainsJoin` among them) each have one arm
        /// in the engine's lowering
        /// (`crates/omnigraph/src/engine/lower.rs`), whose exhaustive match is the
        /// proof. A read node carries the IR pieces its arm takes, so the lowering
        /// never re-derives from `ReadShape`.
        #[derive(Debug, Clone)]
        pub enum PhysicalNode {
            $(
                $(#[$meta])*
                $variant { $( $(#[$fmeta])* $field : $ty ),* },
            )*
        }

        /// One fieldless kind per [`PhysicalNode`] variant, generated from the
        /// same declaration, so no variant is enumerated twice or not at all.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum PhysicalNodeKind {
            $( $variant, )*
        }

        impl PhysicalNodeKind {
            /// Every kind, in declaration order.
            pub const ALL: &'static [PhysicalNodeKind] = &[ $( PhysicalNodeKind::$variant, )* ];

            /// The name explain and the execution report print for the kind.
            pub fn explain_name(self) -> &'static str {
                match self { $( Self::$variant => $name, )* }
            }

            /// Every number of children a node of this kind can have, sorted:
            /// the sum over its child fields of the counts each admits.
            pub fn input_counts(self) -> Vec<usize> {
                match self {
                    $(
                        Self::$variant => {
                            #[allow(unused_mut)]
                            let mut counts: Vec<usize> = vec![0];
                            $( counts = sum_counts(&counts, <$cty as ChildSlots>::COUNTS); )*
                            counts
                        }
                    )*
                }
            }
        }

        impl PhysicalNode {
            pub fn kind(&self) -> PhysicalNodeKind {
                match self { $( Self::$variant { .. } => PhysicalNodeKind::$variant, )* }
            }

            pub fn name(&self) -> &'static str {
                self.kind().explain_name()
            }

            pub fn inputs(&self) -> Vec<NodeId> {
                match self {
                    $(
                        Self::$variant { $( $child, )* .. } => {
                            #[allow(unused_mut)]
                            let mut ids = Vec::new();
                            $(
                                let $child: &$cty = $child;
                                ids.extend(ChildSlots::ids($child));
                            )*
                            ids
                        }
                    )*
                }
            }

            fn inputs_mut(&mut self) -> Vec<&mut NodeId> {
                match self {
                    $(
                        Self::$variant { $( $child, )* .. } => {
                            #[allow(unused_mut)]
                            let mut ids = Vec::new();
                            $(
                                let $child: &mut $cty = $child;
                                ids.extend(ChildSlots::ids_mut($child));
                            )*
                            ids
                        }
                    )*
                }
            }

            /// The node's [`PipelineShape`] over its streamed input (the one
            /// [`Self::collected_sides`] does not name), each kind's `shape:`
            /// token. A source has no input to hold and a `FragmentWrite` is
            /// the pipeline's end, whose emission is its input's; neither is a
            /// cut. An `Expand` holds its paths only as a costed multi-hop
            /// traversal: one hop streams its pairs and a budgeted traversal
            /// streams its frontier. A `Validate` holds the delta only while a
            /// check reads it whole after the drain ([`validate_streams`]).
            #[allow(unused_variables)]
            pub fn shape(&self) -> PipelineShape {
                match self {
                    $( Self::$variant { $( $field, )* } => $shape, )*
                }
            }

            /// The inputs the node's operator drains whole before its streamed
            /// input runs, each kind's `sides:` token: a join's build side, the
            /// collected left of a cross or contains join, a correlated block's
            /// inner tree, a fusion's arms after the first. Each is its own pipeline,
            /// drained into the node ([`PipelineSink::Node`]); the engine
            /// collects exactly these through its `CollectedSide`.
            #[allow(unused_variables)]
            pub fn collected_sides(&self) -> Vec<NodeId> {
                match self {
                    $( Self::$variant { $( $field, )* } => $sides, )*
                }
            }

            /// The inputs every row the node yields draws a row from, each
            /// kind's `required:` token: a row leaves only with a row of
            /// each. An input a row can leave without is not one: the inner
            /// tree of an `optional` (a row leaves with nulls), of a negated
            /// block or a block read as a value (`AntiJoin`), and of a
            /// correlated read (`Correlate` with an input, whose read can
            /// yield a row its inner tree never matched); and each arm of a
            /// `union` or a fusion, since a row comes from either. A read
            /// without an input yields its inner tree's rows, so that tree is
            /// required. A pre-pass that narrows a ranked scan by a hop is
            /// sound only when every row needs the hop, so it takes its hops
            /// from these inputs alone. Every kind declares one, so a new
            /// node kind cannot compile without a classification.
            #[allow(unused_variables)]
            pub fn required_inputs(&self) -> Vec<NodeId> {
                match self {
                    $( Self::$variant { $( $field, )* } => $required, )*
                }
            }

            /// The most rows this node keeps of its input whatever any
            /// predicate holds: its count cut, each kind's `cut:` token. Every
            /// kind declares one, so a new node kind cannot compile without a
            /// classification; a field that gives an existing kind a cut still
            /// needs its token changed by hand. A fusion declares none: it
            /// emits every target its arms select, and a `nearest` arm's
            /// window is that arm's own `TargetCut`. Plan acceptance
            /// justifies every declared cut against the query.
            #[allow(unused_variables)]
            pub fn row_cut(&self) -> Option<usize> {
                match self {
                    $( Self::$variant { $( $field, )* } => $cut, )*
                }
            }

            /// The order the node's output leaves in, each kind's `order:`
            /// token, from the operator's definition and its inputs' orders
            /// (the function the declaration names first, which every
            /// `order:` token may call): a ranking scan leaves in score order (`nearest`
            /// ascending `_distance`), an
            /// id-ordered scan or a key merge in its key's order, a sort in
            /// exactly its comparator (its keys, then its identity keys), and
            /// an order-preserving operator (a dependent scan, a hash join's
            /// probe, a filter, a projection, a limit, a page, a hydration, a
            /// row compare, a validation) in its input's order; every other
            /// operator declares none. A fusion declares none: its targets
            /// leave unordered, and a `Sort` above it orders by the fused
            /// score.
            #[allow(unused_variables)]
            pub fn order(
                &self,
                $order_of: impl Fn(NodeId) -> Option<Vec<OrderKey>>,
            ) -> Option<Vec<OrderKey>> {
                match self {
                    $( Self::$variant { $( $field, )* } => $order, )*
                }
            }
        }
    };
}

physical_nodes! {
    order_of;
    MetadataCount {
        spec: Box<ScanSpec>,
        return_exprs: Vec<IRProjection>,
    } => "MetadataCount" []
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![], cut: None, order: None;
    /// One Lance scan of a side: `ordered` sorts it by id under the bounded
    /// ordered-scan envelope, `keys_only` projects the id with `_rowid` and
    /// `_rowaddr` (else every column, Blobs as descriptors), `ranked` scores it.
    Scan {
        source: ScanInput,
        spec: Box<ScanSpec>,
        ordered: bool,
        keys_only: bool,
        ranked: Option<RankedAccess>,
    } => "Scan" [source: ScanInput]
        shape: PipelineShape::Streaming,
        sides: vec![],
        required: ChildSlots::ids(source),
        cut: ranked.as_ref().and_then(|ranked| ranked.fetch),
        order: scan_order(source, spec, *ordered, ranked.as_ref(), &order_of);
    /// An id merge of two inputs. Streaming when both are ordered; with
    /// `build`, the right input sinks into the join (a collected side),
    /// is sorted once and the left input probes it.
    SortMergeJoin {
        left: NodeId,
        right: NodeId,
        kind: KeyJoinKind,
        on: String,
        build: bool,
        /// Pass 5: a matched pair with one `_rowaddr` on both sides is
        /// unchanged and never leaves the join.
        drop_equal_addresses: bool,
    } => "SortMergeJoin" [left: NodeId, right: NodeId]
        shape: PipelineShape::Streaming,
        sides: build.then(|| *right).into_iter().collect(),
        required: vec![*left, *right],
        cut: None,
        order: Some(vec![OrderKey::Column(on.clone())]);
    /// A traversal's destination (`build`, a table `Scan` of it) read once and
    /// hashed on `<binding>.<id>`, probed by the traversal (`probe`) in its
    /// order; `fallback` is the path a build memory refusal may take instead.
    HashJoin {
        probe: NodeId,
        build: NodeId,
        binding: String,
        fallback: Option<AccessPath>,
    } => "HashJoin" [probe: NodeId, build: NodeId]
        shape: PipelineShape::Streaming, sides: vec![*build],
        required: vec![*probe, *build], cut: None, order: order_of(*probe);
    /// Fetch one side's complete rows by `_rowaddr`, one bounded chunk at a
    /// time, and re-attach them at their positions.
    HydrateByAddress {
        input: NodeId,
        side: SideId,
    } => "HydrateByAddress" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: order_of(*input);
    /// Pass 6 on a query: the return columns only the output reads, fetched
    /// for the rows that reached it by each binding's row address (the
    /// `ROW_ADDRESS_PREFIX` column the projection below carries) from the
    /// binding's pinned table, in bounded chunks, and placed at their return
    /// positions between the input's other columns.
    HydrateColumns {
        input: NodeId,
        bindings: Vec<HydratedBinding>,
    } => "HydrateColumns" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: order_of(*input);
    RowCompare {
        input: NodeId,
    } => "RowCompare" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: order_of(*input);
    ClassifyThreeWay {
        input: NodeId,
    } => "ClassifyThreeWay" [input: NodeId]
        shape: PipelineShape::Streaming,
        sides: vec![],
        required: vec![*input],
        cut: None,
        order: Some(vec![OrderKey::Column(LOGICAL_ID.to_string())]);
    Limit {
        input: NodeId,
        rows: usize,
    } => "Page" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: Some(*rows), order: order_of(*input);
    /// The rows of the first `targets` distinct identities of `binding` in
    /// its input, which a `Sort` below orders by the window's score then that
    /// identity: a `nearest` window's selection, each selected target with
    /// every row it has. Its cut counts targets, not rows, so it declares no
    /// row cut; plan acceptance holds `targets` to the window `k`.
    TargetCut {
        input: NodeId,
        binding: String,
        targets: usize,
    } => "TargetCut" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: order_of(*input);
    /// The core's exact `Score`; the other columns ride through in input
    /// order and no index is read, so index state never changes its rows.
    /// `Distance` (`distance(rel, $x.f, q)`): every input row with the exact
    /// distance of `binding`'s vector `property` to the query vector the
    /// value table binds for this node, under the field's declared distance,
    /// appended as `<binding>._distance` (`F32`); a row whose vector is null
    /// drops and a non-finite input is refused (`E3`). `type_name` is the
    /// binding's node type, whose recipe encodes a String `query` at
    /// binding. `Bm25` (`bm25` on a field whose index declares an analyzer):
    /// the exact lexical scan. `query` is the `match_terms` predicate the
    /// score retains; every input row whose `property` matches it leaves with
    /// `bm25_v1` against the field corpus (every entity of `type_name` with
    /// a non-empty analyzed value, before any filter) appended as
    /// `<binding>._score` (`F64`), and every other row drops. A `bm25`
    /// runs its one-pass side and declares `fallback`, the side a match
    /// table past [`crate::bm25_match_table_bytes`] of the plan's memory
    /// limit takes instead (`two_pass`); a `distance` declares none.
    Score {
        input: NodeId,
        binding: String,
        type_name: String,
        property: String,
        kind: ScoreKind,
        query: IRExpr,
        fallback: Option<crate::Bm25Pass>,
    } => "Score" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: order_of(*input);
    /// `let $name = value` whose value can fail, the core's `Project`
    /// adding one column: `value` evaluated on every input row, a failure
    /// refusing the read there (A3), every row passing through unchanged in
    /// input order. The value is pure, so a later read of the name evaluates
    /// it in place to the same result.
    Let {
        input: NodeId,
        name: String,
        value: IRExpr,
    } => "Let" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: order_of(*input);
    Page {
        input: NodeId,
        rows: usize,
        bytes: u64,
        resume: Option<String>,
    } => "Page" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: Some(*rows), order: order_of(*input);
    /// Two `match` bindings with no edge between them: every pair, or only
    /// the pairs every one of `filters` holds true for, the in-memory
    /// conjuncts of the `Filter` that sat directly on the join.
    CrossJoin {
        left: NodeId,
        right: NodeId,
        filters: Vec<IRExpr>,
    } => "CrossJoin" [left: NodeId, right: NodeId]
        shape: PipelineShape::Streaming, sides: vec![*left],
        required: vec![*left, *right], cut: None, order: None;
    /// Two `match` bindings joined on `haystack contains needle`, both text:
    /// `left` is collected, its `needle` values filter `right` (the table
    /// `Scan` of the `haystack` binding), and `residual` runs on the pairs.
    ContainsJoin {
        left: NodeId,
        right: NodeId,
        haystack: (String, String),
        needle: (String, String),
        conjunct: IRExpr,
        residual: Vec<IRExpr>,
    } => "ContainsJoin" [left: NodeId, right: NodeId]
        shape: PipelineShape::Streaming, sides: vec![*left],
        required: vec![*left, *right], cut: None, order: None;
    /// The in-memory arm of a GQ filter: the conjuncts the placement pass
    /// left where the query wrote them, each evaluated on its own.
    Filter {
        input: NodeId,
        filters: Vec<IRExpr>,
    } => "Filter" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: order_of(*input);
    /// A traversal: its declared mode and fallback policy, input row estimate,
    /// and pinned member datasets. A budgeted plan uses the input estimate only
    /// for diagnostics; costed plans also use it to choose their mode.
    Expand {
        input: NodeId,
        src: String,
        dst: String,
        edges: EdgeSelection,
        src_type: String,
        dst_type: String,
        min_hops: u32,
        max_hops: Option<u32>,
        edge_binding: Option<String>,
        mode: ExpandMode,
        frontier_estimate: Option<u64>,
        policy: ExpandPolicy,
        versions: BTreeMap<String, Option<u64>>,
    } => "Expand" [input: NodeId]
        shape: if *max_hops == Some(1) || matches!(policy, ExpandPolicy::Budgeted) {
            PipelineShape::Streaming
        } else {
            PipelineShape::Breaker
        },
        sides: vec![],
        required: vec![*input],
        cut: None,
        order: None;
    /// A correlated block over `input`: `Correlated` starts the `inner` tree
    /// from the input rows, `KeySet` ends it on `outer_var`'s identity; the
    /// `fallback` is the `id_lookup` of `outer_scan_of`, or none.
    AntiJoin {
        input: NodeId,
        inner: NodeId,
        outer_var: String,
        predicate: SubqueryPredicate,
        aggregate: Option<AggregateSpec>,
        strategy: AntiJoinStrategy,
        fallback: Option<AccessPath>,
    } => "AntiJoin" [input: NodeId, inner: NodeId]
        shape: PipelineShape::Breaker, sides: vec![*inner],
        required: vec![*input], cut: None, order: None;
    /// `from union(a, b)`: every row of `left` then every row of `right`,
    /// collected, each under the columns of the reference columns
    /// `bindings`, which every arm binds; the arms' other columns stay
    /// behind.
    Union {
        left: NodeId,
        right: NodeId,
        bindings: Vec<String>,
    } => "Union" [left: NodeId, right: NodeId]
        shape: PipelineShape::Breaker, sides: vec![*right],
        required: vec![], cut: None, order: None;
    /// `optional { … }` over `input`: every input row with each of its
    /// matches in the `inner` tree, whose leaf is an `OuterReference` to the
    /// input rows, and an input row with none once, every column the inner
    /// tree adds null on it.
    OptionalJoin {
        input: NodeId,
        inner: NodeId,
        outer_var: String,
    } => "OptionalJoin" [input: NodeId, inner: NodeId]
        shape: PipelineShape::Breaker, sides: vec![*inner],
        required: vec![*input], cut: None, order: None;
    /// `from` an inline read with its own aggregate, `distinct`, `order` or
    /// `limit` (the core's `Correlate` over its `Group`, `Order` and `Cut`):
    /// the read's pattern is the `inner` tree and `read` what it returns.
    /// With an `input`, the inner tree's leaf is an `OuterReference` to the
    /// input rows on `outer_var`; the read groups, orders and cuts each
    /// input row's own inner rows, and each input row leaves once per row of
    /// its read, its reference columns' and value columns' added. Without
    /// one the read runs once over all the inner rows and its rows leave.
    /// `tiebreak` follows the `order` keys so the order is total.
    Correlate {
        input: Option<NodeId>,
        inner: NodeId,
        outer_var: Option<String>,
        read: Box<crate::read_shape::InnerRead>,
        tiebreak: Vec<ColumnRef>,
    } => "Correlate" [input: Option<NodeId>, inner: NodeId]
        shape: PipelineShape::Breaker,
        sides: if input.is_some() { vec![*inner] } else { vec![] },
        required: match input { Some(input) => vec![*input], None => vec![*inner] },
        cut: None,
        order: None;
    /// One row with no columns.
    Unit {} => "Unit" []
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![], cut: None, order: None;
    /// The enclosing rows, the leaf of a correlated `AntiJoin`,
    /// `OptionalJoin` or `Correlate` inner tree.
    OuterReference {
        outer_var: String,
    } => "OuterReference" []
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![], cut: None, order: None;
    /// `from rrf(arm, …)` (the query language RFC, section 4,
    /// Fusion): each arm's subtree yields rows binding `target` in its rank
    /// order, each target ranked at its first row from 1; one row leaves
    /// per target any arm selected, carrying the target's columns from the
    /// first arm that selected it and `Σ weight / (k + rank)` over the arms
    /// that selected it, summed in written order in `F64`, as
    /// `target._rrf`. `k` and `weights` as written (`None`: 60, and every
    /// arm `1.0`). The first arm streams; every other arm is a collected
    /// side.
    Fuse {
        arms: Vec<FuseArm>,
        target: String,
        k: Option<IRExpr>,
        weights: Option<IRExpr>,
        /// Inside a correlated read's inner tree: the outer name each arm
        /// starts from, the fusion partitioned by the outer row each arm
        /// row belongs to (the engine's tag of that read); each arm is a
        /// correlated read yielding its rows per outer row in its rank
        /// order.
        partition: Option<String>,
    } => "Fuse" [arms: Vec<FuseArm>]
        shape: PipelineShape::Breaker,
        sides: arms.iter().skip(1).map(|arm| arm.input).collect(),
        required: vec![],
        cut: None,
        order: None;
    Projection {
        input: NodeId,
        return_exprs: Vec<IRProjection>,
        node_objects: Vec<crate::NodeObjectType>,
    } => "Projection" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: order_of(*input);
    Aggregate {
        input: NodeId,
        return_exprs: Vec<IRProjection>,
        aggregates: Vec<Option<AggregateSpec>>,
        node_objects: Vec<crate::NodeObjectType>,
    } => "Aggregate" [input: NodeId]
        shape: PipelineShape::Breaker, sides: vec![],
        required: vec![*input], cut: None, order: None;
    Sort {
        input: NodeId,
        order_by: Vec<IROrdering>,
        fetch: Option<usize>,
        /// The metadata columns following `order_by`, ascending in the fixed
        /// value order, so the order is total; empty where they cannot change
        /// visible order.
        tiebreak: Vec<ColumnRef>,
    } => "Sort" [input: NodeId]
        shape: PipelineShape::Breaker,
        sides: vec![],
        required: vec![*input],
        cut: *fetch,
        order: Some(
            order_by
                .iter()
                .map(OrderKey::of)
                .chain(tiebreak.iter().cloned().map(OrderKey::Identity))
                .collect(),
        );
    /// A load's parallel parser: at most `max_partitions` byte ranges cut on
    /// quote-aware row boundaries, at most `max_workers` readers, batches in
    /// source order; an unprovable boundary falls back to one reader.
    CsvSource {
        spec: Box<CsvSourceSpec>,
        max_partitions: u32,
        max_workers: u32,
    } => "CsvSource" []
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![], cut: None, order: None;
    /// The one validation of the delta, each check's `access` saying how its
    /// committed image is read and `removal` whether removed ids are found;
    /// a pipeline breaker only while [`validate_streams`] is false.
    Validate {
        input: NodeId,
        table: String,
        checks: Vec<ValidateSpec>,
        removal: ValidateRemoval,
        max_workers: u32,
    } => "Validate" [input: NodeId]
        shape: if validate_streams(checks, *removal) {
            PipelineShape::Streaming
        } else {
            PipelineShape::Breaker
        },
        sides: vec![],
        required: vec![*input],
        cut: None,
        order: order_of(*input);
    /// The fragment sink: the validated delta, every input checked against
    /// `max_input_bytes`, written by at most `max_workers` writers into one
    /// staged transaction the driver commits.
    FragmentWrite {
        input: NodeId,
        spec: Box<FragmentWriteSpec>,
        max_input_bytes: u64,
        max_workers: u32,
    } => "FragmentWrite" [input: NodeId]
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![*input], cut: None, order: None;
    /// A write's staged delta of one table, in memory on the executor: the
    /// leaf of a write plan, whose `Validate` the executor's judge runs.
    DeltaSource {
        spec: Box<DeltaSourceSpec>,
    } => "DeltaSource" []
        shape: PipelineShape::Streaming, sides: vec![],
        required: vec![], cut: None, order: None;
}

/// How a node's operator relates its output to its streamed input in time:
/// the one fact [`PhysicalPlan::pipelines`] cuts on. The engine builds each
/// operator's output stream through the wrapper of the same name, so the
/// shape printed here is the emission executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PipelineShape {
    /// Emits as its streamed input arrives: a member of its input's pipeline.
    Streaming,
    /// Emits nothing until it has seen all of its streamed input: the cut
    /// between its input's pipeline and the one it sources.
    Breaker,
}

/// Whether a validation judges every row as it passes, so its operator
/// streams: a value, unique, cardinality or source cardinality check reads
/// only what the sweep extracted, a swept endpoint check probes each row against sets built before
/// the drain. A judged endpoint check, a retained-edge check or a removal scan
/// reads the whole delta after the drain and makes the operator a breaker.
pub fn validate_streams(checks: &[ValidateSpec], removal: ValidateRemoval) -> bool {
    use omnigraph_compiler::ir::ValidateCheck;
    removal == ValidateRemoval::None
        && checks.iter().all(|spec| match &spec.check {
            ValidateCheck::Value { .. }
            | ValidateCheck::Unique { .. }
            | ValidateCheck::Cardinality { .. }
            | ValidateCheck::SourceCardinality { .. } => true,
            ValidateCheck::EdgeRi { .. } => spec.probe == Some(crate::cost::EndpointProbe::Swept),
            ValidateCheck::RetainedEdges { .. } => false,
        })
}

/// A `Scan`'s `order:` token: a dependent scan leaves in its probe input's
/// order, a ranked table scan in its score order, an id-ordered table scan in
/// id order, any other table scan in none.
fn scan_order(
    source: &ScanInput,
    spec: &ScanSpec,
    ordered: bool,
    ranked: Option<&RankedAccess>,
    order_of: &dyn Fn(NodeId) -> Option<Vec<OrderKey>>,
) -> Option<Vec<OrderKey>> {
    match source {
        ScanInput::Dependent { input, .. } => order_of(*input),
        ScanInput::Table => match ranked {
            Some(ranked) => Some(vec![OrderKey::of(
                &ranked.ordering(spec.binding.as_deref()?),
            )]),
            None => ordered.then(|| vec![OrderKey::Column(LOGICAL_ID.to_string())]),
        },
    }
}

/// One `@Operator` row: a distinct explain name and the sorted, distinct
/// child counts every kind reporting that name admits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorRow {
    pub name: &'static str,
    pub inputs: Vec<usize>,
}

/// The `@Operator` rows: [`PhysicalNodeKind::ALL`] grouped by explain name
/// in declaration order, each group's input counts unioned.
pub fn operator_rows() -> Vec<OperatorRow> {
    let mut rows: Vec<OperatorRow> = Vec::new();
    for kind in PhysicalNodeKind::ALL {
        let name = kind.explain_name();
        let counts = kind.input_counts();
        match rows.iter_mut().find(|row| row.name == name) {
            Some(row) => {
                row.inputs.extend(counts);
                row.inputs.sort_unstable();
                row.inputs.dedup();
            }
            None => rows.push(OperatorRow {
                name,
                inputs: counts,
            }),
        }
    }
    rows
}

impl PhysicalNode {
    /// Whether the node traverses edges: an `Expand`, or an `AntiJoin`,
    /// whose inner tree runs over the CSR.
    pub fn traverses(&self) -> bool {
        matches!(self, Self::Expand { .. } | Self::AntiJoin { .. })
    }

    /// The ranking of a `Scan`, `None` on every other node.
    pub fn ranked(&self) -> Option<&RankedAccess> {
        match self {
            Self::Scan { ranked, .. } => ranked.as_ref(),
            _ => None,
        }
    }
}

/// A `(binding, property)` as GQ spells it: `$p.text`.
pub(crate) fn column_text((binding, property): &(String, String)) -> String {
    format!("${binding}.{property}")
}

/// A `$a.x contains $b.y` conjunct over two bindings: the `(binding,
/// property)` whose text is searched and the one whose text is searched for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TextContains<'a> {
    pub haystack: (&'a str, &'a str),
    pub needle: (&'a str, &'a str),
}

impl<'a> TextContains<'a> {
    /// `conjunct` when it is a string `contains` between properties of two
    /// distinct bindings, `None` for any other shape.
    pub(crate) fn of(conjunct: &'a IRExpr) -> Option<Self> {
        let IRExpr::Binary {
            left,
            op: BinaryOp::Compare(CompOp::StringContains),
            right,
            ..
        } = conjunct
        else {
            return None;
        };
        let (
            IRExpr::PropAccess {
                variable: haystack,
                property: searched,
                ty: _,
            },
            IRExpr::PropAccess {
                variable: needle,
                property: sought,
                ty: _,
            },
        ) = (left.as_ref(), right.as_ref())
        else {
            return None;
        };
        (haystack != needle).then_some(Self {
            haystack: (haystack, searched),
            needle: (needle, sought),
        })
    }
}

/// Arena of physical nodes with their declared properties. Two plans are
/// equal when their serialized mirrors are, node for node and property for
/// property.
#[derive(Debug, Clone, Default)]
pub struct PhysicalPlan {
    slots: Vec<Option<PhysicalNode>>,
    properties: Vec<Option<Properties>>,
    root: NodeId,
    assumptions: Assumptions,
}

impl PartialEq for PhysicalPlan {
    fn eq(&self, other: &Self) -> bool {
        crate::mirror::PlanMirror::from(self) == crate::mirror::PlanMirror::from(other)
    }
}

impl PhysicalPlan {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn from_parts(
        slots: Vec<Option<PhysicalNode>>,
        properties: Vec<Option<Properties>>,
        root: NodeId,
        assumptions: Assumptions,
    ) -> Self {
        Self {
            slots,
            properties,
            root,
            assumptions,
        }
    }

    pub(crate) fn slots(&self) -> &[Option<PhysicalNode>] {
        &self.slots
    }

    /// What the planner read to build this plan.
    pub fn assumptions(&self) -> &Assumptions {
        &self.assumptions
    }

    pub fn set_assumptions(&mut self, assumptions: Assumptions) {
        self.assumptions = assumptions;
    }

    pub(crate) fn property_slots(&self) -> &[Option<Properties>] {
        &self.properties
    }

    pub fn add(&mut self, node: PhysicalNode) -> NodeId {
        self.slots.push(Some(node));
        self.properties.push(None);
        self.slots.len() - 1
    }

    pub fn set_root(&mut self, root: NodeId) {
        self.root = root;
    }

    pub fn root(&self) -> NodeId {
        self.root
    }

    /// Whether an expression in the subtree under `id`, the node included,
    /// can refuse a row where it is evaluated (`IRExpr::can_fail`, A3). A
    /// cut of zero rows (`Limit`, `Page`, a `Sort` with a fetch of zero)
    /// skips its input only when this is false: the core computes every
    /// expression below a cut on every row before the cut selects
    /// (`Cut(Order(Extend(R, items), keys), k)`), so a term that can fail
    /// refuses the read whatever the cut keeps.
    pub fn can_fail_below(&self, id: NodeId) -> bool {
        let mut pending = vec![id];
        while let Some(id) = pending.pop() {
            let Some(node) = self.node(id) else {
                continue;
            };
            if node_can_fail(node) {
                return true;
            }
            pending.extend(node.inputs());
        }
        false
    }

    pub fn node(&self, id: NodeId) -> Option<&PhysicalNode> {
        self.slots.get(id).and_then(Option::as_ref)
    }

    pub fn node_mut(&mut self, id: NodeId) -> Option<&mut PhysicalNode> {
        self.slots.get_mut(id).and_then(Option::as_mut)
    }

    pub fn properties(&self, id: NodeId) -> Option<&Properties> {
        self.properties.get(id).and_then(Option::as_ref)
    }

    pub fn set_properties(&mut self, id: NodeId, properties: Properties) {
        if let Some(slot) = self.properties.get_mut(id) {
            *slot = Some(properties);
        }
    }

    pub fn splice_out(&mut self, from: NodeId, to: NodeId) {
        for slot in self.slots.iter_mut().flatten() {
            for input in slot.inputs_mut() {
                if *input == from {
                    *input = to;
                }
            }
        }
        if self.root == from {
            self.root = to;
        }
        if let Some(slot) = self.slots.get_mut(from) {
            *slot = None;
        }
        if let Some(slot) = self.properties.get_mut(from) {
            *slot = None;
        }
    }

    pub fn live(&self) -> impl Iterator<Item = (NodeId, &PhysicalNode)> {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(id, slot)| slot.as_ref().map(|node| (id, node)))
    }

    /// Post-order walk from the root: every input before its consumer.
    pub fn post_order(&self) -> Vec<NodeId> {
        let mut order = Vec::new();
        self.visit(self.root, &mut order);
        order
    }

    /// The subtree under `id` in post-order, `id` last.
    pub fn subtree(&self, id: NodeId) -> Vec<NodeId> {
        let mut order = Vec::new();
        self.visit(id, &mut order);
        order
    }

    /// A copy of the subtree under `id`, node for node, with fresh ids; the
    /// copy's root. Properties are not copied: they are derived afterwards.
    pub fn duplicate(&mut self, id: NodeId) -> Option<NodeId> {
        let mut node = self.node(id)?.clone();
        let inputs: Vec<NodeId> = node.inputs();
        let mut copies = Vec::with_capacity(inputs.len());
        for input in inputs {
            copies.push(self.duplicate(input)?);
        }
        for (slot, copy) in node.inputs_mut().into_iter().zip(copies) {
            *slot = copy;
        }
        Some(self.add(node))
    }

    fn visit(&self, id: NodeId, order: &mut Vec<NodeId>) {
        let Some(node) = self.node(id) else {
            return;
        };
        for input in node.inputs() {
            self.visit(input, order);
        }
        order.push(id);
    }

    pub fn to_json(&self) -> Value {
        self.node_json(self.root, self.is_query())
    }

    /// A GQ query plan: a scan bound to a `match` variable, or the
    /// `MetadataCount` that replaced one. Diff and merge plans hold neither.
    fn is_query(&self) -> bool {
        self.live().any(|(_, node)| match node {
            PhysicalNode::Scan { spec, .. } => spec.binding.is_some(),
            PhysicalNode::MetadataCount { .. } => true,
            _ => false,
        })
    }

    fn node_json(&self, id: NodeId, query: bool) -> Value {
        omnigraph_compiler::stack::deep(|| {
            let Some(node) = self.node(id) else {
                return json!({ "node": "tombstone", "id": id });
            };
            let mut value = match node {
                PhysicalNode::MetadataCount { spec, return_exprs } => {
                    metadata_count_json(spec, return_exprs)
                }
                PhysicalNode::Scan {
                    source,
                    spec,
                    ordered,
                    keys_only,
                    ranked,
                } => {
                    let mut value = scan_json("Scan", spec);
                    if let Some(access) = &spec.access {
                        access.explain(&mut value);
                    }
                    if let ScanInput::Dependent { .. } = source {
                        value["id_restriction"] = json!("input");
                        value["access"] = json!(AccessPath::IdLookup);
                    }
                    value["ordered"] = json!(ordered);
                    value["keys_only"] = json!(keys_only);
                    if let Some(ranked) = ranked {
                        value["ranked"] = ranked.to_json();
                    }
                    value
                }
                PhysicalNode::SortMergeJoin {
                    kind,
                    on,
                    build,
                    drop_equal_addresses,
                    ..
                } => json!({
                    "node": "SortMergeJoin",
                    "kind": kind,
                    "on": on,
                    "build": build,
                    "drop_equal_addresses": drop_equal_addresses,
                }),
                PhysicalNode::HydrateByAddress { side, .. } => json!({
                    "node": "HydrateByAddress",
                    "side": side,
                }),
                PhysicalNode::HydrateColumns { bindings, .. } => json!({
                    "node": "HydrateColumns",
                    "bindings": bindings
                        .iter()
                        .map(|binding| json!({
                            "binding": binding.binding,
                            "table": binding.table.type_key,
                            "columns": binding
                                .columns
                                .iter()
                                .map(|column| column.property.as_str())
                                .collect::<Vec<&str>>(),
                        }))
                        .collect::<Vec<Value>>(),
                }),
                PhysicalNode::HashJoin {
                    binding, fallback, ..
                } => json!({
                    "node": "HashJoin",
                    "binding": binding,
                    "fallback": fallback,
                }),
                PhysicalNode::Limit { rows, .. } => json!({
                    "node": "Page", "rows": rows, "bytes": 0, "resume": null,
                }),
                PhysicalNode::TargetCut {
                    binding, targets, ..
                } => json!({
                    "node": "TargetCut", "binding": binding, "targets": targets,
                }),
                PhysicalNode::Score {
                    binding,
                    type_name,
                    property,
                    kind,
                    query,
                    fallback,
                    ..
                } => json!({
                    "node": node.name(),
                    "binding": binding,
                    "type_name": type_name,
                    "property": property,
                    "kind": score_kind_name(*kind),
                    "fallback": fallback,
                    "typed_query": crate::typed::expr(query),
                }),
                PhysicalNode::Let { name, value, .. } => json!({
                    "node": node.name(),
                    "name": name,
                    "typed_value": crate::typed::expr(value),
                }),
                PhysicalNode::Page {
                    rows,
                    bytes,
                    resume,
                    ..
                } => json!({
                    "node": "Page",
                    "rows": rows,
                    "bytes": bytes,
                    "resume": resume,
                }),
                PhysicalNode::Filter { filters, .. } => json!({
                    "node": "Filter",
                    "filters": filters_json(filters),
                    "typed_filters": crate::typed::exprs(filters),
                }),
                PhysicalNode::Expand {
                    src,
                    dst,
                    edges,
                    src_type,
                    dst_type,
                    min_hops,
                    max_hops,
                    edge_binding,
                    mode,
                    frontier_estimate,
                    policy,
                    versions,
                    ..
                } => json!({
                    "node": "Expand",
                    "src": src,
                    "dst": dst,
                    "edges": EdgeSelectionMirror::from(edges),
                    "src_type": src_type,
                    "dst_type": dst_type,
                    "min_hops": min_hops,
                    "max_hops": max_hops,
                    "edge_binding": edge_binding,
                    "mode": mode,
                    "alternatives": policy.alternatives(*mode),
                    "frontier_estimate": frontier_estimate,
                    "versions": versions,
                }),
                PhysicalNode::AntiJoin {
                    outer_var,
                    predicate,
                    aggregate,
                    strategy,
                    fallback,
                    ..
                } => json!({
                    "node": node.name(),
                    "outer_var": outer_var,
                    "strategy": strategy,
                    "fallback": fallback,
                    "predicate": predicate.to_string(),
                    "aggregate": crate::typed::block_aggregate(&predicate.left, *aggregate),
                    "typed_left": crate::typed::block(&predicate.left),
                    "typed_right": crate::typed::expr(&predicate.right),
                }),
                PhysicalNode::Union { bindings, .. } => json!({
                    "node": node.name(),
                    "bindings": bindings,
                }),
                PhysicalNode::OptionalJoin { outer_var, .. } => json!({
                    "node": node.name(),
                    "outer_var": outer_var,
                }),
                PhysicalNode::Correlate {
                    outer_var,
                    read,
                    tiebreak,
                    ..
                } => {
                    let mut value = inner_read_json(read, tiebreak);
                    value["node"] = json!(node.name());
                    value["outer_var"] = json!(outer_var);
                    value
                }
                PhysicalNode::Unit {} => json!({"node": node.name()}),
                PhysicalNode::OuterReference { outer_var } => json!({
                    "node": node.name(),
                    "outer_var": outer_var,
                }),
                PhysicalNode::Fuse {
                    arms,
                    target,
                    k,
                    weights,
                    partition,
                } => {
                    let mut value = json!({
                        "node": "Fuse",
                        "target": target,
                        "arms": arms.iter().map(|arm| arm.rank.name()).collect::<Vec<_>>(),
                        "k": k.as_ref().map(ToString::to_string),
                        "typed_k": k.as_ref().map(crate::typed::expr),
                        "weights": weights.as_ref().map(ToString::to_string),
                        "typed_weights": weights.as_ref().map(crate::typed::expr),
                    });
                    if let Some(outer) = partition {
                        value["partition"] = json!(format!("per outer row of ${outer}"));
                    }
                    value
                }
                PhysicalNode::Aggregate {
                    return_exprs,
                    aggregates,
                    ..
                } => json!({
                    "node": node.name(),
                    "exprs": return_exprs.iter().map(|projection| projection.expr.to_string()).collect::<Vec<_>>(),
                    "columns": crate::output::return_columns(return_exprs),
                    "typed_exprs": crate::typed::returns(return_exprs),
                    "aggregates": return_exprs.iter().zip(aggregates).map(|(projection, spec)| {
                        match (&projection.expr, spec) {
                            (IRExpr::Aggregate { func, distinct, fraction, signature, .. }, Some(spec)) => {
                                let mut aggregate = json!({
                                    "column": crate::optimizer::result_column(projection),
                                    "func": func.to_string(),
                                    "distinct": distinct,
                                    "input": signature.arg.spelling(),
                                    "accumulator": spec.accumulator,
                                    "overflow": spec.overflow,
                                    "result": signature.result.spelling(),
                                });
                                if let Some(p) = fraction {
                                    aggregate["fraction"] = Value::String(p.to_string());
                                }
                                aggregate
                            }
                            _ => Value::Null,
                        }
                    }).collect::<Vec<_>>(),
                }),
                PhysicalNode::Projection { return_exprs, .. } => json!({
                    "node": node.name(),
                    "columns": crate::output::return_columns(return_exprs),
                    "typed_exprs": crate::typed::returns(return_exprs),
                    "exprs": return_exprs
                        .iter()
                        .map(|projection| projection.expr.to_string())
                        .collect::<Vec<String>>(),
                }),
                PhysicalNode::Sort {
                    order_by,
                    fetch,
                    tiebreak,
                    ..
                } => json!({
                    "node": "Sort",
                    "keys": order_by.iter().map(ordering_text).collect::<Vec<String>>(),
                    "typed_keys": order_by.iter().map(|key| crate::typed::expr(&key.expr)).collect::<Vec<_>>(),
                    "fetch": fetch,
                    "tiebreak": tiebreak_text(tiebreak),
                }),
                PhysicalNode::CrossJoin { filters, .. } if !filters.is_empty() => json!({
                    "node": "CrossJoin",
                    "filters": filters_json(filters),
                    "typed_filters": crate::typed::exprs(filters),
                }),
                PhysicalNode::ContainsJoin {
                    haystack,
                    needle,
                    conjunct,
                    residual,
                    ..
                } => json!({
                    "node": "ContainsJoin",
                    "haystack": column_text(haystack),
                    "needle": column_text(needle),
                    "residual": filters_json(residual),
                    "typed_residual": crate::typed::exprs(residual),
                    "typed_conjunct": crate::typed::expr(conjunct),
                }),
                PhysicalNode::DeltaSource { spec } => delta_source_json(spec),
                PhysicalNode::CsvSource {
                    spec,
                    max_partitions,
                    max_workers,
                } => {
                    let mut value = csv_source_json(spec);
                    value["max_partitions"] = json!(max_partitions);
                    value["max_workers"] = json!(max_workers);
                    value["fallback"] = json!("single_scan");
                    value
                }
                PhysicalNode::Validate {
                    table,
                    checks,
                    removal,
                    max_workers,
                    ..
                } => {
                    let mut value = validate_json(table, checks);
                    value["removal"] = json!(removal);
                    value["max_workers"] = json!(max_workers);
                    value
                }
                PhysicalNode::FragmentWrite {
                    spec,
                    max_input_bytes,
                    max_workers,
                    ..
                } => {
                    let mut value = fragment_write_json(spec);
                    value["max_input_bytes"] = json!(max_input_bytes);
                    value["max_workers"] = json!(max_workers);
                    value
                }
                PhysicalNode::RowCompare { .. }
                | PhysicalNode::ClassifyThreeWay { .. }
                | PhysicalNode::CrossJoin { .. } => json!({ "node": node.name() }),
            };
            value["id"] = json!(id);
            if let Some(properties) = self.properties(id) {
                value["properties"] = properties.to_json(query);
            }
            let inputs: Vec<Value> = node
                .inputs()
                .into_iter()
                .map(|input| self.node_json(input, query))
                .collect();
            if !inputs.is_empty() {
                value["inputs"] = Value::Array(inputs);
            }
            value
        })
    }

    /// The plan cut into pipelines: walking from the root, every side a node
    /// drains whole ([`PhysicalNode::collected_sides`]) becomes a child
    /// pipeline sunk into the node; over its streamed input a `Streaming`
    /// node joins the current pipeline and a `Breaker`
    /// ([`PhysicalNode::shape`]) ends it, the input chain becoming a child
    /// pipeline drained into the breaker and the breaker the source of the
    /// pipeline above; a scan is a source. Child pipelines come first, so a
    /// pipeline's `depends_on` names only earlier pipelines, and the last
    /// pipeline is the root one feeding the consumer. The push executor
    /// builds diff and merge plans from this decomposition; for a query or a
    /// load it describes the pull chain the engine lowers, cut where the
    /// engine's shape wrappers hold their input.
    pub fn pipelines(&self) -> Vec<PipelineSpec> {
        let mut pipelines = Vec::new();
        let mut operators = Vec::new();
        let mut depends_on = Vec::new();
        let source = self.pipeline_of(self.root, &mut operators, &mut pipelines, &mut depends_on);
        operators.reverse();
        let id = pipelines.len();
        pipelines.push(PipelineSpec {
            id,
            partitions: self.source_partitions(&source),
            source,
            operators,
            sink: PipelineSink::Consumer,
            depends_on,
        });
        pipelines
    }

    fn source_partitions(&self, source: &PipelineSource) -> u32 {
        match source {
            PipelineSource::Node(id) => match self.node(*id) {
                Some(PhysicalNode::CsvSource { max_partitions, .. }) => (*max_partitions).max(1),
                _ => 1,
            },
            PipelineSource::Streaming { .. } | PipelineSource::Tombstone(_) => 1,
        }
    }

    /// [`Self::pipelines`] serialized for explain: per pipeline its `id`,
    /// `source`, `operators` and `sink`, each operator as `{id, name}` whose
    /// `id` joins the `physical_plan` nodes, and `depends_on` naming the
    /// pipelines drained before this one starts.
    pub fn pipelines_json(&self) -> Value {
        Value::Array(
            self.pipelines()
                .iter()
                .map(|pipeline| self.pipeline_json(pipeline))
                .collect(),
        )
    }

    fn pipeline_json(&self, pipeline: &PipelineSpec) -> Value {
        let sink = match pipeline.sink {
            PipelineSink::Consumer => json!({ "name": "consumer" }),
            PipelineSink::Node(id) => json!({ "id": id, "name": self.sink_name(id) }),
            PipelineSink::Breaker(id) => json!({ "id": id, "name": self.breaker_name(id) }),
        };
        json!({
            "id": pipeline.id,
            "source": self.source_json(&pipeline.source),
            "partitions": pipeline.partitions,
            "operators": self.operators_json(&pipeline.operators),
            "sink": sink,
            "depends_on": pipeline.depends_on,
        })
    }

    fn operators_json(&self, operators: &[NodeId]) -> Value {
        Value::Array(
            operators
                .iter()
                .map(|id| json!({ "id": id, "name": self.operator_name(*id) }))
                .collect(),
        )
    }

    fn source_json(&self, source: &PipelineSource) -> Value {
        match source {
            PipelineSource::Tombstone(id) => json!({ "id": id, "node": "tombstone" }),
            PipelineSource::Node(id) => {
                let mut value = match self.node(*id) {
                    Some(PhysicalNode::MetadataCount { spec, return_exprs }) => {
                        metadata_count_json(spec, return_exprs)
                    }
                    Some(PhysicalNode::Scan {
                        source: ScanInput::Table,
                        spec,
                        ordered,
                        ..
                    }) => json!({
                        "node": "Scan",
                        "side": spec.side,
                        "ordered": ordered,
                    }),
                    Some(PhysicalNode::CsvSource { spec, .. }) => json!({
                        "node": "CsvSource",
                        "source": spec.source,
                    }),
                    Some(PhysicalNode::DeltaSource { spec }) => json!({
                        "node": "DeltaSource",
                        "table": spec.table,
                    }),
                    Some(PhysicalNode::OuterReference { outer_var }) => json!({
                        "node": "OuterReference",
                        "outer_var": outer_var,
                    }),
                    Some(other) => json!({ "node": other.name() }),
                    None => json!({ "node": "tombstone" }),
                };
                value["id"] = json!(id);
                value
            }
            PipelineSource::Streaming { node, left, right } => {
                let name = match self.node(*node) {
                    Some(PhysicalNode::SortMergeJoin { .. }) => "SortMergeJoin(streaming)",
                    Some(other) => other.name(),
                    None => "tombstone",
                };
                json!({
                    "id": node,
                    "node": name,
                    "left": self.side_json(left),
                    "right": self.side_json(right),
                })
            }
        }
    }

    fn side_json(&self, side: &SideChain) -> Value {
        json!({
            "source": self.source_json(&side.source),
            "operators": self.operators_json(&side.operators),
        })
    }

    /// The name an operator occurrence of `id` prints in a pipeline: a join
    /// names its streaming role, every other node its own name.
    fn operator_name(&self, id: NodeId) -> String {
        match self.node(id) {
            Some(PhysicalNode::HashJoin { .. }) => "HashJoin(probe)".to_string(),
            Some(PhysicalNode::SortMergeJoin { .. }) => "SortMergeJoin(probe)".to_string(),
            Some(PhysicalNode::CrossJoin { .. }) => "CrossJoin(probe)".to_string(),
            Some(PhysicalNode::ContainsJoin { .. }) => "ContainsJoin(probe)".to_string(),
            Some(PhysicalNode::Scan {
                source: ScanInput::Dependent { .. },
                ..
            }) => "Scan(input_ids)".to_string(),
            Some(PhysicalNode::HydrateByAddress { side, .. }) => {
                format!("HydrateByAddress({})", side.name())
            }
            Some(node) => node.name().to_string(),
            None => "tombstone".to_string(),
        }
    }

    /// The name a sink occurrence of `id` prints: the side of the node the
    /// pipeline drains into.
    fn sink_name(&self, id: NodeId) -> String {
        match self.node(id) {
            Some(PhysicalNode::HashJoin { .. }) => "HashJoin(build)".to_string(),
            Some(PhysicalNode::SortMergeJoin { .. }) => "SortMergeJoin(build)".to_string(),
            Some(PhysicalNode::CrossJoin { .. }) => "CrossJoin(build)".to_string(),
            Some(PhysicalNode::ContainsJoin { .. }) => "ContainsJoin(build)".to_string(),
            Some(PhysicalNode::AntiJoin { .. }) => "AntiJoin(inner)".to_string(),
            Some(PhysicalNode::OptionalJoin { .. }) => "OptionalJoin(inner)".to_string(),
            Some(PhysicalNode::Correlate { .. }) => "Correlate(inner)".to_string(),
            Some(PhysicalNode::Union { .. }) => "Union(right)".to_string(),
            Some(PhysicalNode::Fuse { .. }) => "Fuse(arm)".to_string(),
            Some(node) => node.name().to_string(),
            None => "tombstone".to_string(),
        }
    }

    /// The name a breaker occurrence of `id` prints: the node itself, the
    /// whole of whose input the pipeline is.
    fn breaker_name(&self, id: NodeId) -> String {
        match self.node(id) {
            Some(node) => node.name().to_string(),
            None => "tombstone".to_string(),
        }
    }

    fn pipeline_of(
        &self,
        id: NodeId,
        operators: &mut Vec<NodeId>,
        pipelines: &mut Vec<PipelineSpec>,
        depends_on: &mut Vec<usize>,
    ) -> PipelineSource {
        let Some(node) = self.node(id) else {
            return PipelineSource::Tombstone(id);
        };
        if let PhysicalNode::SortMergeJoin {
            left,
            right,
            build: false,
            ..
        } = node
        {
            return PipelineSource::Streaming {
                node: id,
                left: self.side_chain(*left, pipelines, depends_on),
                right: self.side_chain(*right, pipelines, depends_on),
            };
        }
        let collected = node.collected_sides();
        for side in &collected {
            depends_on.push(self.build_pipeline(*side, id, pipelines));
        }
        let streamed: Vec<NodeId> = node
            .inputs()
            .into_iter()
            .filter(|input| !collected.contains(input))
            .collect();
        debug_assert!(
            streamed.len() <= 1,
            "`{}` streams {} inputs; a node streams at most one",
            node.name(),
            streamed.len()
        );
        let [streamed] = streamed[..] else {
            return PipelineSource::Node(id);
        };
        match node.shape() {
            PipelineShape::Breaker => {
                depends_on.push(self.breaker_pipeline(streamed, id, pipelines));
                PipelineSource::Node(id)
            }
            PipelineShape::Streaming => {
                operators.push(id);
                self.pipeline_of(streamed, operators, pipelines, depends_on)
            }
        }
    }

    /// The whole input of breaker `sink`: its own pipeline, drained into the
    /// breaker before the pipeline the breaker feeds starts. Returns the
    /// child pipeline's id.
    fn breaker_pipeline(
        &self,
        input: NodeId,
        sink: NodeId,
        pipelines: &mut Vec<PipelineSpec>,
    ) -> usize {
        let mut operators = Vec::new();
        let mut depends_on = Vec::new();
        let source = self.pipeline_of(input, &mut operators, pipelines, &mut depends_on);
        operators.reverse();
        let id = pipelines.len();
        pipelines.push(PipelineSpec {
            id,
            partitions: self.source_partitions(&source),
            source,
            operators,
            sink: PipelineSink::Breaker(sink),
            depends_on,
        });
        id
    }

    /// The build side of `sink`: its own pipeline, drained into `sink`
    /// before the pipeline holding `sink` as an operator starts. Returns the
    /// child pipeline's id.
    fn build_pipeline(
        &self,
        input: NodeId,
        sink: NodeId,
        pipelines: &mut Vec<PipelineSpec>,
    ) -> usize {
        let mut operators = Vec::new();
        let mut depends_on = Vec::new();
        let source = self.pipeline_of(input, &mut operators, pipelines, &mut depends_on);
        operators.reverse();
        let id = pipelines.len();
        pipelines.push(PipelineSpec {
            id,
            partitions: self.source_partitions(&source),
            source,
            operators,
            sink: PipelineSink::Node(sink),
            depends_on,
        });
        id
    }

    /// One input of a two-sided streaming node: its source and the operators
    /// between that source and the node, in run order; a build pipeline met
    /// inside the chain lands in `pipelines` and the caller's `depends_on`.
    fn side_chain(
        &self,
        id: NodeId,
        pipelines: &mut Vec<PipelineSpec>,
        depends_on: &mut Vec<usize>,
    ) -> SideChain {
        let mut operators = Vec::new();
        let source = self.pipeline_of(id, &mut operators, pipelines, depends_on);
        operators.reverse();
        SideChain {
            source: Box::new(source),
            operators,
        }
    }
}

/// One pipeline of a plan: `source` feeds `operators` in run order and the
/// last operator's output reaches `sink`. The push executor consumes the same
/// decomposition explain serializes, and the engine builds every operator's
/// stream through the wrapper named by [`PhysicalNode::shape`], so the
/// printed pipelines are the executed ones on every route.
#[derive(Debug, Clone, PartialEq)]
pub struct PipelineSpec {
    /// Position in [`PhysicalPlan::pipelines`], child pipelines first.
    pub id: usize,
    pub source: PipelineSource,
    /// The output partitions of `source`, which every operator of the
    /// pipeline keeps and its sink merges: a `CsvSource`'s `max_partitions`,
    /// 1 for every other source.
    pub partitions: u32,
    /// Operator node ids between `source` and `sink`, in run order.
    pub operators: Vec<NodeId>,
    pub sink: PipelineSink,
    /// Ids of the pipelines drained before this one starts: its build sides,
    /// in walk order.
    pub depends_on: Vec<usize>,
}

/// Where a pipeline's rows come from.
#[derive(Debug, Clone, PartialEq)]
pub enum PipelineSource {
    /// A single source node: a table scan, a metadata count, or an outer
    /// reference.
    Node(NodeId),
    /// A sort-merge join without a build side: each side is its own chain the
    /// node pulls, not a drained pipeline. A cross join and a contains join
    /// collect their left side, so that side is a build pipeline instead.
    Streaming {
        node: NodeId,
        left: SideChain,
        right: SideChain,
    },
    /// The walk reached a tombstoned slot.
    Tombstone(NodeId),
}

/// One input chain of a [`PipelineSource::Streaming`] node: the side's own
/// source and the operators between it and the node, in run order.
#[derive(Debug, Clone, PartialEq)]
pub struct SideChain {
    pub source: Box<PipelineSource>,
    pub operators: Vec<NodeId>,
}

/// What consumes a pipeline's output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineSink {
    /// The plan's consumer pulls the root pipeline.
    Consumer,
    /// The pipeline drains into this node's build side before the pipeline
    /// holding the node as an operator starts.
    Node(NodeId),
    /// The pipeline drains into this node, which emits nothing until it has
    /// seen all of its input ([`PipelineShape::Breaker`]); the node's
    /// output is the source of the pipeline that depends on this one.
    Breaker(NodeId),
}

/// What a `Correlate` evaluates, as explain prints it: the read's group,
/// columns, order, tie-break and cut.
pub(crate) fn inner_read_json(
    read: &crate::read_shape::InnerRead,
    tiebreak: &[ColumnRef],
) -> Value {
    let columns = |projections: &[IRProjection]| {
        projections
            .iter()
            .map(|projection| format!("{} as {}", projection.expr, projection.column))
            .collect::<Vec<String>>()
    };
    let mut value = json!({
        "values": read.values,
        "group": read.group.as_deref().map(columns),
        "columns": columns(&read.columns),
        "typed_columns": crate::typed::returns(&read.columns),
        "keys": read.order_by.iter().map(ordering_text).collect::<Vec<String>>(),
        "typed_keys": read.order_by.iter().map(|key| crate::typed::expr(&key.expr)).collect::<Vec<_>>(),
        "tiebreak": tiebreak_text(tiebreak),
        "limit": read.limit,
    });
    if let Some(group) = &read.group {
        value["typed_group"] = json!(crate::typed::returns(group));
    }
    // A ranking drawn as a read of its own: its `nearest` window, the
    // first `targets` distinct identities of `binding` in the read's order.
    if let Some(window) = &read.window {
        value["window"] = json!({
            "binding": window.binding,
            "targets": window.targets,
        });
    }
    value
}

/// Whether an expression the node itself evaluates can fail, its inputs
/// apart: [`PhysicalPlan::can_fail_below`] walks the inputs.
fn node_can_fail(node: &PhysicalNode) -> bool {
    let projections = |items: &[IRProjection]| items.iter().any(|item| item.expr.can_fail());
    let exprs = |items: &[IRExpr]| items.iter().any(IRExpr::can_fail);
    match node {
        PhysicalNode::MetadataCount { return_exprs, .. }
        | PhysicalNode::Projection { return_exprs, .. } => projections(return_exprs),
        PhysicalNode::Aggregate { return_exprs, .. } => projections(return_exprs),
        PhysicalNode::Sort { order_by, .. } => order_by.iter().any(|key| key.expr.can_fail()),
        PhysicalNode::Scan { spec, .. } => spec.filter.as_ref().is_some_and(predicate_can_fail),
        PhysicalNode::Filter { filters, .. } | PhysicalNode::CrossJoin { filters, .. } => {
            exprs(filters)
        }
        PhysicalNode::ContainsJoin {
            conjunct, residual, ..
        } => conjunct.can_fail() || exprs(residual),
        PhysicalNode::Let { value, .. } => value.can_fail(),
        PhysicalNode::Score { query, .. } => query.can_fail(),
        PhysicalNode::AntiJoin { predicate, .. } => {
            predicate.right.can_fail() || predicate.left.arg().is_some_and(IRExpr::can_fail)
        }
        PhysicalNode::Correlate { read, .. } => read.exprs().any(IRExpr::can_fail),
        PhysicalNode::Fuse { k, weights, .. } => {
            k.as_ref().is_some_and(IRExpr::can_fail)
                || weights.as_ref().is_some_and(IRExpr::can_fail)
        }
        PhysicalNode::SortMergeJoin { .. }
        | PhysicalNode::HashJoin { .. }
        | PhysicalNode::HydrateByAddress { .. }
        | PhysicalNode::HydrateColumns { .. }
        | PhysicalNode::RowCompare { .. }
        | PhysicalNode::ClassifyThreeWay { .. }
        | PhysicalNode::Limit { .. }
        | PhysicalNode::TargetCut { .. }
        | PhysicalNode::Page { .. }
        | PhysicalNode::Expand { .. }
        | PhysicalNode::Union { .. }
        | PhysicalNode::OptionalJoin { .. }
        | PhysicalNode::Unit {}
        | PhysicalNode::OuterReference { .. }
        | PhysicalNode::CsvSource { .. }
        | PhysicalNode::Validate { .. }
        | PhysicalNode::FragmentWrite { .. }
        | PhysicalNode::DeltaSource { .. } => false,
    }
}

/// Whether a scan's pushed predicate holds a conjunct that can fail.
fn predicate_can_fail(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Gq { filter, .. } => filter.0.can_fail(),
        Predicate::And { left, right } => predicate_can_fail(left) || predicate_can_fail(right),
        Predicate::IdAfter { .. } | Predicate::VersionWindow { .. } => false,
    }
}

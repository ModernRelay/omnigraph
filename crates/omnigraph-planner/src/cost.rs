//! The traversal-mode cost model and the row-count estimate behind it. The
//! optimizer decides here, from `PlanSource` statistics, whether an `Expand`
//! walks the BTREE-indexed edge scan or the in-memory CSR, and records the
//! decision on `PhysicalNode::Expand`. Execution adjusts for the observed
//! frontier and warm CSR without probing index coverage again.

use std::collections::HashMap;

use omnigraph_compiler::ir::{IRExpr, ValidateCheck};
use omnigraph_compiler::query::value::{CompOp, Literal};
use omnigraph_compiler::types::Direction;
use serde::{Deserialize, Serialize, Serializer};

use crate::logical::{LogicalId, LogicalNode, LogicalPlan, ScanSpec};
use crate::source::PlanSource;

/// The two Expand execution paths the cost model dispatches between.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpandMode {
    /// Per-hop neighbor lookup via the persisted src/dst BTREE. Work scales
    /// with the frontier, not |E|.
    IndexedScan,
    /// Whole-graph in-memory CSR, built once and reused.
    Csr,
}

impl ExpandMode {
    /// The serde spelling as a static word, for the engine's operator display.
    pub fn word(self) -> &'static str {
        match self {
            Self::IndexedScan => "indexed_scan",
            Self::Csr => "csr",
        }
    }
}

/// What an `Expand` may do at run time beside the mode the plan recorded:
/// nothing when budget admission or the session pinned the mode, or the source
/// held no edge statistics, or re-decide with the recorded cost inputs (before the first
/// hop against recorded coverage, the observed frontier and a warm
/// CSR; between input batches and at every later hop with
/// `should_switch_to_csr`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "policy", rename_all = "snake_case")]
pub enum ExpandPolicy {
    /// The session's traversal pin chose the mode; the run takes no other.
    Pinned,
    /// A query-wide work budget admits only indexed scans; no CSR fallback.
    Budgeted,
    /// No edge statistics: the mode is `Csr` and the run takes no other.
    Uncosted,
    /// The cost model chose the mode from `inputs`; the run may take the
    /// other mode by the same model.
    Costed { inputs: ExpandCostInputs },
}

impl ExpandPolicy {
    pub fn alternatives(&self, mode: ExpandMode) -> Vec<ExpandMode> {
        match self {
            Self::Pinned | Self::Uncosted | Self::Budgeted => Vec::new(),
            Self::Costed { .. } => vec![match mode {
                ExpandMode::IndexedScan => ExpandMode::Csr,
                ExpandMode::Csr => ExpandMode::IndexedScan,
            }],
        }
    }

    pub fn cost(&self) -> Option<&ExpandCostInputs> {
        match self {
            Self::Costed { inputs } => Some(inputs),
            Self::Pinned | Self::Uncosted | Self::Budgeted => None,
        }
    }
}

/// How a dependent scan reaches its destination rows: one Lance read per
/// input batch (`id IN (batch ids)`), or one read of the whole destination
/// table as the build side of a hash join the traversal probes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessPath {
    /// The per-batch id lookup: work scales with the frontier.
    IdLookup,
    /// The destination table read once, hashed on its id, probed by the
    /// traversal pairs in their order: work scales with the table.
    HashJoin,
}

impl AccessPath {
    /// The serde spelling as a static word.
    pub fn word(self) -> &'static str {
        match self {
            Self::IdLookup => "id_lookup",
            Self::HashJoin => "hash_join",
        }
    }
}

/// Reading the destination table once beats per-id lookups once the
/// frontier is at least this fraction (one over the ratio) of the table. A
/// lookup costs about a hundred build rows measured; the ratio stays well
/// under that because a frontier estimated through the selectivity fallback
/// can overshoot the true frontier, and the ratio times that overshoot is
/// the build it then admits.
pub const HASH_JOIN_RATIO: u64 = 16;

/// The hash join holds its build side twice plus the hash table, so the build
/// side may take at most one part in this many of the memory pool.
pub const HASH_JOIN_POOL_DIVISOR: u64 = 4;

/// How an exact `bm25` `Score` scores its population. `OnePass` keeps, as
/// its corpus pass reads the field, each matching document's identity,
/// token count and alternatives (the match table), scores them after the
/// pass and gives a row its score by identity. `TwoPass` keeps nothing per
/// document: the corpus pass counts only the statistics, then the
/// population's own text is read again by identity and analyzed row by
/// row. The plan declares `TwoPass` as the fallback of `OnePass`; the run
/// takes it when the match table would outgrow [`bm25_match_table_bytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Bm25Pass {
    OnePass,
    TwoPass,
}

impl Bm25Pass {
    /// The side a run may take instead of `self`: `two_pass` under a
    /// `one_pass`, nothing under a `two_pass`.
    pub fn declared_fallback(self) -> Option<Self> {
        match self {
            Self::OnePass => Some(Self::TwoPass),
            Self::TwoPass => None,
        }
    }
}

/// The one-pass `bm25`'s match table may hold at most one part in this many
/// of the memory pool, as a hash join's build side does: past it the score
/// falls back to its two-pass side.
pub const BM25_TABLE_POOL_DIVISOR: u64 = 4;

/// The bytes an exact `bm25`'s match table may hold under a query pool of
/// `pool` bytes, the plan's recorded memory limit: a quarter. The planner
/// declares it as the `Score` node's `retained_limit`; the operator switches
/// to its two-pass side when the next matching document would pass it.
pub fn bm25_match_table_bytes(pool: u64) -> u64 {
    (pool / BM25_TABLE_POOL_DIVISOR).max(1)
}

/// A query's return-only columns are fetched by row address for the rows a
/// root `limit` keeps once the binding's table holds more than this many
/// rows per kept row: a take reads each kept row's pages apart, where the
/// scan would read the column for every row it passes.
pub const HYDRATE_ROW_RATIO: u64 = 4;

/// Where a query's return-only columns of one binding are read: by the
/// binding's scan for every row it passes, or by row address for the rows a
/// root `limit` keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Materialization {
    Early,
    Late,
}

impl Materialization {
    /// The serde spelling as a static word.
    pub fn word(self) -> &'static str {
        match self {
            Self::Early => "early",
            Self::Late => "late",
        }
    }
}

/// `Late` above a root limit of `limit` rows, unless the binding's scan
/// `rows` are known and at most `HYDRATE_ROW_RATIO` per kept row.
pub fn choose_materialization(rows: Option<u64>, limit: usize) -> Materialization {
    materialization_margin(rows, limit).chosen()
}

/// The comparison `choose_materialization` makes, as it computed it: the
/// binding's scan `rows` against `limit × HYDRATE_ROW_RATIO`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MaterializationMargin {
    pub rows: Option<u64>,
    pub threshold: u64,
}

impl MaterializationMargin {
    /// `Early` when the rows are known and within the threshold.
    pub fn chosen(&self) -> Materialization {
        if self.rows.is_some_and(|rows| rows <= self.threshold) {
            Materialization::Early
        } else {
            Materialization::Late
        }
    }
}

pub fn materialization_margin(rows: Option<u64>, limit: usize) -> MaterializationMargin {
    MaterializationMargin {
        rows,
        threshold: u64::try_from(limit)
            .unwrap_or(u64::MAX)
            .saturating_mul(HYDRATE_ROW_RATIO),
    }
}

/// The bytes one `HydrateColumns` chunk may retain under a query pool of
/// `pool` bytes: an eighth, so the chunk, the rows it is re-attached to and
/// the batches queued beside them fit the pool together. The planner
/// declares it as the node's `retained_limit`; the operator enforces it.
pub fn hydrate_chunk_bytes(pool: u64) -> u64 {
    (pool / 8).max(1)
}

/// The access path of a dependent scan. `HashJoin` needs both: the table
/// holds at most `HASH_JOIN_RATIO` rows per input row (the traversal's output
/// estimate, not the Expand's `frontier_estimate`, which is its input), and
/// the build side's estimated bytes are known and at most
/// `build_bytes_budget`. `None` when either row count is unknown (the model
/// did not decide).
pub fn choose_access_path(
    input_rows: Option<u64>,
    table_rows: Option<u64>,
    build_bytes: Option<u64>,
    build_bytes_budget: u64,
) -> Option<AccessPath> {
    Some(access_path_margin(input_rows?, table_rows?, build_bytes, build_bytes_budget).chosen())
}

/// Both comparisons `choose_access_path` makes, as it computed them:
/// `table_rows` against `row_bound`, the input rows times `HASH_JOIN_RATIO`,
/// and the build side's bytes against the budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct AccessPathMargin {
    pub table_rows: u64,
    pub row_bound: u64,
    pub build_bytes: Option<u64>,
    pub build_bytes_budget: u64,
}

impl AccessPathMargin {
    /// `HashJoin` when the table is within the row bound and the build side
    /// is known to fit the budget.
    pub fn chosen(&self) -> AccessPath {
        let few_rows = self.table_rows <= self.row_bound;
        let fits = self
            .build_bytes
            .is_some_and(|bytes| bytes <= self.build_bytes_budget);
        if few_rows && fits {
            AccessPath::HashJoin
        } else {
            AccessPath::IdLookup
        }
    }
}

pub fn access_path_margin(
    input_rows: u64,
    table_rows: u64,
    build_bytes: Option<u64>,
    build_bytes_budget: u64,
) -> AccessPathMargin {
    AccessPathMargin {
        table_rows,
        row_bound: input_rows.saturating_mul(HASH_JOIN_RATIO),
        build_bytes,
        build_bytes_budget,
    }
}

/// What a `choose_access_path` call that decided read: both row counts
/// known, the build side's bytes unknown or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct AccessCostInputs {
    pub input_rows: u64,
    pub table_rows: u64,
    pub build_bytes: Option<u64>,
    pub build_bytes_budget: u64,
}

/// How a correlated block (`not { … }`, `count { … } > 2`) reaches the
/// inner matches of its outer rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AntiJoinStrategy {
    /// The inner tree runs once over the outer rows, starting from them: work
    /// scales with the outer rows times the correlation binding's fanout.
    #[default]
    Correlated,
    /// The inner tree runs once from its most bounded binding, with no outer
    /// rows, and ends on the correlation binding; the outer rows are kept by
    /// the aggregate of their key's matches. Work scales with the block alone.
    KeySet,
}

impl AntiJoinStrategy {
    /// The serde spelling as a static word.
    pub fn word(self) -> &'static str {
        match self {
            Self::Correlated => "correlated",
            Self::KeySet => "key_set",
        }
    }
}

/// The strategy of a correlated block from the summed row estimates of its two
/// inner trees (`chain_rows`): the key set only when it produces fewer rows.
pub fn choose_anti_join_strategy(correlated_rows: u64, key_set_rows: u64) -> AntiJoinStrategy {
    AntiJoinMargin {
        correlated_rows,
        key_set_rows,
    }
    .chosen()
}

/// The comparison `choose_anti_join_strategy` makes: the summed rows of the
/// block's two inner trees, no constant between them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct AntiJoinMargin {
    pub correlated_rows: u64,
    pub key_set_rows: u64,
}

impl AntiJoinMargin {
    /// `KeySet` only when it produces fewer rows.
    pub fn chosen(&self) -> AntiJoinStrategy {
        if self.key_set_rows < self.correlated_rows {
            AntiJoinStrategy::KeySet
        } else {
            AntiJoinStrategy::Correlated
        }
    }
}

/// Whether the per-hop `key_col IN (...)` scan is served by the BTREE
/// (`Indexed`) or falls back to a full scan (`Degraded`). The planner derives this
/// from pinned index facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexCoverage {
    Indexed,
    Degraded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverageProvenance {
    PinnedIndexFacts,
}

/// Building the in-memory CSR costs more than a bare edge scan: it scans every
/// edge AND allocates + groups the adjacency. This factor expresses that
/// overhead so a one-off degraded single-hop scan can still edge out a full CSR
/// build. The crossover is insensitive to its exact value.
pub const CSR_BUILD_FACTOR: f64 = 1.5;

/// Cardinality inputs for the (pure, IO-free) traversal-mode cost model. Every
/// field is a manifest-resident count or an already-in-hand value; the chooser
/// performs no scans.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExpandCostInputs {
    /// The frontier the decision is made for: the planner's row-count
    /// estimate of the Expand's input (`u64::MAX` when it has none).
    pub frontier_rows: u64,
    /// |E| for the edge type (manifest `entity_count`).
    pub edge_count: u64,
    /// |V_src|, the node count of the keyed endpoint type.
    pub src_node_count: u64,
    /// Effective max hop count for this Expand (`executed_hops`).
    pub effective_max_hops: u32,
    /// Hard ceiling above which the indexed path is never used (resolved
    /// `OMNIGRAPH_EXPAND_INDEXED_MAX_HOPS`).
    pub max_hops_cap: u32,
    /// Hard ceiling above which the indexed path is never used (resolved
    /// `OMNIGRAPH_EXPAND_INDEXED_MAX_FRONTIER`).
    pub max_frontier_cap: u64,
    pub coverage: IndexCoverage,
    pub coverage_provenance: CoverageProvenance,
    /// Whether the query's CSR is already realized (an earlier Expand or bulk
    /// AntiJoin built it), making the CSR path ≈ free.
    pub csr_cached: bool,
    /// Endpoint probes the indexed path issues per hop: 1 for a directed
    /// traversal, 2 for undirected (`Direction::Both` scans BOTH the src-keyed
    /// and dst-keyed orientations).
    pub probe_factor: f64,
}

/// Pure cost-based traversal-mode chooser. Compares an estimate of the indexed
/// path's frontier-relative work against the cost of building (or reusing) the
/// whole-graph CSR, and picks the cheaper.
///
/// Under `Indexed` coverage and a cold CSR the decision reduces to a clean
/// selectivity ratio: indexed wins when `hops * frontier * probe_factor <
/// CSR_BUILD_FACTOR * |V_src|`, i.e. when the frontier is a small fraction of
/// the source vertex set, which is independent of |E|.
pub fn choose_expand_mode(i: &ExpandCostInputs) -> ExpandMode {
    expand_mode_margin(i).chosen()
}

/// The two costs `choose_expand_mode` compares, as it computed them, and
/// whether a hard ceiling (`max_hops_cap`, `max_frontier_cap`) chose CSR
/// before the comparison.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct ExpandModeMargin {
    pub indexed_cost: f64,
    pub csr_cost: f64,
    pub capped: bool,
}

impl ExpandModeMargin {
    /// `IndexedScan` when it is the cheaper of the two and no ceiling applied.
    pub fn chosen(&self) -> ExpandMode {
        if !self.capped && self.indexed_cost < self.csr_cost {
            ExpandMode::IndexedScan
        } else {
            ExpandMode::Csr
        }
    }
}

pub fn expand_mode_margin(i: &ExpandCostInputs) -> ExpandModeMargin {
    let capped = i.effective_max_hops > i.max_hops_cap || i.frontier_rows > i.max_frontier_cap;
    let hops = i.effective_max_hops.max(1) as f64;
    let frontier = i.frontier_rows as f64;
    let edges = i.edge_count as f64;
    let src = i.src_node_count.max(1) as f64;
    let fanout = edges / src;
    let indexed_cost = match i.coverage {
        IndexCoverage::Indexed => hops * frontier * fanout * i.probe_factor,
        IndexCoverage::Degraded => hops * edges * i.probe_factor,
    };
    let csr_cost = if i.csr_cached {
        0.0
    } else {
        CSR_BUILD_FACTOR * edges
    };
    ExpandModeMargin {
        indexed_cost,
        csr_cost,
        capped,
    }
}

impl ExpandCostInputs {
    /// These inputs as the start of a costed `Expand` asks the rule again:
    /// the first frontier the run counted in place of the estimate where it
    /// is smaller, and a CSR the run already holds as cached.
    pub fn at_start(&self, observed_frontier: u64, csr_ready: bool) -> Self {
        Self {
            frontier_rows: self.frontier_rows.min(observed_frontier),
            csr_cached: self.csr_cached || csr_ready,
            ..self.clone()
        }
    }
}

/// Mid-traversal re-decision (issue #533): asked by the engine at the top of
/// every indexed hop after the first with the OBSERVED union frontier, where
/// the plan-time decision only saw an estimate of the initial one.
///
/// Two triggers, either sufficient:
///
/// 1. **The hard frontier ceiling.** The plan enforces it only against the
///    estimate; here it becomes an execution bound.
/// 2. **Remaining-work estimate.** Projects the frontier forward over the
///    remaining hops using the OBSERVED per-hop growth ratio when it exceeds
///    the manifest's average fanout (heavy-tailed graphs blow through the
///    average, and the observed ratio is the only estimator that sees hubs).
///    Each projected frontier saturates at |V_src|. Switch when that estimate
///    exceeds what the CSR path still costs (a build when cold, ~nothing when
///    warm): the switch continues from carried state, so switching pays
///    `csr_cost` once while staying pays the whole estimate.
pub fn should_switch_to_csr(
    observed_frontier: u64,
    prev_frontier: u64,
    remaining_hops: u32,
    csr_ready: bool,
    i: &ExpandCostInputs,
) -> bool {
    switch_margin(
        observed_frontier,
        prev_frontier,
        remaining_hops,
        csr_ready,
        i,
    )
    .switches()
}

/// The two costs `should_switch_to_csr` compares, as it computed them, and
/// whether the frontier ceiling (`max_frontier_cap`) switched before the
/// comparison.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct SwitchMargin {
    pub remaining_cost: f64,
    pub csr_cost: f64,
    pub capped: bool,
}

impl SwitchMargin {
    /// Switch when the ceiling applied, or staying on the indexed path costs
    /// more than the CSR still does.
    pub fn switches(&self) -> bool {
        self.capped || self.remaining_cost > self.csr_cost
    }
}

pub fn switch_margin(
    observed_frontier: u64,
    prev_frontier: u64,
    remaining_hops: u32,
    csr_ready: bool,
    i: &ExpandCostInputs,
) -> SwitchMargin {
    let capped = observed_frontier > i.max_frontier_cap;
    let edges = i.edge_count as f64;
    let src = i.src_node_count.max(1) as f64;
    let fanout = edges / src;
    let observed_growth = if prev_frontier > 0 {
        observed_frontier as f64 / prev_frontier as f64
    } else {
        fanout
    };
    let growth = observed_growth.max(fanout).max(1.0);

    let mut remaining_cost = 0.0;
    let mut frontier = observed_frontier as f64;
    for _ in 0..remaining_hops {
        remaining_cost += frontier * fanout * i.probe_factor;
        frontier = (frontier * growth).min(src);
    }
    let csr_cost = if csr_ready {
        0.0
    } else {
        CSR_BUILD_FACTOR * edges
    };
    SwitchMargin {
        remaining_cost,
        csr_cost,
        capped,
    }
}

/// `switch_margin` as a one-hop `Expand` asks it before walking an input
/// batch: the input rows read so far are the frontier, with no growth
/// observed and the one hop left.
pub fn switch_margin_between_batches(
    observed_rows: u64,
    csr_ready: bool,
    i: &ExpandCostInputs,
) -> SwitchMargin {
    switch_margin(observed_rows, observed_rows, 1, csr_ready, i)
}

/// What an `exists` block with a declared `id_lookup` fallback compares once
/// its inner tree has yielded its distinct `keys`: the access-path rule
/// asked of counted keys in place of an estimated frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct OuterReadMargin {
    pub keys: u64,
    pub table_rows: u64,
    pub hash_join_ratio: u64,
}

impl OuterReadMargin {
    /// Whether the kept rows are fetched by id and the outer table is never
    /// read: the keys times `hash_join_ratio` stay under the table's rows.
    pub fn fetches_by_id(&self) -> bool {
        self.keys.saturating_mul(self.hash_join_ratio) < self.table_rows
    }
}

pub fn outer_read_margin(keys: u64, table_rows: u64) -> OuterReadMargin {
    OuterReadMargin {
        keys,
        table_rows,
        hash_join_ratio: HASH_JOIN_RATIO,
    }
}

/// The hops an `Expand` runs for the cost model: its `max_hops`, or its
/// `min_hops` (at least one) when unbounded. A cross-type expand never asks
/// for more than one: the type checker and the engine's plan validation both
/// refuse it.
pub fn executed_hops(min_hops: u32, max_hops: Option<u32>) -> u32 {
    max_hops.unwrap_or(min_hops.max(1))
}

/// The endpoints of an edge a hop is keyed on: one for a directed traversal,
/// both for an undirected one, which reaches every edge from each of its ends.
fn keyed_endpoints(direction: Direction) -> u64 {
    match direction {
        Direction::Out | Direction::In => 1,
        Direction::Both => 2,
    }
}

/// Per-hop probe multiplier for the indexed path: one scan for a directed
/// traversal and two for an undirected one.
pub fn direction_probe_factor(direction: Direction) -> f64 {
    keyed_endpoints(direction) as f64
}

/// One equality on a property whose distinct count the source does not hold
/// keeps one row in this many: Kùzu's fallback for the same case (PostgreSQL
/// keeps one in 200, Selinger one in 10). Two such equalities on a table of
/// 10,000 rows estimate one row.
pub const EQUALITY_SELECTIVITY_DIVISOR: u64 = 100;

/// The rows one query scan reads: the node type's row count, or at most one
/// row per value when the pushed filter holds every `@key` column, or one
/// unique property, of the scan's binding to a bounded number of values: one
/// for `=` with a literal or a parameter, the element count for membership in
/// a list, at least one (an empty list prices as one value, not as no row;
/// the rows it keeps are none). A bounded property that is neither (a key column counts as neither
/// while the filter leaves another key column free) keeps `values` rows per
/// `distinct_count` of the property, or per `EQUALITY_SELECTIVITY_DIVISOR`
/// when the source holds none; such bounds multiply as independent, and the
/// estimate stays at least one row of a non-empty table. Any other pushed
/// filter leaves the row count as it is. `None` when the source holds no row
/// count for the type.
pub fn scan_row_estimate(spec: &ScanSpec, source: &dyn PlanSource) -> Option<u64> {
    scan_estimate(spec, source).map(|(rows, _)| rows)
}

/// `scan_row_estimate` with the rule that made it: the table's rows, the
/// whole-key and unique bounds that capped them, and the selectivity factor of
/// every other bounded property.
pub fn scan_estimate(spec: &ScanSpec, source: &dyn PlanSource) -> Option<(u64, EstimateRule)> {
    let node_type = source.node_type(spec.table.node_type_name()?).ok()?;
    let rows = node_type.row_count?;
    let binding = spec.binding.as_deref()?;
    let filters = spec
        .filter
        .as_ref()
        .map(|predicate| predicate.gq_filters())
        .unwrap_or_default();
    let bounded: Vec<(&str, u64)> = filters
        .iter()
        .filter_map(|filter| bounded_property(filter, binding, source))
        .collect();
    let values_of = |property: &str| {
        bounded
            .iter()
            .filter(|(name, _)| *name == property)
            .map(|(_, values)| *values)
            .min()
    };
    let whole_key = node_type
        .key
        .iter()
        .map(|key| values_of(key))
        .try_fold(1u64, |rows, values| Some(rows.saturating_mul(values?)))
        .filter(|_| !node_type.key.is_empty());
    let unique = bounded
        .iter()
        .filter(|(property, _)| source.is_unique_property(&spec.table.type_key, property))
        .map(|(_, values)| *values)
        .min();
    let cap = whole_key
        .into_iter()
        .chain(unique)
        .min()
        .map_or(rows, |bound| rows.min(bound));
    let keyed = |property: &str| {
        (whole_key.is_some() && node_type.key.iter().any(|key| key == property))
            || source.is_unique_property(&spec.table.type_key, property)
    };
    let mut plain: Vec<(&str, u64)> = Vec::new();
    for (property, values) in &bounded {
        if keyed(property) {
            continue;
        }
        match plain.iter_mut().find(|(name, _)| name == property) {
            Some((_, kept)) => *kept = (*kept).min(*values),
            None => plain.push((property, *values)),
        }
    }
    let factors: Vec<SelectivityFactor> = if cap == 0 {
        Vec::new()
    } else {
        plain
            .iter()
            .map(|(property, values)| {
                let known = source.distinct_count(&spec.table.type_key, property);
                SelectivityFactor {
                    property: property.to_string(),
                    values: *values,
                    distinct: known.unwrap_or(EQUALITY_SELECTIVITY_DIVISOR).max(1),
                    defaulted: known.is_none(),
                }
            })
            .collect()
    };
    let selectivity = factors.iter().fold(1.0_f64, |product, factor| {
        product * (factor.values as f64 / factor.distinct as f64).min(1.0)
    });
    let estimated = if factors.is_empty() {
        cap
    } else {
        ((cap as f64 * selectivity).ceil() as u64).clamp(1, cap)
    };
    let rule = EstimateRule::Scan {
        table_rows: rows,
        key_bound: whole_key,
        unique_bound: unique,
        factors,
        unbounded_filters: (filters.len() - bounded.len()) as u64,
    };
    Some((estimated, rule))
}

/// The property of `binding` a conjunct holds to a bounded number of values,
/// with that number, at least one. Only a comparison root is inspected: an
/// `or`, a `not` or a null test gives no estimate and the row count stands.
fn bounded_property<'a>(
    filter: &'a IRExpr,
    binding: &str,
    source: &dyn PlanSource,
) -> Option<(&'a str, u64)> {
    let (left, op, right) = filter.comparison_parts()?;
    fn constant(expr: &IRExpr) -> bool {
        omnigraph_compiler::stack::deep(|| match expr {
            IRExpr::Literal(_, _) | IRExpr::Param(_, _) => true,
            IRExpr::Cast { expr, .. } => constant(expr),
            _ => false,
        })
    }
    fn list_len(expr: &IRExpr, source: &dyn PlanSource) -> Option<usize> {
        omnigraph_compiler::stack::deep(|| match expr {
            IRExpr::Literal(Literal::List(items), _) => Some(items.len()),
            IRExpr::Param(name, _) => source.list_parameter_len(name),
            IRExpr::Cast { expr, .. } => list_len(expr, source),
            _ => None,
        })
    }
    let of_binding = |expr: &'a IRExpr| match expr {
        IRExpr::PropAccess {
            variable,
            property,
            ty: _,
        } if variable == binding => Some(property.as_str()),
        _ => None,
    };
    match op {
        CompOp::Eq if constant(right) => Some((of_binding(left)?, 1)),
        CompOp::Eq if constant(left) => Some((of_binding(right)?, 1)),
        CompOp::Contains => {
            let members = list_len(left, source)?;
            Some((of_binding(right)?, members.max(1) as u64))
        }
        _ => None,
    }
}

/// The cardinality estimate of one logical node from the node types' row
/// counts and the edge statistics the source holds: an `Expand` multiplies
/// its input by the edge type's average fanout per hop, an undirected hop
/// counting every edge at both of its ends, and saturates at the larger of
/// the destination type's row count and the edges its sources hold (distinct
/// inputs emit at most one row per edge, and an input of more rows than the
/// source type repeats its sources, each repeat emitting those edges again;
/// a many-to-one hop keeps its input's rows, which are not distinct
/// destinations), so a hub can exceed it, and at its input's rows times the
/// destination count (one input reaches at most every destination, however
/// many hops it takes); a dependent scan keeps its input's rows scaled by its
/// own bound (`dependent_scan_rows`). `None` where the source holds no
/// statistic for a node the estimate depends on.
pub fn estimate_rows(plan: &LogicalPlan, node: LogicalId, source: &dyn PlanSource) -> Option<u64> {
    Estimator::new(plan, source).rows(node)
}

/// How much a row estimate claims: a count the manifest holds (`Exact`), a
/// bound the rows never exceed (`AtMost`), or a number a rule derived from
/// statistics (`Estimate`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EstimateKind {
    Exact,
    AtMost,
    Estimate,
}

/// One factor of a scan's selectivity product: the property a pushed filter
/// holds to `values` values, the distinct count those values are divided by,
/// and whether that count is `EQUALITY_SELECTIVITY_DIVISOR` because the
/// source holds none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectivityFactor {
    pub property: String,
    pub values: u64,
    pub distinct: u64,
    pub defaulted: bool,
}

/// The rule that made a row estimate and the numbers it read: one variant per
/// arm of the estimator, its fields the arm's own inputs, so a reader redoes
/// the number from the record alone (an `Expand`'s `fanout` and `ceiling` also
/// read the hop's direction, which is on the node). Printed as `rule` and
/// `inputs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "rule", content = "inputs", rename_all = "snake_case")]
pub enum EstimateRule {
    /// A table scan: the manifest row count, capped by a whole-key or unique
    /// bound, scaled by the other bounded properties' factors;
    /// `unbounded_filters` counts the pushed conjuncts none of them reads.
    Scan {
        table_rows: u64,
        key_bound: Option<u64>,
        unique_bound: Option<u64>,
        factors: Vec<SelectivityFactor>,
        unbounded_filters: u64,
    },
    /// A dependent scan: its input scaled by its own bound over the table's
    /// rows (`dependent_scan_rows`).
    DependentFraction {
        input_rows: u64,
        bound: u64,
        table_rows: u64,
    },
    /// An `Expand`: the input times `fanout` per hop, the edges a source holds
    /// (both ends of each on an undirected hop), each hop saturating at the
    /// ceiling.
    Fanout {
        input_rows: u64,
        edge_count: u64,
        src_node_count: u64,
        dst_node_count: u64,
        fanout: u64,
        hops: u32,
        ceiling: u64,
    },
    /// A node that keeps its input's estimate. When `narrows` is true,
    /// an exact input count becomes an upper bound.
    PassThrough {
        input_rows: u64,
        input_kind: EstimateKind,
        narrows: bool,
    },
    /// A `limit` or a page: the input capped at `cap` rows.
    LimitCap {
        input_rows: u64,
        input_kind: EstimateKind,
        cap: u64,
    },
    /// A nearest ranking: the input capped at `k` when the query sets one.
    NearestK {
        input_rows: u64,
        input_kind: EstimateKind,
        k: Option<u64>,
    },
    /// Total input rows of a bag union or the candidate arms of a fusion.
    InputSum {
        inputs: Vec<(u64, EstimateKind)>,
        deduplicate: bool,
    },
    /// A join: the product of its two sides.
    JoinProduct { left_rows: u64, right_rows: u64 },
    /// A correlated block's outer reference: the rows of the block's input.
    OuterRows { rows: u64 },
    /// A node that emits a fixed number of rows: a metadata count, a fragment
    /// write.
    Constant { rows: u64 },
    /// A CSV source: the bound its bytes give, every field at least one byte
    /// and a delimiter between fields (`CsvSourceSpec::estimate_rows`).
    SourceBound { source_bytes: u64 },
    /// A staged delta: its rows, already in memory.
    DeltaRows { rows: u64 },
}

impl EstimateRule {
    /// The kind of the number this rule made, decided by the rule: a manifest
    /// count or a delta is exact, a bound, an unread filter or a cap that
    /// applied is at most, a product, a fraction or a fanout is an estimate,
    /// and a pass-through keeps its input's kind unless it narrows an exact
    /// input.
    pub fn kind(&self) -> EstimateKind {
        match self {
            Self::Scan {
                key_bound,
                unique_bound,
                factors,
                unbounded_filters,
                ..
            } => {
                if !factors.is_empty() {
                    EstimateKind::Estimate
                } else if key_bound.is_some() || unique_bound.is_some() || *unbounded_filters > 0 {
                    EstimateKind::AtMost
                } else {
                    EstimateKind::Exact
                }
            }
            Self::InputSum {
                inputs,
                deduplicate,
            } => {
                if inputs
                    .iter()
                    .any(|(_, kind)| *kind == EstimateKind::Estimate)
                {
                    EstimateKind::Estimate
                } else if *deduplicate
                    || inputs.iter().any(|(_, kind)| *kind == EstimateKind::AtMost)
                {
                    EstimateKind::AtMost
                } else {
                    EstimateKind::Exact
                }
            }
            Self::DependentFraction { .. }
            | Self::Fanout { .. }
            | Self::JoinProduct { .. }
            | Self::OuterRows { .. } => EstimateKind::Estimate,
            Self::PassThrough {
                input_kind,
                narrows,
                ..
            } => {
                if *narrows && *input_kind == EstimateKind::Exact {
                    EstimateKind::AtMost
                } else {
                    *input_kind
                }
            }
            Self::LimitCap {
                input_rows,
                input_kind,
                cap,
            } => {
                if cap < input_rows {
                    EstimateKind::AtMost
                } else {
                    *input_kind
                }
            }
            Self::NearestK {
                input_rows,
                input_kind,
                k,
            } => match k {
                Some(k) if k < input_rows => EstimateKind::AtMost,
                _ => *input_kind,
            },
            Self::Constant { .. } | Self::DeltaRows { .. } => EstimateKind::Exact,
            Self::SourceBound { .. } => EstimateKind::AtMost,
        }
    }
}

/// The estimate of one logical node: the rows and the rule that made them;
/// the kind is the rule's. Printed as `rows`, `kind`, `rule` and `inputs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EstimateRecord {
    pub rows: u64,
    pub rule: EstimateRule,
}

impl EstimateRecord {
    pub fn kind(&self) -> EstimateKind {
        self.rule.kind()
    }

    /// The record of a node that sends every row of the node this record
    /// estimates and no other: a `PassThrough` of these rows, their kind kept.
    pub(crate) fn kept(&self) -> Self {
        Self {
            rows: self.rows,
            rule: EstimateRule::PassThrough {
                input_rows: self.rows,
                input_kind: self.kind(),
                narrows: false,
            },
        }
    }
}

impl<'de> Deserialize<'de> for EstimateRecord {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Printed {
            rows: u64,
            #[serde(default)]
            #[allow(dead_code)]
            kind: Option<EstimateKind>,
            #[serde(flatten)]
            rule: EstimateRule,
        }
        let printed = Printed::deserialize(deserializer)?;
        Ok(Self {
            rows: printed.rows,
            rule: printed.rule,
        })
    }
}

impl Serialize for EstimateRecord {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Printed<'a> {
            rows: u64,
            kind: EstimateKind,
            #[serde(flatten)]
            rule: &'a EstimateRule,
        }
        Printed {
            rows: self.rows,
            kind: self.kind(),
            rule: &self.rule,
        }
        .serialize(serializer)
    }
}

/// The row estimator of one logical plan: every node's estimate is made once
/// and kept as an `EstimateRecord`, keyed by the node and the outer rows it
/// was asked under, since a correlated block's chain is estimated under each
/// outer row count it is costed for (`chain_rows`). The optimizer holds one
/// estimator per plan so every decision reads the record explain prints, but
/// for the rules inside a correlated block: they ask with no outer rows, and
/// its nodes print the records made under the block's.
pub struct Estimator<'a> {
    plan: &'a LogicalPlan,
    source: &'a dyn PlanSource,
    records: HashMap<(LogicalId, Option<u64>), Option<EstimateRecord>>,
}

impl<'a> Estimator<'a> {
    pub fn new(plan: &'a LogicalPlan, source: &'a dyn PlanSource) -> Self {
        Self {
            plan,
            source,
            records: HashMap::new(),
        }
    }

    /// The rows of `node` outside any correlated block.
    pub fn rows(&mut self, node: LogicalId) -> Option<u64> {
        self.rows_under(node, None)
    }

    /// The record of `node` outside any correlated block.
    pub fn record(&mut self, node: LogicalId) -> Option<&EstimateRecord> {
        self.record_under(node, None)
    }

    /// The rows of `node` with `outer_rows` as the rows of an
    /// `OuterReference` below it.
    pub fn rows_under(&mut self, node: LogicalId, outer_rows: Option<u64>) -> Option<u64> {
        self.record_under(node, outer_rows)
            .map(|record| record.rows)
    }

    /// The record of `node` with `outer_rows` as the rows of an
    /// `OuterReference` below it, made on the first call and kept.
    pub fn record_under(
        &mut self,
        node: LogicalId,
        outer_rows: Option<u64>,
    ) -> Option<&EstimateRecord> {
        let key = (node, outer_rows);
        if !self.records.contains_key(&key) {
            let record = self.estimate(node, outer_rows);
            self.records.insert(key, record);
        }
        self.records.get(&key).and_then(Option::as_ref)
    }

    /// The record `node` was given outside any correlated block, when one has
    /// been made.
    pub fn recorded(&self, node: LogicalId) -> Option<&EstimateRecord> {
        self.records.get(&(node, None)).and_then(Option::as_ref)
    }

    fn estimate(&mut self, node: LogicalId, outer_rows: Option<u64>) -> Option<EstimateRecord> {
        let plan = self.plan;
        let source = self.source;
        let input_of = |estimator: &mut Self, input: LogicalId| {
            let record = estimator.record_under(input, outer_rows)?;
            Some((record.rows, record.kind()))
        };
        let input_sum = |inputs: Vec<(u64, EstimateKind)>, deduplicate| {
            let rows = inputs
                .iter()
                .fold(0u64, |total, (n, _)| total.saturating_add(*n));
            (
                rows,
                EstimateRule::InputSum {
                    inputs,
                    deduplicate,
                },
            )
        };
        let (rows, rule) = match plan.node(node)? {
            LogicalNode::TableScan { input, spec } => {
                let (bound, scan) = scan_estimate(spec, source)?;
                match input {
                    Some(input) => {
                        let (input_rows, _) = input_of(self, *input)?;
                        let table_rows = source
                            .node_type(spec.table.node_type_name()?)
                            .ok()?
                            .row_count?;
                        (
                            dependent_scan_rows(input_rows, bound, table_rows),
                            EstimateRule::DependentFraction {
                                input_rows,
                                bound,
                                table_rows,
                            },
                        )
                    }
                    None => (bound, scan),
                }
            }
            LogicalNode::Unit
            | LogicalNode::MetadataCount { .. }
            | LogicalNode::FragmentWrite { .. } => (1, EstimateRule::Constant { rows: 1 }),
            LogicalNode::Expand {
                input,
                edges,
                min_hops,
                max_hops,
                ..
            } => {
                let (input_rows, _) = input_of(self, *input)?;
                let member = edges.named()?;
                let stats = source.expand_statistics(&member.edge_type, member.direction)?;
                let sources = stats.src_node_count.max(1);
                let edge_ends = stats
                    .edge_count
                    .saturating_mul(keyed_endpoints(member.direction));
                let fanout = edge_ends.div_ceil(sources).max(1);
                let hops = executed_hops(*min_hops, *max_hops);
                let rows_per_source = input_rows.div_ceil(sources).max(1);
                let ceiling = stats
                    .dst_node_count
                    .max(edge_ends.saturating_mul(rows_per_source))
                    .min(input_rows.saturating_mul(stats.dst_node_count));
                let mut rows = input_rows;
                for _ in 0..hops.max(1) {
                    let next = rows.saturating_mul(fanout).min(ceiling);
                    if next == rows {
                        break;
                    }
                    rows = next;
                }
                (
                    rows,
                    EstimateRule::Fanout {
                        input_rows,
                        edge_count: stats.edge_count,
                        src_node_count: stats.src_node_count,
                        dst_node_count: stats.dst_node_count,
                        fanout,
                        hops,
                        ceiling,
                    },
                )
            }
            LogicalNode::Filter { input, .. }
            | LogicalNode::RowDiff { input, .. }
            | LogicalNode::TargetCut { input, .. }
            | LogicalNode::Score { input, .. }
            | LogicalNode::AntiJoin { input, .. }
            | LogicalNode::Aggregate { input, .. } => {
                let (input_rows, input_kind) = input_of(self, *input)?;
                (
                    input_rows,
                    EstimateRule::PassThrough {
                        input_rows,
                        input_kind,
                        narrows: true,
                    },
                )
            }
            LogicalNode::Projection { input, .. }
            | LogicalNode::Sort { input, .. }
            | LogicalNode::Ordered { input, .. }
            | LogicalNode::Let { input, .. }
            | LogicalNode::Validate { input, .. } => {
                let (input_rows, input_kind) = input_of(self, *input)?;
                (
                    input_rows,
                    EstimateRule::PassThrough {
                        input_rows,
                        input_kind,
                        narrows: false,
                    },
                )
            }
            LogicalNode::Limit { input, rows, .. } | LogicalNode::Page { input, rows, .. } => {
                let (input_rows, input_kind) = input_of(self, *input)?;
                let cap = *rows as u64;
                (
                    input_rows.min(cap),
                    EstimateRule::LimitCap {
                        input_rows,
                        input_kind,
                        cap,
                    },
                )
            }
            LogicalNode::Nearest { input, k, .. } => {
                let (input_rows, input_kind) = input_of(self, *input)?;
                (
                    k.map_or(input_rows, |k| k.min(input_rows)),
                    EstimateRule::NearestK {
                        input_rows,
                        input_kind,
                        k: *k,
                    },
                )
            }
            LogicalNode::Join { left, right, .. } | LogicalNode::CrossJoin { left, right } => {
                let (left_rows, _) = input_of(self, *left)?;
                let (right_rows, _) = input_of(self, *right)?;
                (
                    left_rows.saturating_mul(right_rows),
                    EstimateRule::JoinProduct {
                        left_rows,
                        right_rows,
                    },
                )
            }
            LogicalNode::OuterReference { .. } => {
                let rows = outer_rows?;
                (rows, EstimateRule::OuterRows { rows })
            }
            LogicalNode::Correlate { .. } | LogicalNode::MergeClassify { .. } => return None,
            LogicalNode::OptionalJoin { input, .. } => {
                // Multiple matches can expand an outer row, so this is only a heuristic.
                let (rows, _) = input_of(self, *input)?;
                (rows, EstimateRule::OuterRows { rows })
            }
            LogicalNode::Union { left, right, .. } => {
                input_sum(vec![input_of(self, *left)?, input_of(self, *right)?], false)
            }
            LogicalNode::Fuse { arms, .. } => input_sum(
                arms.iter()
                    .map(|arm| input_of(self, arm.input))
                    .collect::<Option<Vec<_>>>()?,
                true,
            ),
            LogicalNode::CsvSource { spec } => (
                spec.estimated_rows,
                EstimateRule::SourceBound {
                    source_bytes: spec.source_bytes,
                },
            ),
            LogicalNode::DeltaSource { spec } => {
                (spec.rows, EstimateRule::DeltaRows { rows: spec.rows })
            }
        };
        Some(EstimateRecord { rows, rule })
    }
}

/// The rows a dependent scan keeps of `input_rows`: each input row keeps its
/// destination row when the scan's own bound (`bound` rows of `table_rows`)
/// admits it, so the input scaled by that fraction, at least one row of a
/// non-empty input and never more than the input.
pub fn dependent_scan_rows(input_rows: u64, bound: u64, table_rows: u64) -> u64 {
    if input_rows == 0 || table_rows == 0 {
        return 0;
    }
    let kept = (input_rows as f64 * bound as f64 / table_rows as f64).ceil() as u64;
    kept.clamp(1, input_rows)
}

/// The rows a correlated block's single-input chain produces, summed from
/// `top` down to its leaf: the `OuterReference` leaf counts `outer_rows`, a
/// key-set tree's root scan its own estimate. The anti-join cost measure:
/// every row a chain node emits is a row the next node reads. `None` when a
/// node has another shape or any estimate is unknown.
pub fn chain_rows(
    plan: &LogicalPlan,
    top: LogicalId,
    source: &dyn PlanSource,
    outer_rows: Option<u64>,
) -> Option<u64> {
    Estimator::new(plan, source).chain_rows(top, outer_rows)
}

impl Estimator<'_> {
    /// The plan this estimator reads.
    pub fn plan(&self) -> &LogicalPlan {
        self.plan
    }

    /// `chain_rows` over this estimator's records: the sum from `top` down
    /// the single-input chain to its `OuterReference` leaf under `outer_rows`.
    pub fn chain_rows(&mut self, top: LogicalId, outer_rows: Option<u64>) -> Option<u64> {
        let plan = self.plan;
        let mut total = 0u64;
        let mut node = Some(top);
        while let Some(id) = node {
            total = total.saturating_add(self.rows_under(id, outer_rows)?);
            node = match plan.node(id)? {
                LogicalNode::TableScan { input, .. } => *input,
                LogicalNode::Expand { input, .. } | LogicalNode::Filter { input, .. } => {
                    Some(*input)
                }
                LogicalNode::OuterReference { .. } => None,
                _ => return None,
            };
        }
        Some(total)
    }
}

/// Keys per uniqueness probe chunk. Endpoint probes use one filtered scan
/// carrying the whole endpoint set, without this chunking.
pub const PROBE_CHUNK_KEYS: u64 = 8_192;

/// Source bytes per parser partition: a smaller file stays one partition,
/// so the parallel source never splits what one reader finishes first.
pub const SOURCE_PARTITION_BYTES: u64 = 8 * 1024 * 1024;

/// How a load validation reads the committed image it judges the delta
/// against: nothing (the delta alone decides), a filtered probe per key
/// chunk, or one projected scan matched in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValidateAccess {
    Delta,
    Probe,
    Scan,
}

impl ValidateAccess {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Delta => "delta",
            Self::Probe => "probe",
            Self::Scan => "scan",
        }
    }
}

/// Whether a load validation finds the ids an overwrite removes, committed
/// ids absent from the delta: one projected scan of the committed id column,
/// or none, when no planned check consumes them. An empty committed table
/// removes nothing, so its retained-edge checks are not planned and the scan
/// is not either. No other load mode removes ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValidateRemoval {
    #[default]
    Scan,
    None,
}

impl ValidateRemoval {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scan => "scan",
            Self::None => "none",
        }
    }
}

/// Where an edge load's endpoint checks probe the committed node ids: on the
/// parse partitions as the delta arrives (`Swept`), when both endpoint checks
/// read their committed set whole (`Scan`) and both node types carry one
/// integer `@key`, so the sets load beside the parse and each partition keeps
/// its earliest miss; or after the drain on one thread (`Judged`), the route a
/// `Probe` needs, since it reads `id IN (delta values)`, and the route a text
/// key set keeps, since the delta values bound it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointProbe {
    Swept,
    Judged,
}

impl EndpointProbe {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Swept => "swept",
            Self::Judged => "judged",
        }
    }
}

/// Usable BTREE coverage of a validation's filter columns. Fragment counts
/// cannot estimate row work for partially covered tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ValidateIndexCoverage {
    Absent,
    Full,
    Partial,
}

/// Accepted row counts and usable BTREE coverage for a validation's filter columns.
#[derive(Debug, Clone, Copy)]
pub struct ValidateCostInputs {
    pub input_rows: Option<u64>,
    pub consulted_rows: Option<u64>,
    pub index_coverage: ValidateIndexCoverage,
}

/// Rows one BTREE page holds: Lance's `DEFAULT_BTREE_BATCH_SIZE`
/// (`lance-index` `scalar/btree.rs`, pinned by a surface guard). An index
/// lookup reads whole pages, so keys scattered through a table cost a page
/// each until the pages are all read.
pub const BTREE_PAGE_ROWS: u64 = 4_096;

/// Estimated row work of finding `input` keys among `table` rows: the probe
/// builds its key list, one entry per input row, then an indexed lookup pays
/// `rows_per_key` rows for each key and an unindexed one reads the table once
/// per call; the scan reads the table once. The one price every
/// committed-key lookup shares: a load validation's probe
/// (`HASH_JOIN_RATIO` rows per key, its dependent-scan factor), and a keyed
/// upsert's choice between the id index and the full-table join
/// (`BTREE_PAGE_ROWS` rows per key, the page read measured on object storage).
pub fn lookup_costs(
    input: u64,
    table: u64,
    coverage: ValidateIndexCoverage,
    calls: u64,
    rows_per_key: u64,
) -> (u64, u64) {
    let lookup = if coverage != ValidateIndexCoverage::Absent {
        input.saturating_mul(rows_per_key)
    } else {
        table.saturating_mul(calls).saturating_add(input)
    };
    (lookup.saturating_add(input), table.saturating_add(input))
}

/// How a keyed upsert of rows that are partly new and partly present finds
/// its present ids: through the id BTREE, or by joining against the id
/// column of the whole table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyedMergeRoute {
    Indexed,
    Join,
}

/// The cheaper route under [`lookup_costs`] with the BTREE covering the
/// table (the caller admits only a bounded uncovered tail). Keys of unknown
/// spread each read a page, so the index wins while the batch's keys times
/// `BTREE_PAGE_ROWS` stay below the table's rows; a tie keeps the join.
pub fn choose_keyed_merge_route(input_rows: u64, table_rows: u64) -> KeyedMergeRoute {
    let (probe, scan) = lookup_costs(
        input_rows,
        table_rows,
        ValidateIndexCoverage::Full,
        1,
        BTREE_PAGE_ROWS,
    );
    if probe < scan {
        KeyedMergeRoute::Indexed
    } else {
        KeyedMergeRoute::Join
    }
}

impl ValidateCostInputs {
    /// Estimated row work: probe, scan and filtered-scan calls. A probe first
    /// builds its key list, one entry per input row, then an indexed lookup
    /// pays the dependent-scan per-row factor and an unindexed one reads the
    /// table once per call. Partial coverage is costed as a full index: the
    /// filtered read serves the covered fragments through the index and scans
    /// the rest, at most one table read more than the estimate, so the probe
    /// is kept only while its key list is small against the table.
    pub fn costs(self, check: &ValidateCheck) -> Option<(u64, u64, u64)> {
        let (input, table) = (self.input_rows?, self.consulted_rows?);
        let calls = if matches!(check, ValidateCheck::Unique { .. }) {
            input.div_ceil(PROBE_CHUNK_KEYS)
        } else {
            u64::from(input > 0)
        };
        let (probe, scan) = lookup_costs(input, table, self.index_coverage, calls, HASH_JOIN_RATIO);
        Some((probe, scan, calls))
    }
}

/// Pick the cheaper supported access. Ties and unknown statistics retain
/// Probe; cardinality checks only implement Probe, apart from an
/// overwrite's cardinality scan under a minimum, which the optimizer chooses
/// before costing. A retained-edge check is planned as Probe, but the engine
/// chooses its read per edge fragment at run time
/// (`validate::RemovalEdgeReads`): it probes the fragments a BTREE on each
/// probed endpoint covers and reads the others once, whole, matched in
/// memory. The plan cannot choose for it, because the removed ids are known
/// only when the overwrite runs.
pub fn choose_validate_access(check: &ValidateCheck, inputs: ValidateCostInputs) -> ValidateAccess {
    if matches!(
        check,
        ValidateCheck::RetainedEdges { .. }
            | ValidateCheck::Cardinality { .. }
            | ValidateCheck::SourceCardinality { .. }
    ) {
        return ValidateAccess::Probe;
    }
    match inputs.costs(check) {
        Some((probe, scan, _)) if scan < probe => ValidateAccess::Scan,
        _ => ValidateAccess::Probe,
    }
}

/// The access of a committed lookup when the write keeps the consulted table
/// (append, replace, upsert): `Probe` only under full BTREE coverage, where the index
/// answers the key list and no fragment reads a filter. Lance hands an
/// unindexed or partly covered table one copy of the whole key list per
/// uncovered fragment, and its probe reads the id column whole anyway, so
/// every other coverage scans. Cardinality checks only implement `Probe`;
/// a retained-edge check is planned as `Probe` and split by coverage at run
/// time (see [`choose_validate_access`]).
pub fn coverage_validate_access(
    check: &ValidateCheck,
    coverage: ValidateIndexCoverage,
) -> ValidateAccess {
    if matches!(
        check,
        ValidateCheck::RetainedEdges { .. }
            | ValidateCheck::Cardinality { .. }
            | ValidateCheck::SourceCardinality { .. }
    ) || coverage == ValidateIndexCoverage::Full
    {
        ValidateAccess::Probe
    } else {
        ValidateAccess::Scan
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_costs_distinguish_endpoint_and_unique_probe_calls() {
        use omnigraph_compiler::ir::{Endpoint, UniqueRole};
        let endpoint = ValidateCheck::EdgeRi {
            endpoint: Endpoint::From,
            node_type: "Person".into(),
        };
        let unique = ValidateCheck::Unique {
            role: UniqueRole::Unique,
            columns: vec!["email".into()],
        };
        let inputs = ValidateCostInputs {
            input_rows: Some(8193),
            consulted_rows: Some(1_000_000),
            index_coverage: ValidateIndexCoverage::Absent,
        };
        assert_eq!(inputs.costs(&endpoint), Some((1_016_386, 1_008_193, 1)));
        assert_eq!(inputs.costs(&unique), Some((2_016_386, 1_008_193, 2)));
        assert_eq!(
            choose_validate_access(&endpoint, inputs),
            ValidateAccess::Scan
        );
        let indexed = ValidateCostInputs {
            index_coverage: ValidateIndexCoverage::Full,
            consulted_rows: Some(1024),
            input_rows: Some(2),
        };
        assert_eq!(indexed.costs(&endpoint), Some((34, 1026, 1)));
        assert_eq!(
            choose_validate_access(&endpoint, indexed),
            ValidateAccess::Probe
        );
        assert_eq!(
            choose_validate_access(&unique, inputs),
            ValidateAccess::Scan
        );
        let partial = ValidateCostInputs {
            index_coverage: ValidateIndexCoverage::Partial,
            ..inputs
        };
        assert_eq!(partial.costs(&endpoint), Some((139_281, 1_008_193, 1)));
        assert_eq!(partial.costs(&unique), Some((139_281, 1_008_193, 2)));
        assert_eq!(
            choose_validate_access(&endpoint, partial),
            ValidateAccess::Probe
        );
        let partial_large = ValidateCostInputs {
            input_rows: Some(200),
            consulted_rows: Some(65),
            index_coverage: ValidateIndexCoverage::Partial,
        };
        assert_eq!(partial_large.costs(&endpoint), Some((3_400, 265, 1)));
        assert_eq!(
            choose_validate_access(&endpoint, partial_large),
            ValidateAccess::Scan
        );
        let unknown = ValidateCostInputs {
            input_rows: None,
            ..inputs
        };
        assert_eq!(
            choose_validate_access(&endpoint, unknown),
            ValidateAccess::Probe
        );
        let empty = ValidateCostInputs {
            input_rows: Some(0),
            ..inputs
        };
        assert_eq!(
            choose_validate_access(&unique, empty),
            ValidateAccess::Probe
        );
    }

    /// Cases as data: (rows in the batch, rows in the table, route). The
    /// crossover is `input * BTREE_PAGE_ROWS < table`, so a batch of 8,192
    /// keys takes the index once the table passes 33,554,432 rows, and a
    /// batch of 256 once it passes 1,048,576.
    #[test]
    fn keyed_merge_route_prices_per_key_lookups_against_the_id_scan() {
        use KeyedMergeRoute::{Indexed, Join};
        for (input, table, expected) in [
            (1, 0, Join),
            (1, 4_096, Join),
            (1, 4_097, Indexed),
            (2, 8_192, Join),
            (2, 8_193, Indexed),
            (256, 1_048_576, Join),
            (256, 1_048_577, Indexed),
            (256, 10_000_000, Indexed),
            (100, 1_000_000, Indexed),
            (8_192, 1_000_000, Join),
            (8_192, 10_000_000, Join),
            (8_192, 33_554_432, Join),
            (8_192, 33_554_433, Indexed),
            (0, 0, Join),
            (u64::MAX, u64::MAX, Join),
        ] {
            assert_eq!(
                choose_keyed_merge_route(input, table),
                expected,
                "{input} keys over {table} rows"
            );
        }
    }

    #[test]
    fn kept_table_lookups_probe_only_under_full_coverage() {
        use omnigraph_compiler::ir::{Endpoint, UniqueRole};
        let endpoint = ValidateCheck::EdgeRi {
            endpoint: Endpoint::To,
            node_type: "Person".into(),
        };
        let unique = ValidateCheck::Unique {
            role: UniqueRole::Unique,
            columns: vec!["email".into()],
        };
        let cardinality = ValidateCheck::Cardinality {
            endpoint: Endpoint::From,
            node_type: "Person".into(),
            min: 0,
            max: Some(2),
        };
        for check in [&endpoint, &unique] {
            assert_eq!(
                coverage_validate_access(check, ValidateIndexCoverage::Full),
                ValidateAccess::Probe
            );
            assert_eq!(
                coverage_validate_access(check, ValidateIndexCoverage::Partial),
                ValidateAccess::Scan
            );
            assert_eq!(
                coverage_validate_access(check, ValidateIndexCoverage::Absent),
                ValidateAccess::Scan
            );
        }
        assert_eq!(
            coverage_validate_access(&cardinality, ValidateIndexCoverage::Absent),
            ValidateAccess::Probe
        );
    }

    /// Cost inputs with generous hard caps, so the cost comparison (not a
    /// ceiling) is what an assertion exercises unless it sets one on purpose.
    fn inputs(
        frontier_rows: u64,
        edge_count: u64,
        src_node_count: u64,
        effective_max_hops: u32,
        coverage: IndexCoverage,
    ) -> ExpandCostInputs {
        ExpandCostInputs {
            frontier_rows,
            edge_count,
            src_node_count,
            effective_max_hops,
            max_hops_cap: 6,
            max_frontier_cap: 1024,
            coverage,
            coverage_provenance: CoverageProvenance::PinnedIndexFacts,
            csr_cached: false,
            probe_factor: 1.0,
        }
    }

    /// `hops * frontier < CSR_BUILD_FACTOR * |V_src|` keeps the indexed path:
    /// 1 hop over |V_src| 100 and |E| 1,000, a frontier of 100 costs 1,000
    /// (< 1,500), a frontier of 160 costs 1,600 and flips to CSR.
    #[test]
    fn crossover_indexed_below_csr_above_caps_force_csr_warm_csr_always_wins() {
        assert_eq!(
            choose_expand_mode(&inputs(100, 1_000, 100, 1, IndexCoverage::Indexed)),
            ExpandMode::IndexedScan
        );
        assert_eq!(
            choose_expand_mode(&inputs(160, 1_000, 100, 1, IndexCoverage::Indexed)),
            ExpandMode::Csr
        );
        assert_eq!(
            choose_expand_mode(&inputs(150, 1_000, 100, 1, IndexCoverage::Indexed)),
            ExpandMode::Csr,
            "equal costs choose CSR"
        );
        assert_eq!(
            choose_expand_mode(&inputs(1, 1_000, 100, 6, IndexCoverage::Indexed)),
            ExpandMode::IndexedScan,
            "the hop cap is inclusive"
        );
        assert_eq!(
            choose_expand_mode(&inputs(
                1_024,
                1_000_000,
                1_000_000,
                1,
                IndexCoverage::Indexed
            )),
            ExpandMode::IndexedScan,
            "the frontier cap is inclusive"
        );
        assert_eq!(
            choose_expand_mode(&inputs(1, 1_000, 100, 7, IndexCoverage::Indexed)),
            ExpandMode::Csr
        );
        assert_eq!(
            choose_expand_mode(&inputs(
                1_025,
                1_000_000,
                1_000_000,
                1,
                IndexCoverage::Indexed
            )),
            ExpandMode::Csr
        );
        assert_eq!(
            choose_expand_mode(&inputs(u64::MAX, 1_000, 100, 1, IndexCoverage::Indexed)),
            ExpandMode::Csr
        );
        let mut warm = inputs(1, 1_000, 100, 1, IndexCoverage::Indexed);
        warm.csr_cached = true;
        assert_eq!(choose_expand_mode(&warm), ExpandMode::Csr);
        assert_eq!(
            choose_expand_mode(&inputs(1, 1_000, 100, 1, IndexCoverage::Degraded)),
            ExpandMode::IndexedScan
        );
        assert_eq!(
            choose_expand_mode(&inputs(1, 1_000, 100, 2, IndexCoverage::Degraded)),
            ExpandMode::Csr
        );
    }

    /// `rows <= input * HASH_JOIN_RATIO` reads the table once: 20,000 rows
    /// under a 20,000-row input, 6 under 6 and 16 under 1 join; 17 rows under
    /// an input of 1 look ids up; an unknown count decides nothing.
    #[test]
    fn access_path_joins_when_the_table_is_at_most_sixteen_inputs() {
        let path = |input, rows| choose_access_path(input, rows, Some(0), 0);
        assert_eq!(path(Some(20_000), Some(20_000)), Some(AccessPath::HashJoin));
        assert_eq!(path(Some(6), Some(6)), Some(AccessPath::HashJoin));
        assert_eq!(path(Some(1), Some(16)), Some(AccessPath::HashJoin));
        assert_eq!(path(Some(1), Some(17)), Some(AccessPath::IdLookup));
        assert_eq!(
            path(Some(u64::MAX), Some(u64::MAX)),
            Some(AccessPath::HashJoin)
        );
        assert_eq!(path(None, Some(20)), None);
        assert_eq!(path(Some(1), None), None);
    }

    /// A build side of exactly the budget joins; one byte more, or unknown
    /// bytes, looks ids up; the row-ratio rule holds whatever the bytes.
    #[test]
    fn access_path_joins_only_when_the_build_side_fits_the_budget() {
        let budget = 150 * 1024 * 1024 / HASH_JOIN_POOL_DIVISOR;
        let path = |bytes| choose_access_path(Some(20_000), Some(20_000), bytes, budget);
        assert_eq!(path(Some(budget)), Some(AccessPath::HashJoin));
        assert_eq!(path(Some(budget + 1)), Some(AccessPath::IdLookup));
        assert_eq!(path(None), Some(AccessPath::IdLookup));
        assert_eq!(
            choose_access_path(Some(1), Some(20), Some(0), budget),
            Some(AccessPath::IdLookup)
        );
    }

    #[test]
    fn a_costed_policy_declares_the_other_mode_and_a_pin_declares_none() {
        let costed = ExpandPolicy::Costed {
            inputs: inputs(1, 1_000, 100, 1, IndexCoverage::Indexed),
        };
        assert_eq!(
            costed.alternatives(ExpandMode::IndexedScan),
            [ExpandMode::Csr]
        );
        assert_eq!(
            costed.alternatives(ExpandMode::Csr),
            [ExpandMode::IndexedScan]
        );
        assert!(costed.cost().is_some());
        for policy in [
            ExpandPolicy::Pinned,
            ExpandPolicy::Uncosted,
            ExpandPolicy::Budgeted,
        ] {
            assert!(policy.alternatives(ExpandMode::Csr).is_empty());
            assert!(policy.cost().is_none());
        }
        assert_eq!(
            serde_json::json!(ExpandPolicy::Pinned),
            serde_json::json!({"policy": "pinned"})
        );
    }

    #[test]
    fn choice_words_are_their_serde_spellings() {
        for mode in [ExpandMode::IndexedScan, ExpandMode::Csr] {
            assert_eq!(serde_json::json!(mode), mode.word());
        }
        for access in [AccessPath::IdLookup, AccessPath::HashJoin] {
            assert_eq!(serde_json::json!(access), access.word());
        }
        for materialization in [Materialization::Early, Materialization::Late] {
            assert_eq!(serde_json::json!(materialization), materialization.word());
        }
        for strategy in [AntiJoinStrategy::Correlated, AntiJoinStrategy::KeySet] {
            assert_eq!(serde_json::json!(strategy), strategy.word());
        }
    }

    /// The hard ceiling becomes an execution bound: observed 2000 > 1024
    /// switches regardless of the cost estimate.
    #[test]
    fn hop_policy_switches_on_observed_frontier_over_cap() {
        let i = inputs(1, 10_000_000, 1_000_000, 4, IndexCoverage::Indexed);
        assert!(should_switch_to_csr(2000, 100, 2, false, &i));
    }

    /// Undirected (probe factor 2), fanout ≈ 6.5, hop-2 frontier 238 from 1:
    /// the projection saturates at |V| and the 3 remaining hops dwarf the CSR
    /// build; directed, hop 2 stays and hop 3 crosses the 1024 ceiling.
    #[test]
    fn hop_policy_switches_on_projected_growth() {
        let mut i = inputs(1, 2_500_000, 388_000, 4, IndexCoverage::Indexed);
        i.probe_factor = 2.0;
        assert!(should_switch_to_csr(238, 1, 3, false, &i));

        i.probe_factor = 1.0;
        assert!(!should_switch_to_csr(238, 1, 3, false, &i));
        assert!(should_switch_to_csr(5_418, 238, 2, false, &i));
    }

    /// With the CSR already built this query, any nonzero remaining indexed
    /// work loses to ~free reuse.
    #[test]
    fn hop_policy_switches_cheaply_onto_a_warm_csr() {
        let i = inputs(1, 10_000_000, 1_000_000, 4, IndexCoverage::Indexed);
        assert!(!should_switch_to_csr(40, 20, 2, false, &i));
        assert!(should_switch_to_csr(40, 20, 2, true, &i));
    }

    /// A hub of 12 neighbours among 20 nodes, two hops left: 12 rows, then
    /// the 20 the next frontier saturates at, times the fanout of 0.7, over
    /// the build of 14 edges; one row stays, and 1025 rows cross the ceiling.
    #[test]
    fn hop_margin_holds_both_costs_and_the_ceiling() {
        let i = inputs(1, 14, 20, 3, IndexCoverage::Indexed);
        let hub = switch_margin(12, 1, 2, false, &i);
        assert!((hub.remaining_cost - 22.4).abs() < 1e-9, "{hub:?}");
        assert_eq!((hub.csr_cost, hub.capped), (21.0, false));
        assert!(hub.switches());

        let stays = switch_margin(1, 1, 2, false, &i);
        assert!((stays.remaining_cost - 1.4).abs() < 1e-9, "{stays:?}");
        assert!(!stays.switches());

        let warm = switch_margin(1, 1, 2, true, &i);
        assert_eq!(warm.csr_cost, 0.0);
        assert!(warm.switches());

        let capped = switch_margin(1_025, 1_025, 0, false, &i);
        assert_eq!(
            (capped.remaining_cost, capped.csr_cost, capped.capped),
            (0.0, 21.0, true)
        );
        assert!(capped.switches());
        for (observed, prev, hops, ready) in
            [(12, 1, 2, false), (1, 1, 2, true), (1_025, 0, 3, false)]
        {
            assert_eq!(
                should_switch_to_csr(observed, prev, hops, ready, &i),
                switch_margin(observed, prev, hops, ready, &i).switches()
            );
        }
    }

    /// The start asks with the smaller of the estimate and the counted
    /// frontier, and with a CSR the run holds as cached; no other input moves.
    #[test]
    fn start_inputs_take_the_counted_frontier_only_below_the_estimate() {
        let planned = inputs(20, 3, 20, 2, IndexCoverage::Indexed);
        let below = planned.at_start(1, false);
        assert_eq!((below.frontier_rows, below.csr_cached), (1, false));
        assert_eq!(choose_expand_mode(&planned), ExpandMode::Csr);
        assert_eq!(choose_expand_mode(&below), ExpandMode::IndexedScan);

        let above = planned.at_start(400, true);
        assert_eq!((above.frontier_rows, above.csr_cached), (20, true));
        assert_eq!(
            ExpandCostInputs {
                frontier_rows: planned.frontier_rows,
                csr_cached: planned.csr_cached,
                ..above
            },
            planned
        );
    }

    /// The hop rule reads nothing `at_start` changes, so the margin made from
    /// a node's inputs is the one a run compared under its start's.
    #[test]
    fn hop_margin_reads_nothing_the_start_corrects() {
        let planned = inputs(20, 14, 20, 3, IndexCoverage::Indexed);
        let corrected = planned.at_start(1, true);
        assert_ne!(corrected, planned);
        for (observed, prev, hops, ready) in
            [(12, 1, 2, false), (1, 1, 2, true), (1_025, 0, 3, false)]
        {
            assert_eq!(
                switch_margin(observed, prev, hops, ready, &corrected),
                switch_margin(observed, prev, hops, ready, &planned)
            );
        }
        assert_eq!(
            switch_margin_between_batches(40, false, &corrected),
            switch_margin_between_batches(40, false, &planned)
        );
    }

    /// One key under 20 rows is fetched by id (16 < 20); two keys are not
    /// (32), nor is one key under 16 rows, the bound itself.
    #[test]
    fn outer_read_fetches_while_sixteen_rows_per_key_stay_under_the_table() {
        let one = outer_read_margin(1, 20);
        assert_eq!((one.keys, one.table_rows, one.hash_join_ratio), (1, 20, 16));
        assert!(one.fetches_by_id());
        assert!(!outer_read_margin(2, 20).fetches_by_id());
        assert!(!outer_read_margin(1, 16).fetches_by_id());
        assert!(outer_read_margin(0, 1).fetches_by_id());
        assert!(!outer_read_margin(u64::MAX, u64::MAX).fetches_by_id());
    }
}

#[cfg(test)]
mod cast_bound_tests {
    use super::*;
    use crate::MemorySource;
    use omnigraph_compiler::{ExprType, PropType, ScalarType};

    fn ty(scalar: ScalarType) -> ExprType {
        ExprType::from_prop(&PropType::scalar(scalar, false))
    }

    #[test]
    fn constant_casts_keep_bounds_but_cast_columns_do_not_claim_direct_lookup() {
        let source = MemorySource::default();
        let property = IRExpr::PropAccess {
            variable: "p".into(),
            property: "age".into(),
            ty: ty(ScalarType::I64),
        };
        let constant = IRExpr::Cast {
            expr: Box::new(IRExpr::Literal(Literal::Integer(1), ty(ScalarType::I32))),
            ty: ty(ScalarType::I64),
        };
        let filter = IRExpr::comparison(property.clone(), CompOp::Eq, constant);
        assert_eq!(bounded_property(&filter, "p", &source), Some(("age", 1)));
        let filter = IRExpr::comparison(
            IRExpr::Cast {
                expr: Box::new(property.clone()),
                ty: ty(ScalarType::F64),
            },
            CompOp::Eq,
            IRExpr::Literal(Literal::Float(1.5), ty(ScalarType::F64)),
        );
        assert_eq!(bounded_property(&filter, "p", &source), None);
        let items = IRExpr::Cast {
            expr: Box::new(IRExpr::Literal(
                Literal::List(vec![Literal::Float(1.0), Literal::Float(2.0)]),
                ExprType::from_prop(&PropType::list_of(ScalarType::F64, false)),
            )),
            ty: ExprType::from_prop(&PropType::list_of(ScalarType::I64, false)),
        };
        let filter = IRExpr::comparison(items, CompOp::Contains, property);
        assert_eq!(bounded_property(&filter, "p", &source), Some(("age", 2)));
    }
}

//! What one read run did, per plan node: one row for the one operator of
//! every live node of the plan, read from that operator's own metrics after
//! the tree ran. A rerun appends an [`Attempt`] to every row.

use omnigraph_planner::{
    BoundPlan, CostChoice, CostDecision, Evidence, ExpandCostInputs, Explain, NodeId, PhysicalNode,
    expand_mode_margin, switch_margin, switch_margin_between_batches,
};
use serde::{Deserialize, Serialize};

use super::explain::ExplainRows;
use super::operators::{RunChoice, Switch};
use crate::error::{OmniError, Result};

/// The `tree` value of a profile row: the report written back onto the
/// plan's nodes as actuals, in the explain row schema.
pub(crate) const PROFILE_TREE: &str = "profile";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RowStatus {
    /// A stream of the operator was polled.
    Executed,
    /// The operator is in the tree and no stream of it was polled.
    Skipped,
}

/// What one pass of an operator did: whether a stream of it was polled, or
/// on a node with a declared switch, which side ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum Ran {
    Polled(bool),
    Took(Switch),
}

impl Ran {
    /// Whether the operator was polled at all.
    pub(crate) fn polled(self) -> bool {
        self != Self::Polled(false)
    }
}

/// One pass of the tree over a node's operator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Attempt {
    /// 0 for the first pass, then one per rerun of the overfetch ladder.
    pub(crate) rung: usize,
    /// Whether the operator polled, or on a node with a declared switch,
    /// which side ran (`hash_join` / `id_lookup`, `csr` / `indexed_scan`,
    /// `sequential` / `id_lookup` on a block with a declared fallback).
    pub(crate) ran: Ran,
    /// The rows the operator's consumer received: complete when `drained` is
    /// `Some(true)`, a lower bound otherwise.
    pub(crate) actual_rows: u64,
    /// Whether the consumer pulled the operator's stream to its end; `None`
    /// on a DataFusion operator, whose end no counter observes.
    pub(crate) drained: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ReportRow {
    pub(crate) id: NodeId,
    pub(crate) operator: String,
    pub(crate) status: RowStatus,
    pub(crate) attempts: Vec<Attempt>,
    /// What the pass's operator spilled, as the pass's entry for the
    /// report's own `spill` list, moved there when the row is recorded;
    /// never part of the row itself.
    #[serde(skip)]
    spill: Option<SpillRow>,
    /// What the pass's exact lexical scans read, as the pass's entry for
    /// the report's own `lexical` list, moved there when the row is
    /// recorded; never part of the row itself.
    #[serde(skip)]
    lexical: Option<LexicalRow>,
}

/// What one operator's exact lexical scans read in one pass: the rows of
/// the field's table and the tokens their values analyzed to
/// ([`super::lexical`]). A scan's cost, kept apart from `rows`, which
/// replays compare, like spills.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct LexicalScanned {
    pub(crate) rows: u64,
    pub(crate) tokens: u64,
}

impl LexicalScanned {
    /// The exact lexical scans counted in `metrics`; `None` when the
    /// operator ran none.
    pub(super) fn read(metrics: &datafusion::physical_plan::metrics::MetricsSet) -> Option<Self> {
        let count = |name: &str| {
            metrics
                .sum_by_name(name)
                .map(|value| value.as_usize() as u64)
        };
        let rows = count(super::lexical::SCAN_ROWS_METRIC)?;
        Some(Self {
            rows,
            tokens: count(super::lexical::SCAN_TOKENS_METRIC).unwrap_or(0),
        })
    }
}

/// The exact lexical scans of one node's operator in the overfetch pass
/// `rung`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct LexicalRow {
    id: NodeId,
    rung: usize,
    #[serde(flatten)]
    scanned: LexicalScanned,
}

/// What one operator wrote to scratch files in one pass: DataFusion's
/// `spill_count`, `spilled_bytes` (the bytes of the files as written, after
/// compression) and `spilled_rows`, summed over the operator and the plans it
/// runs itself, such as the pair sort of a bound-edge `Expand`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct Spilled {
    pub(crate) spill_count: u64,
    pub(crate) spilled_bytes: u64,
    pub(crate) spilled_rows: u64,
}

impl Spilled {
    /// The spills counted in `metrics`; `None` when the operator spilled
    /// nothing.
    pub(super) fn read(metrics: &datafusion::physical_plan::metrics::MetricsSet) -> Option<Self> {
        let count = |value: Option<usize>| value.unwrap_or(0) as u64;
        let spilled = Self {
            spill_count: count(metrics.spill_count()),
            spilled_bytes: count(metrics.spilled_bytes()),
            spilled_rows: count(metrics.spilled_rows()),
        };
        (spilled.spill_count > 0).then_some(spilled)
    }
}

/// The spills of one node's operator in the overfetch pass `rung`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct SpillRow {
    id: NodeId,
    rung: usize,
    #[serde(flatten)]
    spilled: Spilled,
}

impl ReportRow {
    pub(super) fn new(
        id: NodeId,
        operator: &str,
        rung: usize,
        ran: Ran,
        actual_rows: u64,
        drained: Option<bool>,
        spilled: Option<Spilled>,
        lexical: Option<LexicalScanned>,
    ) -> Self {
        Self {
            id,
            operator: operator.to_string(),
            status: if ran.polled() {
                RowStatus::Executed
            } else {
                RowStatus::Skipped
            },
            attempts: vec![Attempt {
                rung,
                ran,
                actual_rows,
                drained,
            }],
            spill: spilled.map(|spilled| SpillRow { id, rung, spilled }),
            lexical: lexical.map(|scanned| LexicalRow { id, rung, scanned }),
        }
    }
}

/// One cost decision made again from the run: the record, the rows the last
/// pass counted for its `rows_of` node (complete when `drained` is
/// `Some(true)`), and what the decision's rule chooses from those rows.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct DecisionAgain<'a> {
    #[serde(flatten)]
    pub(crate) decision: &'a CostDecision,
    pub(crate) actual_rows: u64,
    pub(crate) drained: Option<bool>,
    pub(crate) chosen_from_actual_rows: CostChoice,
}

/// One adaptive search decision the run took inside the policy its plan
/// declares: a pre-pass gate's verdict with the facts it read, or the probe
/// attempts of a `nearest` scan, in the overfetch pass `rung`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct SearchDecision {
    /// The ranked scan or fusion the decision belongs to.
    pub(crate) id: NodeId,
    pub(crate) rung: usize,
    #[serde(flatten)]
    pub(crate) taken: Taken,
}

/// One run-time choice of the run: the node whose operator made it, the
/// overfetch pass `rung`, and what the operator had counted when it chose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct SwitchRecord {
    pub(crate) id: NodeId,
    pub(crate) rung: usize,
    #[serde(flatten)]
    pub(crate) choice: RunChoice,
}

impl SwitchRecord {
    /// The comparison the choice's rule made, asked of the planner again with
    /// the record's numbers and `inputs`, the cost inputs of the record's
    /// `Expand`; `None` where the record is the whole comparison.
    fn margin(&self, inputs: Option<&ExpandCostInputs>) -> Option<serde_json::Value> {
        let inputs = inputs?;
        match self.choice {
            RunChoice::ExpandStart {
                observed_frontier,
                csr_ready,
                ..
            } => Some(serde_json::json!(expand_mode_margin(
                &inputs.at_start(observed_frontier, csr_ready)
            ))),
            RunChoice::ExpandHop {
                observed_frontier,
                prev_frontier,
                remaining_hops,
                csr_ready,
                ..
            } => Some(serde_json::json!(switch_margin(
                observed_frontier,
                prev_frontier,
                remaining_hops,
                csr_ready,
                inputs
            ))),
            RunChoice::ExpandBatch {
                observed_rows,
                csr_ready,
            } => Some(serde_json::json!(switch_margin_between_batches(
                observed_rows,
                csr_ready,
                inputs
            ))),
            RunChoice::OuterRead { .. } | RunChoice::BuildRefused { .. } => None,
        }
    }
}

/// Diagnostics for one native nearest attempt, independent of search decisions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct AnnMetrics {
    id: NodeId,
    rung: usize,
    #[serde(flatten)]
    metrics: super::search::AnnAttemptMetrics,
}

/// What a [`SearchDecision`] took.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub(crate) enum Taken {
    /// The gate's plan (`prefilter`, `postfilter` or `proven_empty`), the
    /// fallback that decided a postfilter, and the counts it read.
    Gate {
        plan: &'static str,
        fallback: Option<&'static str>,
        forced: bool,
        eligible: Option<u64>,
        corpus: Option<u64>,
    },
    /// Every attempt of the scan's probe ladder, in order.
    Probes {
        attempts: Vec<super::search::ProbeAttempt>,
    },
}

impl Taken {
    /// The report form of a gate verdict under the plan the gate chose.
    pub(super) fn gate(
        plan: &'static str,
        verdict: &crate::instrumentation::RrfGateVerdict,
    ) -> Self {
        use crate::instrumentation::RrfGateFallback;
        Self::Gate {
            plan,
            fallback: verdict.fallback.map(|fallback| match fallback {
                RrfGateFallback::Threshold => "threshold",
                RrfGateFallback::Shape => "shape",
                RrfGateFallback::BuildErr => "build_error",
                RrfGateFallback::EmptyEligible => "empty_eligible",
                RrfGateFallback::Forced => "forced",
            }),
            forced: verdict.forced,
            eligible: verdict.eligible,
            corpus: verdict.corpus,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct ExecutionReport {
    rows: Vec<ReportRow>,
    /// The adaptive search decisions of the run, in the order taken.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    search: Vec<SearchDecision>,
    /// The run-time choices of the run at its declared switches: pass by
    /// pass, by node, each node's in the order it made them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    switches: Vec<SwitchRecord>,
    /// Optional native measurements. Timings vary between equivalent replays.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    ann_metrics: Vec<AnnMetrics>,
    /// One entry per operator pass that spilled, in the order recorded.
    /// Spilling depends on the memory the run had, not on the plan, so it is
    /// kept apart from `rows`, which replays compare.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    spill: Vec<SpillRow>,
    /// One entry per operator pass that ran an exact lexical scan, in the
    /// order recorded: the rows it read and the tokens it analyzed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    lexical: Vec<LexicalRow>,
}

impl ExecutionReport {
    #[cfg(test)]
    pub(crate) fn rows(&self) -> &[ReportRow] {
        &self.rows
    }

    #[cfg(test)]
    pub(crate) fn spills(&self, id: NodeId) -> Vec<(usize, Spilled)> {
        self.spill
            .iter()
            .filter(|spill| spill.id == id)
            .map(|spill| (spill.rung, spill.spilled))
            .collect()
    }

    /// The `lexical` entries of node `id`, as `(rung, scanned)`.
    #[cfg(test)]
    pub(crate) fn lexical_scans(&self, id: NodeId) -> Vec<(usize, LexicalScanned)> {
        self.lexical
            .iter()
            .filter(|row| row.id == id)
            .map(|row| (row.rung, row.scanned))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn row(&self, id: NodeId) -> Option<&ReportRow> {
        self.rows.iter().find(|row| row.id == id)
    }

    /// `decision` made again from the rows the last pass counted for the node
    /// its row estimate stands for; `None` when no one node's rows made it,
    /// or that pass did not poll the node's operator.
    pub(crate) fn again<'a>(&self, decision: &'a CostDecision) -> Option<DecisionAgain<'a>> {
        let node = decision.rows_of()?;
        let counted = self
            .rows
            .iter()
            .find(|row| row.id == node)?
            .attempts
            .last()
            .filter(|attempt| attempt.ran.polled())?;
        Some(DecisionAgain {
            decision,
            actual_rows: counted.actual_rows,
            drained: counted.drained,
            chosen_from_actual_rows: decision.chosen_from(counted.actual_rows)?,
        })
    }

    /// Record one adaptive search decision.
    pub(super) fn decide(&mut self, id: NodeId, rung: usize, taken: Taken) {
        self.search.push(SearchDecision { id, rung, taken });
    }

    /// Fold in the run-time choices pass `rung` made: by node, each node's
    /// in the order it made them, so operators that ran side by side leave
    /// one list whatever their interleaving.
    pub(super) fn choose(&mut self, rung: usize, mut made: Vec<(NodeId, RunChoice)>) {
        made.sort_by_key(|(id, _)| *id);
        self.switches
            .extend(
                made.into_iter()
                    .map(|(id, choice)| SwitchRecord { id, rung, choice }),
            );
    }

    /// Keep a scan's deterministic probe decisions and its optional diagnostics
    /// in separate report surfaces, joined by node, rung and attempt position.
    pub(super) fn record_probes(
        &mut self,
        id: NodeId,
        rung: usize,
        scan: &super::search::ScanReport,
    ) {
        if !scan.probes.is_empty() {
            self.decide(
                id,
                rung,
                Taken::Probes {
                    attempts: scan.probes.clone(),
                },
            );
        }
        self.ann_metrics
            .extend(scan.ann_metrics.iter().cloned().map(|metrics| AnnMetrics {
                id,
                rung,
                metrics,
            }));
    }

    /// Fold one pass in: a node met before gains the pass's attempt, and is
    /// `executed` once any pass polled its operator.
    pub(super) fn record(&mut self, pass: Vec<ReportRow>) {
        for mut row in pass {
            if let Some(spill) = row.spill.take() {
                self.spill.push(spill);
            }
            if let Some(lexical) = row.lexical.take() {
                self.lexical.push(lexical);
            }
            match self.rows.iter_mut().find(|met| met.id == row.id) {
                None => self.rows.push(row),
                Some(met) => {
                    if row.status == RowStatus::Executed {
                        met.status = RowStatus::Executed;
                    }
                    met.attempts.extend(row.attempts);
                }
            }
        }
    }
}

/// What executing a bound plan alone produced: its rows, the plan, and what
/// each node of the plan did. The serialized report carries operator `rows`,
/// adaptive `search` decisions, the run-time choices at declared `switches`
/// and optional native `ann_metrics` diagnostics.
pub struct PlanRun {
    pub result: omnigraph_compiler::result::QueryResult,
    pub plan: BoundPlan,
    /// What acceptance checked of `plan`.
    pub evidence: Evidence,
    pub report: ExecutionReport,
}

/// One finished read run: a [`PlanRun`] with the explain document rendered
/// from that same plan.
pub struct Executed {
    pub result: omnigraph_compiler::result::QueryResult,
    pub plan: BoundPlan,
    /// What acceptance checked of `plan`.
    pub evidence: Evidence,
    /// The digest of the schema `plan` was accepted under.
    pub catalog: Option<String>,
    pub explain: Explain,
    pub report: ExecutionReport,
}

impl Executed {
    /// The replay envelope of this run: `plan` with the source and name of
    /// the query it ran, its scope and its schema, serialized.
    pub fn replay_envelope(&self, source: &str, name: &str) -> Vec<u8> {
        omnigraph_planner::ReplayEnvelope::new(
            source,
            name,
            self.plan.clone(),
            &self.evidence,
            self.catalog.clone(),
        )
        .to_bytes()
    }

    /// The report as actuals rows in the explain row schema: `tree`
    /// `profile`, no `depth`, `node` the plan node's kind, `detail` the row's
    /// own fields (`id`, `operator`, `status`, `attempts`), then one row per
    /// search decision (`node` `gate` or `probes`), measured nearest attempt
    /// (`node` `ann_metrics`), operator pass that spilled (`node` `spill`),
    /// run-time choice at a declared switch (`node` `switch`, a
    /// [`SwitchRecord`] with the `margin` its rule makes of it)
    /// and cost decision made again from the rows the run counted (`node`
    /// `decision`, [`DecisionAgain`]). A node row also carries `estimate`,
    /// the planner's row estimate of the node as the plan's properties hold
    /// it, beside the `actual_rows` of its attempts; nothing is computed.
    /// The third public surface beside rows and explain.
    pub fn profile(&self) -> Result<omnigraph_compiler::result::QueryResult> {
        let mut rows = ExplainRows::default();
        for row in &self.report.rows {
            let node = self
                .plan
                .plan
                .node(row.id)
                .map_or("tombstone", |node| node.name());
            let mut detail = serde_json::to_value(row).map_err(|error| {
                OmniError::manifest_internal(format!(
                    "profile row {} cannot serialize: {error}",
                    row.id
                ))
            })?;
            let estimate = self
                .plan
                .plan
                .properties(row.id)
                .and_then(|properties| properties.estimate.as_ref());
            detail["estimate"] = serde_json::json!(estimate);
            rows.push(PROFILE_TREE, None, node, detail.to_string());
        }
        for decision in &self.report.search {
            let detail = serde_json::to_value(decision).map_err(|error| {
                OmniError::manifest_internal(format!(
                    "search decision of node {} cannot serialize: {error}",
                    decision.id
                ))
            })?;
            let node = match decision.taken {
                Taken::Gate { .. } => "gate",
                Taken::Probes { .. } => "probes",
            };
            rows.push(PROFILE_TREE, None, node, detail.to_string());
        }
        for metrics in &self.report.ann_metrics {
            let detail = serde_json::to_value(metrics).map_err(|error| {
                OmniError::manifest_internal(format!(
                    "ANN metrics of node {} cannot serialize: {error}",
                    metrics.id
                ))
            })?;
            rows.push(PROFILE_TREE, None, "ann_metrics", detail.to_string());
        }
        for spill in &self.report.spill {
            let detail = serde_json::to_value(spill).map_err(|error| {
                OmniError::manifest_internal(format!(
                    "spills of node {} cannot serialize: {error}",
                    spill.id
                ))
            })?;
            rows.push(PROFILE_TREE, None, "spill", detail.to_string());
        }
        for record in &self.report.switches {
            let mut detail = serde_json::to_value(record).map_err(|error| {
                OmniError::manifest_internal(format!(
                    "a run-time choice of node {} cannot serialize: {error}",
                    record.id
                ))
            })?;
            let inputs = match self.plan.plan.node(record.id) {
                Some(PhysicalNode::Expand { policy, .. }) => policy.cost(),
                _ => None,
            };
            if let Some(margin) = record.margin(inputs) {
                detail["margin"] = margin;
            }
            rows.push(PROFILE_TREE, None, "switch", detail.to_string());
        }
        for again in self
            .explain
            .decisions
            .iter()
            .filter_map(|decision| self.report.again(decision))
        {
            let detail = serde_json::to_value(&again).map_err(|error| {
                OmniError::manifest_internal(format!(
                    "a cost decision made again cannot serialize: {error}"
                ))
            })?;
            rows.push(PROFILE_TREE, None, "decision", detail.to_string());
        }
        rows.into_result()
    }
}

#[cfg(test)]
pub(super) mod tests;

//! The run-time side of a ranked scan: the `SearchMode` one `ScanExec` runs
//! under, built per scan node from the plan's `RankedAccess` and the bound
//! values; the per-pass `Pass` the overfetch ladder and the prefilter gates
//! write; the gates and probe ladders themselves.

use omnigraph_planner::{GatePolicy, Hop, NodeId, OverfetchRung, Prefilter, PrefilterMode};

use crate::graph_index::CsrIndex;

use super::*;

/// How one scan's ranking runs: what the plan's `RankedAccess` asks for,
/// with the bound query value and this pass's widening and gate verdicts.
#[derive(Debug, Default, Clone)]
pub(super) struct SearchMode {
    pub(super) scalar_index: Option<bool>,
    /// Vector ANN search on the scan's binding.
    pub(super) nearest: Option<NearestTarget>,
    /// Maximum number of IVF payload partitions a nearest scan may search,
    /// per index delta; `None` is uncapped. The scan-site ladder in
    /// `execute_node_scan` widens a maximum that starves the scan.
    pub(super) ann_probe_budget: Option<usize>,
    /// The nearest scan runs flat (`use_index(false)`, every row scored): the
    /// overfetch loop's exact pass.
    pub(super) nearest_exact: bool,
    /// The adaptive policy the plan declares for the nearest scan.
    pub(super) nearest_policy: Option<omnigraph_planner::NearestPolicy>,
    /// The nearest prefilter gate proved the answer empty: no node of the
    /// ranked type satisfies an Expand's first hop. Read off the `Pass` by
    /// `Lowering::search_mode`; an RRF arm's pass never carries it.
    pub(super) answer_proven_empty: bool,
    /// BM25 full-text search on the scan's binding.
    pub(super) bm25: Option<Bm25Target>,
    /// The plan places the scan's eligibility after scoring: its filter
    /// runs as Lance's postfilter, so BM25 statistics read every row.
    pub(super) eligibility_after_scoring: bool,
    /// The set a gate ANDs into the ranked scan as `id IN (...)`, read off the
    /// `Pass` by `Lowering::search_mode`; the arms an `rrf()` prefilter feeds
    /// are the plan's `Prefilter.feeds`.
    pub(super) eligible_ids: Option<EligibleIds>,
}

/// `nearest($v.property, q)` as one scan runs it: the bound query vector and
/// the candidates asked for.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct NearestTarget {
    pub(super) property: String,
    pub(super) vector: Vec<f32>,
    pub(super) k: usize,
    pub(super) ties: BoundaryTies,
}

/// What a `nearest` scan returns when rows tie at the `k`-th distance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BoundaryTies {
    /// Exactly `k` rows, the tie going to the smaller ids.
    CutById,
    /// Every row at the `k`-th distance: the consumer has other keys to
    /// choose by.
    Keep,
}

/// `bm25($v.property, q)` as one scan runs it: the bound query text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Bm25Target {
    pub(super) property: String,
    pub(super) text: String,
}

/// The overfetch ladder's rung for one nearest scan: the candidates it asks
/// for, the probe cap it runs under, and whether it runs flat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NearestRung {
    pub(super) k: usize,
    pub(super) maximum: Option<usize>,
    pub(super) exact: bool,
}

/// What one pass of the tree runs its ranked scans under, keyed by the scan's
/// node id: the ladder's rung, the gate's eligible set, the proven-empty
/// verdict. The plan says what is ranked; this says how this pass runs it.
#[derive(Debug, Default, Clone)]
pub(super) struct Pass {
    nearest: HashMap<NodeId, NearestRung>,
    eligible: HashMap<NodeId, EligibleIds>,
    proven_empty: HashSet<NodeId>,
}

impl Pass {
    /// This pass asking scan `id` for `k` candidates under the probe cap
    /// `maximum` (`None` = uncapped). The cap is the rung that filled the
    /// previous pass's scan, so the rerun does not re-climb from the base cap.
    pub(super) fn with_nearest_k(&self, id: NodeId, k: usize, maximum: Option<usize>) -> Self {
        let mut pass = self.clone();
        pass.nearest.insert(
            id,
            NearestRung {
                k,
                maximum,
                exact: false,
            },
        );
        pass
    }

    /// This pass running scan `id` flat over `k` = every live row of the
    /// type: the overfetch loop's exact pass.
    pub(super) fn with_exact_nearest(&self, id: NodeId, k: usize) -> Self {
        let mut pass = self.clone();
        pass.nearest.insert(
            id,
            NearestRung {
                k,
                maximum: None,
                exact: true,
            },
        );
        pass
    }

    pub(super) fn prefiltered(mut self, id: NodeId, ids: EligibleIds) -> Self {
        self.eligible.insert(id, ids);
        self
    }

    pub(super) fn proven_empty(mut self, id: NodeId) -> Self {
        self.proven_empty.insert(id);
        self
    }

    pub(super) fn rung(&self, id: NodeId) -> Option<NearestRung> {
        self.nearest.get(&id).copied()
    }

    pub(super) fn eligible(&self, id: NodeId) -> Option<&EligibleIds> {
        self.eligible.get(&id)
    }

    pub(super) fn is_proven_empty(&self, id: NodeId) -> bool {
        self.proven_empty.contains(&id)
    }

    /// Whether any scan of this pass was proven empty: the pipeline over it
    /// feeds nothing.
    pub(super) fn answer_proven_empty(&self) -> bool {
        !self.proven_empty.is_empty()
    }
}

/// Shared eligible-id set, `Debug`-opaque so a logged `SearchMode` prints the
/// cardinality instead of up to `GatePolicy::max_ids` id strings.
#[derive(Clone)]
pub(super) struct EligibleIds(Arc<Vec<String>>);

impl std::fmt::Debug for EligibleIds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "EligibleIds(len={})", self.0.len())
    }
}

/// What each nearest table scan of one pass reported, by its plan node: a
/// standalone search order has one, an `rrf()` one per nearest arm.
pub(super) type ScanReports = std::collections::BTreeMap<NodeId, ScanReport>;

/// What one nearest scan reported back to the query level in a pass.
/// `rows == k` means the scan was full, so a shortfall above it can only be
/// recovered by asking for more candidates.
#[derive(Debug, Default, Clone)]
pub(super) struct ScanReport {
    pub(super) nearest_scan: Option<NearestScanReport>,
    /// The scan's last attempt in this pass ranked exactly: no row it
    /// admitted and did not return is nearer than a returned one. It was
    /// proven empty, scored every admitted row flat (by the ladder's choice,
    /// or for want of a vector index covering the column), searched every
    /// partition of the IVF_FLAT index, or returned every admitted row, with
    /// none left unreached. `false` when partitions went unsearched.
    pub(super) exact: bool,
    /// Every Lance attempt of that nearest scan in this pass, in order: the
    /// probe cap it ran under and whether it scored flat.
    pub(super) probes: Vec<ProbeAttempt>,
    /// Optional native diagnostics, separate from the ladder's decision inputs.
    pub(super) ann_metrics: Vec<AnnAttemptMetrics>,
}

/// Bounded native diagnostics for one completed nearest probe attempt.
/// Missing native keys stay absent, including on flat scans. These values are
/// observations only: neither the ladder nor plan replay reads them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(super) struct AnnAttemptMetrics {
    /// Zero-based position in this pass's `ProbeAttempt` list.
    pub(super) attempt: usize,
    pub(super) counts: std::collections::BTreeMap<&'static str, usize>,
    /// Cumulative wall times, including waits, in nanoseconds. Nested stages
    /// and concurrent partitions overlap; their sum is not query latency.
    pub(super) cumulative_times_ns: std::collections::BTreeMap<&'static str, usize>,
}

impl AnnAttemptMetrics {
    pub(super) fn from_summary(
        attempt: usize,
        summary: &lance_datafusion::exec::ExecutionSummaryCounts,
    ) -> Option<Self> {
        use lance_datafusion::utils::{PARTITIONS_RANKED_METRIC, PARTITIONS_SEARCHED_METRIC};
        use lance_index::metrics::IndexTiming;

        let counts = [
            PARTITIONS_SEARCHED_METRIC,
            PARTITIONS_RANKED_METRIC,
            "prefilter_loads",
            "prefilter_input_rows",
            "prefilter_input_batches",
            "prefilter_row_ids",
        ]
        .into_iter()
        .filter_map(|name| summary.all_counts.get(name).map(|value| (name, *value)))
        .collect::<std::collections::BTreeMap<_, _>>();
        let cumulative_times_ns = IndexTiming::ALL
            .into_iter()
            .map(IndexTiming::name)
            .chain([
                "prefilter_load_time",
                "prefilter_input_time",
                "prefilter_build_time",
            ])
            .filter_map(|name| summary.all_times.get(name).map(|value| (name, *value)))
            .collect::<std::collections::BTreeMap<_, _>>();
        (!counts.is_empty() || !cumulative_times_ns.is_empty()).then_some(Self {
            attempt,
            counts,
            cumulative_times_ns,
        })
    }
}

/// One attempt of a nearest scan's probe ladder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub(crate) struct ProbeAttempt {
    /// The probe cap; `None` is uncapped.
    pub(crate) maximum_nprobes: Option<usize>,
    /// The attempt scored every admitted row (`use_index(false)`).
    pub(crate) flat: bool,
    /// Rows of the window the attempt filled.
    pub(crate) rows: usize,
}

/// One nearest scan as `execute_node_scan`'s ladder left it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NearestScanReport {
    /// Rows of the window the scan filled, at most `k`: rows kept beyond it
    /// for a tie at its last place are not counted.
    pub(super) rows: usize,
    /// The window's size.
    pub(super) k: usize,
    /// The probe cap the scan ran under; `None` is uncapped.
    pub(super) maximum_nprobes: Option<usize>,
    /// Every admitted candidate is in the window, including any ties kept for
    /// the final sort. A wider scan cannot replace rows lost to a later filter.
    pub(super) exhausted: bool,
    /// Live rows in the ranked type (`count_rows`, deletions excluded): the
    /// `k` of the overfetch loop's exact pass.
    pub(super) dataset_rows: u64,
}

/// The next pass of the overfetch ladder: the declared rung it takes (the
/// report's `rung`, `1` for the first rerun) with that rung's run-time values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NextPass {
    pub(super) rung: usize,
    pub(super) step: PassStep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PassStep {
    /// Ask for `k` candidates under the cap that filled the previous pass.
    Wider { k: usize, maximum: Option<usize> },
    /// The exact pass: every live row of the type, scored flat, no probe cap.
    Exact { k: usize },
}

/// The first rung of the declared `ladder` at or after `from` (the rungs
/// before it were taken or skipped) that can still widen the scan: a `Wider`
/// rung whose `k` is below the type's live rows, else the `Exact` rung when
/// the scan asked for fewer rows than the type holds. Lance returns at most
/// `k` candidates regardless of probe width. `None` when the previous scan
/// already requested every live row or the ladder is spent.
pub(super) fn next_overfetch_rung(
    ladder: &[OverfetchRung],
    from: usize,
    scan: NearestScanReport,
) -> Option<NextPass> {
    let whole = usize::try_from(scan.dataset_rows).unwrap_or(usize::MAX);
    for (index, rung) in ladder.iter().enumerate().skip(from) {
        let step = match *rung {
            OverfetchRung::Wider { k, .. } if k < whole => PassStep::Wider {
                k,
                maximum: scan.maximum_nprobes,
            },
            OverfetchRung::Wider { .. } => continue,
            OverfetchRung::Exact if whole > scan.k => PassStep::Exact { k: whole },
            OverfetchRung::Exact => return None,
        };
        return Some(NextPass {
            rung: index + 1,
            step,
        });
    }
    None
}

impl SearchMode {
    /// The eligible-id set a prefilter gate chose for this scan.
    pub(super) fn eligible_ids(&self) -> Option<&[String]> {
        self.eligible_ids.as_ref().map(|ids| ids.0.as_slice())
    }
}

/// `rrf(a, b, k)` as the fusion runs it: the rank constant. The query's
/// `limit` cuts the fused rows in the `Sort` above the fusion, never here.
#[derive(Debug, Clone, Copy)]
pub(super) struct RrfMode {
    pub(super) k: u32,
}

#[derive(Debug, PartialEq)]
enum NearestQuery {
    Vector(Vec<f32>),
    Text(String),
}

/// Evaluate the stored query type before conversion to the vector API's F32 values.
fn resolve_nearest_query(expr: &IRExpr, params: &ParamMap) -> Result<NearestQuery> {
    use datafusion::scalar::ScalarValue;
    use omnigraph_compiler::types::ExprType;

    let array = super::constant::evaluate_constant_array(expr, params)?;
    let value = ScalarValue::try_from_array(array.as_ref(), 0).map_err(OmniError::datafusion)?;
    let values = match (expr.ty(), value) {
        (
            ExprType::Value {
                scalar: ScalarType::String,
                list: false,
                ..
            },
            ScalarValue::Utf8(Some(text)),
        ) => return Ok(NearestQuery::Text(text)),
        (
            ExprType::Value {
                scalar: ScalarType::Vector(_),
                list: false,
                ..
            },
            ScalarValue::FixedSizeList(values),
        ) if !values.is_null(0) => values.value(0),
        (
            ExprType::Value {
                scalar, list: true, ..
            },
            ScalarValue::List(values),
        ) if scalar.is_numeric() && !values.is_null(0) => values.value(0),
        _ => {
            return Err(OmniError::manifest(
                "nearest query must resolve to a non-null String or numeric vector",
            ));
        }
    };
    let values =
        arrow_cast::cast(&values, &DataType::Float32).map_err(OmniError::arrow_internal)?;
    let values = values
        .as_any()
        .downcast_ref::<Float32Array>()
        .ok_or_else(|| {
            OmniError::manifest_internal("nearest vector conversion did not yield F32")
        })?;
    if values.null_count() != 0 || values.values().iter().any(|value| !value.is_finite()) {
        return Err(OmniError::manifest(
            "nearest vector elements must be non-null finite F32 values",
        ));
    }
    Ok(NearestQuery::Vector(values.values().to_vec()))
}

/// Resolve a nearest query vector, embedding string inputs with the property's
/// recorded model. Explicit vectors do not require an embedding client.
pub(super) async fn resolve_nearest_query_vec(
    catalog: &Catalog,
    type_name: &str,
    property: &str,
    expr: &IRExpr,
    params: &ParamMap,
    embedding: &EmbeddingResolver<'_>,
) -> Result<Vec<f32>> {
    match resolve_nearest_query(expr, params)? {
        NearestQuery::Vector(values) => Ok(values),
        NearestQuery::Text(text) => {
            let (expected_dim, recorded_model) =
                nearest_property_dim_and_model(catalog, type_name, property)?;
            let client = embedding.resolve().await?;
            if let Some(recorded) = &recorded_model {
                let resolved = &client.config().model;
                if resolved != recorded {
                    return Err(OmniError::manifest(format!(
                        "nearest() on '{property}': its stored vectors were embedded with model \
                         '{recorded}', but the query embedder resolves to '{resolved}'. Set \
                         OMNIGRAPH_EMBED_MODEL='{recorded}' (and the matching provider) or re-embed \
                         the stored vectors."
                    )));
                }
            }
            client.embed_query_text(&text, expected_dim).await
        }
    }
}

/// The rank constant defaults only when the optional expression is absent.
pub(super) fn resolve_rrf_k(expr: Option<&IRExpr>, params: &ParamMap) -> Result<u32> {
    let Some(expr) = expr else {
        return Ok(60);
    };
    let value = resolve_to_int(expr, params)?;
    u32::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| OmniError::manifest("rrf k must be greater than 0 and fit U32"))
}

/// Resolve the nearest() target property's vector dimension and the embedding
/// model recorded for it via `@embed("…", model="…")` (`None` if unrecorded).
pub(super) fn nearest_property_dim_and_model(
    catalog: &Catalog,
    type_name: &str,
    property: &str,
) -> Result<(usize, Option<String>)> {
    let node_type = catalog.query_node_type(type_name).ok_or_else(|| {
        OmniError::manifest_internal(format!(
            "nearest() scan resolved unknown node type '{type_name}'"
        ))
    })?;
    let prop = node_type.properties.get(property).ok_or_else(|| {
        OmniError::manifest_internal(format!(
            "nearest() property '{}.{}' is missing from the catalog",
            type_name, property
        ))
    })?;
    let dim = match prop.scalar {
        ScalarType::Vector(dim) if !prop.list => dim as usize,
        _ => {
            return Err(OmniError::manifest_internal(format!(
                "nearest() property '{}.{}' is not a scalar vector",
                type_name, property
            )));
        }
    };
    let recorded_model = node_type
        .embed_sources
        .get(property)
        .and_then(|embed| embed.model.clone());
    Ok((dim, recorded_model))
}

/// The rrf prefilter gate: decide, before the arms run, between two ANSWER-IDENTICAL
/// plans — prefilter (the uncapped bm25 arms rank only the traversal's
/// eligible ids) and postfilter (the uncapped corpus-wide arms, v0.9 rrf
/// semantics). The plan declares the pre-pass (`RankFuse.prefilter`: the
/// ranked type, the required first hops, the scans it feeds) and the policy
/// (`Assumptions.gate_policy`); the gate reads the store and decides.
///
/// INVARIANT (single owner): with bm25 arms prefiltered and nearest arms
/// untouched, over FTS-index-covered data,
/// up to BM25 score ties, the candidate plans are answer-identical;
/// cardinality decides cost only. A mis-estimate wastes time, never flips a
/// winner — re-coupling answer content to the estimate would recreate the
/// PR #574 cap starvation one level up. Every fence below guards that
/// identity:
/// - the eligible set MUST over-approximate the traversal's survivors (a
///   superset only costs speedup; a subset changes answers) — every
///   shape the planner's `prefilter` admits is an instance;
/// - full FTS fragment coverage, the plan's recorded fact
///   (`Prefilter::coverage_admits`; uncovered fragments are scored
///   filter-dependently, so a mask would change their scores);
/// - `nearest` arms are never prefiltered (their constitutive `k` makes a
///   prefiltered run answer-different) — the caller's threading rule;
/// - an empty eligible set runs postfilter (same empty join, and `IN ()`
///   edge semantics never arise).
///
/// Fallible steps fall back to postfilter — a query must never fail because
/// an optimization could not start. The gate reads the eligible COUNT only;
/// id strings materialize only after the prefilter plan is chosen, so the
/// broad regime never builds them. Every decision records a
/// `rrf_gate_verdicts` probe entry.
pub(super) async fn rrf_prefilter_gate(
    context: &EngineContext<'_>,
    prefilter: &Prefilter,
    far: &[Option<Vec<String>>],
    policy: GatePolicy,
) -> (Option<EligibleIds>, RrfGateVerdict) {
    let fall_back =
        |fallback: RrfGateFallback, forced: bool, eligible: Option<u64>, corpus: Option<u64>| {
            tracing::debug!(
                ?fallback,
                forced,
                "rrf prefilter gate fell back to the postfilter plan"
            );
            let verdict = RrfGateVerdict {
                plan: RrfGatePlan::Postfilter,
                fallback: Some(fallback),
                forced,
                eligible,
                corpus,
            };
            record_rrf_gate_verdict(verdict.clone());
            (None, verdict)
        };

    if policy.mode == PrefilterMode::ForcePostfilter {
        return fall_back(RrfGateFallback::Forced, true, None, None);
    }
    let forced = policy.mode == PrefilterMode::ForcePrefilter;
    if !prefilter.admits() {
        return fall_back(RrfGateFallback::Shape, forced, None, None);
    }
    let ranked_type = prefilter.ranked_type.as_str();
    let node_key = format!("node:{ranked_type}");
    let Some(node_entry) = context
        .snapshot
        .and_then(|snapshot| snapshot.dataset(&node_key))
    else {
        return fall_back(RrfGateFallback::Shape, forced, None, None);
    };
    let corpus = node_entry.entity_count;
    if !prefilter.coverage_admits {
        return fall_back(RrfGateFallback::Coverage, forced, None, Some(corpus));
    }

    #[cfg_attr(not(debug_assertions), allow(unused_mut))]
    let (mut ids, eligible_count) = match adjacency_eligible_ids(
        &context.graph_index,
        context.catalog,
        ranked_type,
        &prefilter.hops,
        far,
        corpus,
        forced,
        policy,
    )
    .await
    {
        EligibleOutcome::Ids { ids, eligible } => (ids, eligible),
        EligibleOutcome::FallBack { fallback, eligible } => {
            return fall_back(fallback, forced, eligible, Some(corpus));
        }
    };
    #[cfg(debug_assertions)]
    if let Some(dropped) = crate::instrumentation::rrf_gate_subset_drop() {
        ids.retain(|id| *id != dropped);
    }
    let verdict = RrfGateVerdict {
        plan: RrfGatePlan::Prefilter,
        fallback: None,
        forced,
        eligible: Some(eligible_count),
        corpus: Some(corpus),
    };
    record_rrf_gate_verdict(verdict.clone());
    (Some(EligibleIds(Arc::new(ids))), verdict)
}

/// Outcome of the adjacency eligible-id computation shared by the rrf and
/// nearest prefilter gates.
pub(super) enum EligibleOutcome {
    /// The eligible ids, materialized; `eligible` is their count.
    Ids { ids: Vec<String>, eligible: u64 },
    /// Fell back: the reason and the count when it was reached. The caller
    /// records the verdict on its own probe.
    FallBack {
        fallback: crate::instrumentation::RrfGateFallback,
        eligible: Option<u64>,
    },
}

/// One hop's adjacency as the gate reads it: the outgoing and incoming
/// index (one or both by direction) and, when the hop's far side is
/// filtered, the dense far ids that filter keeps.
type HopAdjacency<'g> = (
    Option<&'g CsrIndex>,
    Option<&'g CsrIndex>,
    Option<Vec<bool>>,
);

/// Intersect required first-hop adjacency sets into a superset of survivors:
/// per hop the ranked rows with a neighbor over it, or with a neighbor among
/// `far` (the hop's filtered far ids, one entry per hop) when it holds some.
pub(super) async fn adjacency_eligible_ids(
    graph_index: &GraphIndexHandle,
    catalog: &Catalog,
    ranked_type: &str,
    hops: &[Hop],
    far: &[Option<Vec<String>>],
    corpus: u64,
    forced: bool,
    policy: GatePolicy,
) -> EligibleOutcome {
    let fall_back = |fallback: RrfGateFallback, eligible: Option<u64>| EligibleOutcome::FallBack {
        fallback,
        eligible,
    };
    let graph = match graph_index.get().await {
        Ok(Some(graph)) => graph,
        Ok(None) | Err(_) => return fall_back(RrfGateFallback::BuildErr, None),
    };
    let Some(idx) = graph.type_index(ranked_type) else {
        return fall_back(RrfGateFallback::EmptyEligible, Some(0));
    };
    let mut adjacencies: Vec<HopAdjacency<'_>> = Vec::with_capacity(hops.len());
    for (
        position,
        Hop {
            edge_type,
            direction,
            ..
        },
    ) in hops.iter().enumerate()
    {
        let Some(edge_def) = catalog.edge_types.get(edge_type) else {
            return fall_back(RrfGateFallback::Shape, None);
        };
        let side_matches = match direction {
            Direction::Out => edge_def.from_type == ranked_type,
            Direction::In => edge_def.to_type == ranked_type,
            Direction::Both => edge_def.from_type == ranked_type && edge_def.to_type == ranked_type,
        };
        if !side_matches {
            return fall_back(RrfGateFallback::Shape, None);
        }
        let (out, incoming) = match direction {
            Direction::Out => (graph.csr(edge_type), None),
            Direction::In => (None, graph.csc(edge_type)),
            Direction::Both => (graph.csr(edge_type), graph.csc(edge_type)),
        };
        if out.is_none() && incoming.is_none() {
            return fall_back(RrfGateFallback::EmptyEligible, Some(0));
        }
        for adjacency in [out, incoming].into_iter().flatten() {
            if adjacency.num_nodes() != idx.len() {
                return fall_back(RrfGateFallback::BuildErr, None);
            }
        }
        let far_mask = far.get(position).and_then(Option::as_ref).map(|ids| {
            let far_type = match direction {
                Direction::Out => edge_def.to_type.as_str(),
                Direction::In => edge_def.from_type.as_str(),
                Direction::Both => ranked_type,
            };
            let far_idx = graph.type_index(far_type);
            let mut mask = vec![false; far_idx.map_or(0, |far_idx| far_idx.len())];
            if let Some(far_idx) = far_idx {
                for id in ids {
                    if let Some(dense) = far_idx.to_dense(id) {
                        mask[dense as usize] = true;
                    }
                }
            }
            mask
        });
        adjacencies.push((out, incoming, far_mask));
    }

    let reaches = |adjacency: Option<&CsrIndex>, dense: u32, far_mask: Option<&Vec<bool>>| match (
        adjacency, far_mask,
    ) {
        (None, _) => false,
        (Some(adjacency), None) => adjacency.has_neighbors(dense),
        (Some(adjacency), Some(far_mask)) => adjacency
            .neighbors(dense)
            .iter()
            .any(|neighbor| far_mask.get(*neighbor as usize).copied().unwrap_or(false)),
    };
    let passes = |dense: u32| {
        adjacencies.iter().all(|(out, incoming, far_mask)| {
            reaches(*out, dense, far_mask.as_ref()) || reaches(*incoming, dense, far_mask.as_ref())
        })
    };
    let eligible_count = (0..idx.len() as u32).filter(|&dense| passes(dense)).count() as u64;
    if eligible_count == 0 {
        return fall_back(RrfGateFallback::EmptyEligible, Some(0));
    }
    if !forced {
        let ratio_ok = corpus > 0 && (eligible_count as f64) <= policy.ratio * (corpus as f64);
        let cap_ok = eligible_count <= policy.max_ids;
        if !(ratio_ok && cap_ok) {
            return fall_back(RrfGateFallback::Threshold, Some(eligible_count));
        }
    }

    let mut ids: Vec<String> = Vec::with_capacity(eligible_count as usize);
    for dense in 0..idx.len() as u32 {
        if passes(dense) {
            if let Some(id) = idx.to_id(dense) {
                ids.push(id.to_string());
            }
        }
    }
    if ids.len() as u64 != eligible_count {
        return fall_back(RrfGateFallback::BuildErr, Some(eligible_count));
    }
    EligibleOutcome::Ids {
        ids,
        eligible: eligible_count,
    }
}

/// The nearest prefilter gate (issue #567): a standalone `nearest` whose
/// ranked variable a top-level Expand constrains ANDs the traversal's
/// eligible-id superset into its scan. The plan declares the pre-pass
/// (`RankedAccess.prefilter`) and the policy; the gate reads the store.
pub(super) async fn nearest_prefilter_gate(
    context: &EngineContext<'_>,
    prefilter: &Prefilter,
    far: &[Option<Vec<String>>],
    policy: GatePolicy,
) -> (NearestGatePlan, RrfGateVerdict) {
    let forced = policy.mode != PrefilterMode::Auto;
    let fall_back = |fallback: RrfGateFallback, eligible: Option<u64>, corpus: Option<u64>| {
        tracing::debug!(
            ?fallback,
            forced,
            "nearest prefilter gate fell back to the unfiltered scan"
        );
        let verdict = RrfGateVerdict {
            plan: RrfGatePlan::Postfilter,
            fallback: Some(fallback),
            forced,
            eligible,
            corpus,
        };
        record_ann_prefilter_verdict(verdict.clone());
        verdict
    };
    if policy.mode == PrefilterMode::ForcePostfilter {
        let verdict = fall_back(RrfGateFallback::Forced, None, None);
        return (NearestGatePlan::Postfilter, verdict);
    }
    if !prefilter.admits() {
        let verdict = fall_back(RrfGateFallback::Shape, None, None);
        return (NearestGatePlan::Postfilter, verdict);
    }
    let ranked_type = prefilter.ranked_type.as_str();
    let node_key = format!("node:{ranked_type}");
    let Some(node_entry) = context
        .snapshot
        .and_then(|snapshot| snapshot.dataset(&node_key))
    else {
        let verdict = fall_back(RrfGateFallback::Shape, None, None);
        return (NearestGatePlan::Postfilter, verdict);
    };
    let corpus = node_entry.entity_count;
    match adjacency_eligible_ids(
        &context.graph_index,
        context.catalog,
        ranked_type,
        &prefilter.hops,
        far,
        corpus,
        forced,
        policy,
    )
    .await
    {
        EligibleOutcome::Ids { ids, eligible } => {
            let verdict = RrfGateVerdict {
                plan: RrfGatePlan::Prefilter,
                fallback: None,
                forced,
                eligible: Some(eligible),
                corpus: Some(corpus),
            };
            record_ann_prefilter_verdict(verdict.clone());
            (
                NearestGatePlan::Prefilter(EligibleIds(Arc::new(ids))),
                verdict,
            )
        }
        EligibleOutcome::FallBack { fallback, eligible } => {
            let verdict = fall_back(fallback, eligible, Some(corpus));
            let plan = match (fallback, prefilter.on_empty) {
                (RrfGateFallback::EmptyEligible, omnigraph_planner::EmptyEligible::ProvenEmpty) => {
                    NearestGatePlan::ProvenEmpty
                }
                _ => NearestGatePlan::Postfilter,
            };
            (plan, verdict)
        }
    }
}

/// What `nearest_prefilter_gate` decided for a standalone `nearest`.
pub(super) enum NearestGatePlan {
    /// The selective plan: AND these ids into the ranked scan.
    Prefilter(EligibleIds),
    /// The unfiltered scan; a traversal shortfall above it is bounded by
    /// `execute_query`'s overfetch loop.
    Postfilter,
    /// The eligible set is empty, which proves the answer empty: the ranked
    /// scan returns its zero-row batch without running Lance and no
    /// overfetch can add a row.
    ProvenEmpty,
}

/// The full-text search call a conjunct compares: the left operand of a
/// comparison-rooted conjunct when it is `search`, `fuzzy` or `match_text`.
/// The compiler lowers a bare call and `call = true` to that one shape.
pub(super) fn search_call(filter: &IRExpr) -> Option<&IRExpr> {
    match filter.comparison_parts()?.0 {
        call @ (IRExpr::Search { .. } | IRExpr::Fuzzy { .. } | IRExpr::MatchText { .. }) => {
            Some(call)
        }
        IRExpr::PropAccess { .. }
        | IRExpr::Nearest { .. }
        | IRExpr::Bm25 { .. }
        | IRExpr::Rrf { .. }
        | IRExpr::Variable(_, _)
        | IRExpr::Param(_, _)
        | IRExpr::Literal(_, _)
        | IRExpr::Aggregate { .. }
        | IRExpr::AliasRef(_, _)
        | IRExpr::Binary { .. }
        | IRExpr::Not(_, _)
        | IRExpr::Cast { .. }
        | IRExpr::IsNull { .. } => None,
    }
}

/// Whether a conjunct's left operand is a full-text search call.
pub(super) fn is_search_filter(filter: &IRExpr) -> bool {
    search_call(filter).is_some()
}

/// Whether `filter` is a full-text search call compared to `true`: the one
/// search shape a scan answers, as membership in the call's matches.
pub(crate) fn is_positive_search_filter(filter: &IRExpr) -> bool {
    matches!(
        filter.comparison_parts(),
        Some((call, CompOp::Eq, IRExpr::Literal(Literal::Bool(true), _)))
            if matches!(call, IRExpr::Search { .. } | IRExpr::Fuzzy { .. } | IRExpr::MatchText { .. })
    )
}

/// What answers a scan's search conjunct.
#[derive(Debug)]
pub(crate) enum SearchFilter {
    /// `search` and `match_text`: Lance's full-text search, over the index and
    /// the rows it does not cover.
    Index(lance_index::scalar::FullTextSearchQuery),
    /// `fuzzy`: a predicate on the row's own value
    /// ([`omnigraph_core::fts_fuzzy`]).
    Row(datafusion::prelude::Expr),
}

/// A scan's pushed conjuncts, each search conjunct answered once when the scan
/// is lowered: a query its predicate refuses (more than 256 distinct `fuzzy`
/// terms) is refused before any row reaches the scan, whichever access path
/// reads it, and every batch, id slice and probe rung reuses the answers.
pub(crate) struct ScanFilters {
    /// As the plan pushed them, search conjuncts included: what the opened
    /// table is checked against and the scalar filter is lowered from.
    expressions: Vec<IRExpr>,
    /// The answer of each search conjunct, by its ordinal in `expressions`,
    /// in order. Only `resolve` builds it, beside the expressions it reads.
    searches: Vec<(usize, SearchFilter)>,
}

impl ScanFilters {
    pub(crate) fn resolve(expressions: Vec<IRExpr>, params: &ParamMap) -> Result<Self> {
        let mut searches = Vec::new();
        for (ordinal, expression) in expressions.iter().enumerate() {
            if let Some(answer) = search_filter(expression, params)? {
                searches.push((ordinal, answer));
            }
        }
        Ok(Self {
            expressions,
            searches,
        })
    }

    pub(crate) fn expressions(&self) -> &[IRExpr] {
        &self.expressions
    }

    pub(crate) fn searches(&self) -> impl Iterator<Item = (&IRExpr, &SearchFilter)> {
        self.searches
            .iter()
            .map(|(ordinal, answer)| (&self.expressions[*ordinal], answer))
    }
}

/// The answer to a scan's search conjunct; `None` for every other conjunct. A
/// search call in any other comparison, or one whose property or query text
/// does not resolve, is refused by the root and dependent scans alike.
fn search_filter(filter: &IRExpr, params: &ParamMap) -> Result<Option<SearchFilter>> {
    let Some(call) = search_call(filter) else {
        return Ok(None);
    };
    if is_positive_search_filter(filter)
        && let Some(answer) = build_search_filter(call, params)?
    {
        return Ok(Some(answer));
    }
    Err(OmniError::manifest(format!(
        "unsupported search filter `{filter}`: a scan answers search(), fuzzy() and \
         match_text() only as a bare call or compared to true, over a property and a \
         string query"
    )))
}

/// The columns the plan's scan projection names for one bound variable
/// (`projection_pushdown`); a scan with no projection reads every
/// non-blob column.
#[derive(Debug, Clone)]
pub(super) struct NeededColumns(pub(super) HashSet<String>);

/// Map traversed edge types, including AntiJoin inner pipelines, to endpoints.
/// Scoping the graph-index build to these types avoids scanning unrelated edges.
pub(crate) fn referenced_edge_types(
    pipeline: &[IROp],
    catalog: &Catalog,
) -> HashMap<String, (String, String)> {
    let mut names = std::collections::BTreeSet::new();
    collect_referenced_edge_names(pipeline, &mut names);
    names
        .into_iter()
        .filter_map(|name| {
            catalog
                .edge_types
                .get(&name)
                .map(|et| (name, (et.from_type.clone(), et.to_type.clone())))
        })
        .collect()
}

pub(super) fn collect_referenced_edge_names(
    pipeline: &[IROp],
    out: &mut std::collections::BTreeSet<String>,
) {
    for op in pipeline {
        match op {
            IROp::Expand { edges, .. } => {
                out.extend(
                    edges
                        .members()
                        .iter()
                        .map(|member| member.edge_type.clone()),
                );
            }
            IROp::AntiJoin { inner, .. } => collect_referenced_edge_names(inner, out),
            IROp::NodeScan { .. } | IROp::Filter(_) => {}
        }
    }
}

/// The next rung of the probe ladder after `current` starved a scan: times
/// the plan's declared `factor`, or no cap once the next rung would cover
/// the ranked partitions anyway.
pub(super) fn next_probe_budget(
    current: usize,
    partitions_ranked: usize,
    factor: usize,
) -> Option<usize> {
    let next = current.saturating_mul(factor);
    (next < partitions_ranked).then_some(next)
}

/// One stop decision of the probe ladder in `execute_node_scan`, pure so
/// every arm is unit-tested (`ann_probe_budget_tests`): the loop runs the
/// scan, derives the inputs once, and dispatches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LadderStep {
    /// The batches are final.
    Stop,
    /// Rescan once as the flat exact kNN over the admitted rows: the IVF scan
    /// holds prefilter-admitted rows at `_distance = +inf`, out of `nearest`
    /// order, or it ran without a cap and did not prove that it scored every
    /// admitted row.
    FlatRescan,
    /// Rescan with no cap: the ladder's last probe rung (`summary_missing:
    /// false`), or the fail-closed rescan of a capped short scan whose
    /// execution summary lacks the partition counters (`true`).
    RescanUncapped { summary_missing: bool },
    /// Rescan under this cap, the next rung.
    Rescan(usize),
}

/// The ladder's decision after one nearest scan under `maximum` (`None` =
/// uncapped) returned `rows` of the `k` asked for, within the plan's
/// declared `policy`. `summary` is Lance's `(partitions_searched,
/// partitions_ranked)`, each absent on a flat plan.
#[allow(clippy::too_many_arguments)]
pub(super) fn ladder_step(
    policy: omnigraph_planner::NearestPolicy,
    rows: usize,
    k: usize,
    known_matches: Option<usize>,
    dataset_rows: Option<u64>,
    has_infinite_distance: bool,
    summary: Option<(Option<u64>, Option<u64>)>,
    maximum: Option<usize>,
    last_rung: Option<(usize, u64)>,
) -> LadderStep {
    if has_infinite_distance && policy.flat_rescan_on_unreached {
        return LadderStep::FlatRescan;
    }
    let Some(maximum) = maximum else {
        let covered = scored_every_row(rows, known_matches, dataset_rows, summary);
        return if covered || !policy.flat_rescan_on_unreached {
            LadderStep::Stop
        } else {
            LadderStep::FlatRescan
        };
    };
    if rows >= k {
        return LadderStep::Stop;
    }
    if known_matches.is_some_and(|matches| rows >= matches) {
        return LadderStep::Stop;
    }
    if dataset_rows.is_some_and(|count| rows as u64 >= count) {
        return LadderStep::Stop;
    }
    let (searched, ranked) = match summary {
        Some((None, None)) => return LadderStep::Stop,
        Some((Some(searched), Some(ranked))) => (searched, ranked),
        Some((Some(_), None)) | Some((None, Some(_))) | None => {
            return if policy.uncapped_on_missing_counters {
                LadderStep::RescanUncapped {
                    summary_missing: true,
                }
            } else {
                LadderStep::Stop
            };
        }
    };
    if searched >= ranked {
        return LadderStep::Stop;
    }
    if last_rung == Some((rows, searched)) {
        return LadderStep::Stop;
    }
    match next_probe_budget(
        maximum,
        usize::try_from(ranked).unwrap_or(usize::MAX),
        policy.probe_factor,
    ) {
        Some(next) => LadderStep::Rescan(next),
        None => LadderStep::RescanUncapped {
            summary_missing: false,
        },
    }
}

/// Whether an index scan that left no row at `+inf` scored every row it
/// admitted. The scan uses a vector index only when it is IVF_FLAT by L2,
/// which scores every row of a partition it searches exactly, so searching
/// every ranked partition is enough; Lance reports neither partition counter
/// when no index covers the column and it scores every row flat. `rows` is
/// what Lance returned, not the window cut from it.
pub(super) fn scored_every_row(
    rows: usize,
    known_matches: Option<usize>,
    dataset_rows: Option<u64>,
    summary: Option<(Option<u64>, Option<u64>)>,
) -> bool {
    let every_partition = match summary {
        Some((None, None)) => true,
        Some((Some(searched), Some(ranked))) => searched >= ranked,
        Some((Some(_), None)) | Some((None, Some(_))) | None => false,
    };
    every_partition
        || known_matches.is_some_and(|matches| rows >= matches)
        || dataset_rows.is_some_and(|count| rows as u64 >= count)
}

/// Whether any row of a nearest scan carries `_distance = +inf`: Lance's
/// marker for a prefilter-admitted row its partition search did not reach
/// (the late search's match-count stop, `lance/src/io/exec/knn.rs`).
pub(super) fn batches_hold_infinite_distance(batches: &[RecordBatch]) -> bool {
    batches.iter().any(|batch| {
        batch
            .column_by_name("_distance")
            .and_then(|column| column.as_any().downcast_ref::<Float32Array>())
            .is_some_and(|distances| distances.iter().flatten().any(f32::is_infinite))
    })
}

#[cfg(test)]
mod ann_probe_budget_tests {
    use super::{
        LadderStep, NearestRung, NearestScanReport, NextPass, OverfetchRung, Pass, PassStep,
        ladder_step, next_overfetch_rung, next_probe_budget,
    };

    const IVF_SHORT: Option<(Option<u64>, Option<u64>)> = Some((Some(1), Some(1_000)));
    const POLICY: omnigraph_planner::NearestPolicy = omnigraph_planner::NearestPolicy::DEFAULT;

    #[test]
    fn native_ann_diagnostics_keep_only_known_present_metrics() {
        use super::AnnAttemptMetrics;
        use lance_datafusion::exec::ExecutionSummaryCounts;

        let mut summary = ExecutionSummaryCounts::default();
        assert_eq!(AnnAttemptMetrics::from_summary(0, &summary), None);
        summary
            .all_counts
            .insert("future_native_counter".into(), 42);
        summary
            .all_times
            .insert("SortExec_elapsed_compute".into(), 100);
        assert_eq!(AnnAttemptMetrics::from_summary(0, &summary), None);
        summary.all_counts.insert("prefilter_loads".into(), 0);
        summary
            .all_counts
            .insert("prefilter_row_ids".into(), usize::MAX);
        summary.all_times.insert("index_search_time".into(), 0);
        summary.all_times.insert("prefilter_build_time".into(), 37);

        let metrics = AnnAttemptMetrics::from_summary(2, &summary).unwrap();
        assert_eq!(metrics.attempt, 2);
        assert_eq!(
            metrics.counts,
            [("prefilter_loads", 0), ("prefilter_row_ids", usize::MAX)].into()
        );
        assert_eq!(
            metrics.cumulative_times_ns,
            [("index_search_time", 0), ("prefilter_build_time", 37)].into()
        );
        assert!(
            !metrics.counts.contains_key("prefilter_input_rows"),
            "missing is not zero"
        );
        assert_eq!(
            serde_json::to_value(&metrics).unwrap()["counts"]["prefilter_row_ids"].as_u64(),
            Some(usize::MAX as u64)
        );
    }

    /// The ladder takes its factor and its fallbacks from the plan's
    /// declared policy, not from a constant of its own.
    #[test]
    fn the_ladder_runs_the_declared_policy() {
        let wider = omnigraph_planner::NearestPolicy {
            probe_factor: 2,
            ..POLICY
        };
        assert_eq!(
            ladder_step(wider, 3, 10, None, None, false, IVF_SHORT, Some(20), None),
            LadderStep::Rescan(40)
        );
        let no_rescan = omnigraph_planner::NearestPolicy {
            flat_rescan_on_unreached: false,
            uncapped_on_missing_counters: false,
            ..POLICY
        };
        assert_eq!(
            ladder_step(no_rescan, 3, 10, None, None, true, IVF_SHORT, None, None),
            LadderStep::Stop
        );
        assert_eq!(
            ladder_step(no_rescan, 3, 10, None, None, false, None, Some(20), None),
            LadderStep::Stop
        );
    }

    /// Rust test: no `.gqt` fixture trains an IVF index, so no case carries a probe cap.
    #[test]
    fn with_nearest_k_replaces_k_and_seeds_the_probe_cap() {
        let pass = Pass::default();
        assert_eq!(pass.rung(4), None);
        let wider = pass.with_nearest_k(4, 40, Some(28));
        assert_eq!(
            wider.rung(4),
            Some(NearestRung {
                k: 40,
                maximum: Some(28),
                exact: false,
            })
        );
        assert_eq!(
            wider.rung(5),
            None,
            "the rung is the scan's, not the pass's"
        );
        let uncapped = wider.with_nearest_k(4, 160, None);
        assert_eq!(uncapped.rung(4).map(|rung| rung.maximum), Some(None));
        let exact = uncapped.with_exact_nearest(4, 2_000);
        assert_eq!(
            exact.rung(4),
            Some(NearestRung {
                k: 2_000,
                maximum: None,
                exact: true,
            })
        );
    }

    /// Rust test: no `.gqt` fixture trains an IVF index, so no case reaches a wider rung.
    #[test]
    fn overfetch_takes_the_declared_rungs_in_order_then_the_exact_pass() {
        let scan = |k: usize, maximum: Option<usize>, dataset_rows: u64| NearestScanReport {
            rows: k,
            k,
            maximum_nprobes: maximum,
            exhausted: false,
            dataset_rows,
        };
        let ladder = OverfetchRung::ladder(10);
        assert_eq!(
            ladder,
            [
                OverfetchRung::Wider { factor: 4, k: 40 },
                OverfetchRung::Wider { factor: 16, k: 160 },
                OverfetchRung::Exact,
            ]
        );
        assert_eq!(
            next_overfetch_rung(&ladder, 0, scan(10, Some(20), 2_000)),
            Some(NextPass {
                rung: 1,
                step: PassStep::Wider {
                    k: 40,
                    maximum: Some(20)
                }
            })
        );
        assert_eq!(
            next_overfetch_rung(&ladder, 1, scan(40, None, 2_000)),
            Some(NextPass {
                rung: 2,
                step: PassStep::Wider {
                    k: 160,
                    maximum: None
                }
            })
        );
        assert_eq!(
            next_overfetch_rung(&ladder, 2, scan(160, Some(80), 2_000)),
            Some(NextPass {
                rung: 3,
                step: PassStep::Exact { k: 2_000 }
            }),
            "past the ceiling the exact pass asks for the whole type"
        );
        assert_eq!(
            next_overfetch_rung(&ladder, 1, scan(40, Some(80), 100)),
            Some(NextPass {
                rung: 3,
                step: PassStep::Exact { k: 100 }
            }),
            "a rung that would ask for the whole type anyway is skipped for the exact pass"
        );
        assert_eq!(
            next_overfetch_rung(&OverfetchRung::ladder(160), 0, scan(160, Some(20), 160)),
            None,
            "a full scan that asked for exactly the whole type returned every row"
        );
        assert_eq!(
            next_overfetch_rung(&ladder, 3, scan(2_000, None, 2_000)),
            None,
            "a spent ladder reruns nothing"
        );
    }

    /// Rust test: no `.gqt` fixture trains an IVF index, so no case ranks partitions.
    #[test]
    fn probe_ladder_multiplies_then_uncaps() {
        assert_eq!(next_probe_budget(20, 1_000, 4), Some(80));
        assert_eq!(next_probe_budget(80, 1_000, 4), Some(320));
        assert_eq!(next_probe_budget(320, 1_000, 4), None);
        assert_eq!(next_probe_budget(20, 60, 4), None);
        assert_eq!(next_probe_budget(1, 100, 4), Some(4));
    }

    /// Rust test: an infinite `_distance` needs a trained IVF index; no `.gqt` fixture has one.
    #[test]
    fn ladder_rescans_flat_on_an_infinite_distance_before_every_other_stop() {
        assert_eq!(
            ladder_step(
                POLICY,
                10,
                10,
                Some(10),
                Some(10),
                true,
                IVF_SHORT,
                None,
                None
            ),
            LadderStep::FlatRescan
        );
        assert_eq!(
            ladder_step(
                POLICY,
                3,
                10,
                None,
                None,
                true,
                Some((None, None)),
                Some(20),
                None
            ),
            LadderStep::FlatRescan
        );
    }

    /// Rust test: a short IVF scan needs a trained index; no `.gqt` fixture has one.
    #[test]
    fn an_uncapped_scan_stops_only_when_it_scored_every_row() {
        let step = |rows, known_matches, dataset_rows, summary| {
            ladder_step(
                POLICY,
                rows,
                10,
                known_matches,
                dataset_rows,
                false,
                summary,
                None,
                None,
            )
        };
        for rows in [3, 10] {
            for unproven in [
                IVF_SHORT,
                Some((Some(1), None)),
                Some((None, Some(8))),
                None,
            ] {
                assert_eq!(
                    step(rows, None, Some(1_000), unproven),
                    LadderStep::FlatRescan,
                    "{rows} rows, summary {unproven:?}"
                );
            }
            for proven in [Some((Some(8), Some(8))), Some((None, None))] {
                assert_eq!(
                    step(rows, None, Some(1_000), proven),
                    LadderStep::Stop,
                    "{rows} rows, summary {proven:?}"
                );
            }
            assert_eq!(step(rows, Some(rows), None, None), LadderStep::Stop);
            assert_eq!(step(rows, None, Some(rows as u64), None), LadderStep::Stop);
        }
    }

    /// Rust test: a probe-capped scan needs a trained IVF index; no `.gqt` fixture has one.
    #[test]
    fn ladder_stops_when_the_scan_is_full() {
        assert_eq!(
            ladder_step(POLICY, 10, 10, None, None, false, IVF_SHORT, Some(20), None),
            LadderStep::Stop
        );
    }

    /// Rust test: a probe-capped scan needs a trained IVF index; no `.gqt` fixture has one.
    #[test]
    fn ladder_stops_when_every_known_match_is_here() {
        assert_eq!(
            ladder_step(
                POLICY,
                5,
                10,
                Some(5),
                None,
                false,
                IVF_SHORT,
                Some(20),
                None
            ),
            LadderStep::Stop
        );
        assert_eq!(
            ladder_step(
                POLICY,
                4,
                10,
                Some(5),
                None,
                false,
                IVF_SHORT,
                Some(20),
                None
            ),
            LadderStep::Rescan(80)
        );
    }

    /// Rust test: a probe-capped scan needs a trained IVF index; no `.gqt` fixture has one.
    #[test]
    fn ladder_stops_when_the_scan_holds_the_whole_dataset() {
        assert_eq!(
            ladder_step(
                POLICY,
                7,
                10,
                None,
                Some(7),
                false,
                IVF_SHORT,
                Some(20),
                None
            ),
            LadderStep::Stop
        );
        assert_eq!(
            ladder_step(
                POLICY,
                7,
                10,
                None,
                Some(8),
                false,
                IVF_SHORT,
                Some(20),
                None
            ),
            LadderStep::Rescan(80)
        );
    }

    /// Rust test: Lance's partition counters are scan metrics no `.gqt` expectation reads.
    #[test]
    fn ladder_treats_a_summary_with_neither_counter_as_a_flat_scan() {
        assert_eq!(
            ladder_step(
                POLICY,
                3,
                10,
                None,
                None,
                false,
                Some((None, None)),
                Some(20),
                None
            ),
            LadderStep::Stop
        );
    }

    /// Rust test: a summary missing one counter is a Lance fault no `.gqt` fixture produces.
    #[test]
    fn ladder_fails_closed_without_both_counters() {
        for summary in [None, Some((Some(1), None)), Some((None, Some(8)))] {
            assert_eq!(
                ladder_step(POLICY, 3, 10, None, None, false, summary, Some(20), None),
                LadderStep::RescanUncapped {
                    summary_missing: true
                },
                "summary {summary:?}"
            );
        }
    }

    /// Rust test: partition counts need a trained IVF index; no `.gqt` fixture has one.
    #[test]
    fn ladder_stops_when_every_ranked_partition_was_searched() {
        for summary in [Some((Some(8), Some(8))), Some((Some(9), Some(8)))] {
            assert_eq!(
                ladder_step(POLICY, 3, 10, None, None, false, summary, Some(20), None),
                LadderStep::Stop,
                "summary {summary:?}"
            );
        }
    }

    /// Rust test: two rungs of one scan need a trained IVF index; no `.gqt` fixture has one.
    #[test]
    fn ladder_stops_when_widening_changed_nothing() {
        assert_eq!(
            ladder_step(
                POLICY,
                3,
                10,
                None,
                None,
                false,
                IVF_SHORT,
                Some(80),
                Some((3, 1))
            ),
            LadderStep::Stop
        );
        assert_eq!(
            ladder_step(
                POLICY,
                3,
                10,
                None,
                None,
                false,
                IVF_SHORT,
                Some(80),
                Some((3, 0))
            ),
            LadderStep::Rescan(320)
        );
        assert_eq!(
            ladder_step(
                POLICY,
                3,
                10,
                None,
                None,
                false,
                IVF_SHORT,
                Some(80),
                Some((2, 1))
            ),
            LadderStep::Rescan(320)
        );
    }

    /// Rust test: the rung sequence needs a trained IVF index; no `.gqt` fixture has one.
    #[test]
    fn ladder_climbs_then_uncaps() {
        assert_eq!(
            ladder_step(POLICY, 3, 10, None, None, false, IVF_SHORT, Some(20), None),
            LadderStep::Rescan(80)
        );
        assert_eq!(
            ladder_step(POLICY, 3, 10, None, None, false, IVF_SHORT, Some(320), None),
            LadderStep::RescanUncapped {
                summary_missing: false
            }
        );
        let narrow_index = Some((Some(1), Some(60)));
        assert_eq!(
            ladder_step(
                POLICY,
                3,
                10,
                None,
                None,
                false,
                narrow_index,
                Some(20),
                None
            ),
            LadderStep::RescanUncapped {
                summary_missing: false
            }
        );
    }
}

#[cfg(test)]
mod typed_search_value_tests {
    use super::{
        NearestQuery, ScanFilters, SearchFilter, resolve_nearest_query, resolve_rrf_k,
        search_filter,
    };
    use crate::engine::scan::{build_search_filter, resolve_to_int, resolve_to_string};
    use omnigraph_compiler::ir::{IRExpr, ParamMap};
    use omnigraph_compiler::query::ast::{CompOp, Literal};
    use omnigraph_compiler::types::{ExprType, PropType, ScalarType};

    fn scalar(kind: ScalarType, nullable: bool) -> ExprType {
        ExprType::from_prop(&PropType::scalar(kind, nullable))
    }

    fn widened_integer(value: i64) -> IRExpr {
        IRExpr::Cast {
            expr: Box::new(IRExpr::Literal(
                Literal::Integer(i128::from(value)),
                scalar(ScalarType::I32, false),
            )),
            ty: scalar(ScalarType::I64, false),
        }
    }

    fn fuzzy(max_edits: Option<IRExpr>) -> IRExpr {
        IRExpr::Fuzzy {
            field: Box::new(IRExpr::PropAccess {
                variable: "d".into(),
                property: "text".into(),
                ty: scalar(ScalarType::String, false),
            }),
            query: Box::new(IRExpr::Literal(
                Literal::String("needle".into()),
                scalar(ScalarType::String, false),
            )),
            max_edits: max_edits.map(Box::new),
            ty: scalar(ScalarType::Bool, false),
        }
    }

    #[test]
    fn cast_search_options_execute_nondefault_values() {
        let params = ParamMap::new();
        let k = widened_integer(5);
        k.check_types().unwrap();
        assert_eq!(resolve_rrf_k(Some(&k), &params).unwrap(), 5);
        assert_eq!(resolve_rrf_k(None, &params).unwrap(), 60);
        for (max_edits, expected) in [(Some(widened_integer(1)), 1), (None, 2)] {
            let call = fuzzy(max_edits);
            call.check_types().unwrap();
            let Some(SearchFilter::Row(predicate)) = build_search_filter(&call, &params).unwrap()
            else {
                panic!("expected a fuzzy row predicate");
            };
            assert_eq!(
                predicate,
                omnigraph_core::fts_fuzzy::predicate("text", "needle", expected).unwrap()
            );
        }
    }

    #[test]
    fn search_option_payloads_execute_in_their_stored_type() {
        let integer = IRExpr::Param("edits".into(), scalar(ScalarType::I32, false));
        let params = ParamMap::from([("edits".into(), Literal::Float(1.0))]);
        assert_eq!(resolve_to_int(&integer, &params).unwrap(), 1);
        let float = IRExpr::Literal(Literal::Integer(1), scalar(ScalarType::F32, false));
        assert!(resolve_to_int(&float, &ParamMap::new()).is_err());
        let date = IRExpr::Literal(
            Literal::String("2026-10-05".into()),
            scalar(ScalarType::Date, false),
        );
        assert!(resolve_to_string(&date, &ParamMap::new()).is_err());
        let wide = IRExpr::Param("wide".into(), scalar(ScalarType::U64, false));
        let params = ParamMap::from([("wide".into(), Literal::Float(2_f64.powi(63)))]);
        assert_eq!(resolve_to_int(&wide, &params).unwrap(), 1_i128 << 63);
        assert!(resolve_rrf_k(Some(&wide), &params).is_err());
    }

    #[test]
    fn supplied_invalid_search_options_refuse_before_empty_scan_execution() {
        let params = ParamMap::new();
        for option in [
            IRExpr::Literal(Literal::Null, scalar(ScalarType::I64, true)),
            IRExpr::Literal(Literal::Integer(-1), scalar(ScalarType::I64, false)),
            IRExpr::Literal(
                Literal::Integer(i128::from(u32::MAX) + 1),
                scalar(ScalarType::I64, false),
            ),
            IRExpr::Param("missing".into(), scalar(ScalarType::I64, false)),
        ] {
            assert!(resolve_rrf_k(Some(&option), &params).is_err());
            let call = fuzzy(Some(option));
            call.check_types().unwrap();
            let filter = IRExpr::comparison(
                call,
                CompOp::Eq,
                IRExpr::Literal(Literal::Bool(true), scalar(ScalarType::Bool, false)),
            );
            assert!(search_filter(&filter, &params).is_err());
            assert!(ScanFilters::resolve(vec![filter], &params).is_err());
        }
        let zero = IRExpr::Literal(Literal::Integer(0), scalar(ScalarType::I64, false));
        assert!(resolve_rrf_k(Some(&zero), &params).is_err());
        assert!(
            build_search_filter(&fuzzy(Some(zero)), &params)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn nearest_vector_conversion_preserves_the_recorded_list_domain() {
        let value = (1_i128 << 62) + (1_i128 << 38) + 1;
        let expected = 2_f32.powi(62);
        assert!(value as f32 > expected);
        let literal = Literal::List(vec![Literal::Integer(value)]);
        let float = IRExpr::Literal(
            literal.clone(),
            ExprType::from_prop(&PropType::list_of(ScalarType::F64, false)),
        );
        let integer = IRExpr::Literal(
            literal,
            ExprType::from_prop(&PropType::list_of(ScalarType::I64, false)),
        );
        assert_eq!(
            resolve_nearest_query(&float, &ParamMap::new()).unwrap(),
            NearestQuery::Vector(vec![expected])
        );
        assert_eq!(
            resolve_nearest_query(&integer, &ParamMap::new()).unwrap(),
            NearestQuery::Vector(vec![value as f32])
        );
        let vector = IRExpr::Param("vector".into(), scalar(ScalarType::Vector(2), false));
        let params = ParamMap::from([(
            "vector".into(),
            Literal::List(vec![Literal::Float(0.1), Literal::Integer(1)]),
        )]);
        assert_eq!(
            resolve_nearest_query(&vector, &params).unwrap(),
            NearestQuery::Vector(vec![0.1_f32, 1.0])
        );
    }

    #[test]
    fn nearest_refuses_nulls_nonfinite_elements_and_payload_kind_shortcuts() {
        let params = ParamMap::new();
        for query in [
            IRExpr::Literal(Literal::Null, scalar(ScalarType::String, true)),
            IRExpr::Literal(Literal::Null, scalar(ScalarType::Vector(2), true)),
            IRExpr::Literal(
                Literal::List(vec![Literal::Null]),
                ExprType::from_prop(&PropType::list_of(ScalarType::F32, false)),
            ),
            IRExpr::Literal(
                Literal::List(vec![Literal::Float(f64::MAX)]),
                ExprType::from_prop(&PropType::list_of(ScalarType::F64, false)),
            ),
            IRExpr::Literal(
                Literal::List(vec![Literal::Integer(1)]),
                scalar(ScalarType::String, false),
            ),
            IRExpr::Literal(
                Literal::String("needle".into()),
                scalar(ScalarType::Vector(2), false),
            ),
        ] {
            assert!(resolve_nearest_query(&query, &params).is_err(), "{query:?}");
        }
        let text = IRExpr::Param("text".into(), scalar(ScalarType::String, false));
        let params = ParamMap::from([("text".into(), Literal::String("needle".into()))]);
        assert_eq!(
            resolve_nearest_query(&text, &params).unwrap(),
            NearestQuery::Text("needle".into())
        );
    }
}

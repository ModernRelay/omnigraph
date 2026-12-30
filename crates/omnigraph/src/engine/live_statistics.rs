//! BM25 statistics over the live rows of the pinned table version.
//!
//! A BM25 score depends on the corpus: how many documents it holds, how long
//! they are and how many contain each query term. Lance reads those from the
//! index segments, whose statistics "still count rows deleted after indexing"
//! (`Scanner::plan_corpus_query`), so a score would follow the history of the
//! index and change when it is rebuilt. This module hands Lance's own plan the
//! statistics a rebuilt index would hold.
//!
//! - The manifest can prove that there is nothing to correct:
//!   `DatasetPreFilter::create_restricted_deletion_mask` answers `None` only
//!   when every fragment the table ever allocated is present, covered by the
//!   segment and without a deletion file. The plan then stays as it is.
//! - Otherwise `InvertedIndex::bm25_row_stats_for_terms` takes the segment's
//!   statistics without the documents of the rows that are not live. It reads
//!   document lengths and the query terms' postings, never a stored text.
//!
//! The rows no segment covers stay with Lance, whose flat search adds them to
//! the statistics it is given and shares the sum with the indexed search.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use lance::Dataset;
use lance::index::prefilter::DatasetPreFilter;
use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};
use lance::io::exec::fts::{FlatMatchQueryExec, MatchQueryExec};
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::scalar::inverted::query::collect_query_tokens;
use lance_index::scalar::inverted::{InvertedIndex, MemBM25Scorer};
use lance_select::{RowAddrTreeMap, RowSetOps};
use omnigraph_core::dataset_index::is_full_text_index;

use super::{OmniError, Result};

/// `plan`, a `bm25` scan of `text` over `column`, scoring from the live rows of
/// `ds`, and the row ids looked up in the index to leave the other rows out: 0
/// when the stored statistics are proven to count live rows only.
pub(super) async fn score_live_rows(
    ds: &Dataset,
    column: &str,
    text: &str,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, u64)> {
    match LiveStatistics::of(ds, column, text).await? {
        Some(statistics) => Ok((statistics.apply(plan)?, statistics.rows_checked)),
        None => Ok((plan, 0)),
    }
}

/// What the full-text index on one column holds for live rows, for one query.
struct LiveStatistics {
    scorer: Arc<MemBM25Scorer>,
    /// The row ids looked up in the index to leave the other rows out.
    rows_checked: u64,
}

impl LiveStatistics {
    /// `None` when the stored statistics are proven to count live rows only.
    async fn of(ds: &Dataset, column: &str, text: &str) -> Result<Option<Self>> {
        let Some(field) = ds.schema().field(column).map(|field| field.id) else {
            return Ok(None);
        };
        let indices = ds.load_indices().await.map_err(OmniError::storage)?;
        let dataset = Arc::new(ds.clone());
        let mut segments = Vec::new();
        let mut proven = true;
        for segment in indices
            .iter()
            .filter(|index| is_full_text_index(index) && index.fields.contains(&field))
        {
            let covered = segment.fragment_bitmap.clone().ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "full-text index '{}' does not report the fragments it covers",
                    segment.name
                ))
            })?;
            let live =
                match DatasetPreFilter::create_restricted_deletion_mask(dataset.clone(), covered) {
                    Some(mask) => Some(mask.await.map_err(OmniError::storage)?),
                    None => None,
                };
            proven &= live.is_none();
            segments.push((segment.uuid, live));
        }
        if proven {
            return Ok(None);
        }

        let mut terms: Option<Vec<String>> = None;
        let mut rows_checked = 0;
        let (mut tokens, mut documents, mut holding) = (0u64, 0usize, Vec::new());
        for (uuid, live) in segments {
            let index = ds
                .open_scalar_index(column, &uuid, &NoOpMetricsCollector)
                .await
                .map_err(|error| OmniError::storage_context("open full-text index", error))?;
            let index = index
                .as_any()
                .downcast_ref::<InvertedIndex>()
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "full-text index {uuid} on '{column}' is not an inverted index"
                    ))
                })?;
            let terms = terms.get_or_insert_with(|| {
                let tokens = collect_query_tokens(text, &mut index.tokenizer());
                let distinct = distinct_terms(&tokens);
                holding = vec![0usize; distinct.len()];
                distinct
            });
            let rows = match live.as_deref() {
                Some(live) => Some(live.allow_list().ok_or_else(|| {
                    OmniError::manifest_internal(
                        "live rows of a full-text index are not an allow list",
                    )
                })?),
                None => None,
            };
            let (counted, checked) = segment_statistics(ds, index, terms, rows).await?;
            rows_checked += checked;
            tokens += counted.0;
            documents += counted.1;
            for (total, count) in holding.iter_mut().zip(counted.2) {
                *total += count;
            }
        }
        let holding: HashMap<String, usize> =
            terms.unwrap_or_default().into_iter().zip(holding).collect();
        Ok(Some(Self {
            scorer: Arc::new(MemBM25Scorer::new(tokens, documents, holding)),
            rows_checked,
        }))
    }

    /// `plan` scoring with these statistics as the index's part of the corpus.
    fn apply(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut scored = false;
        let plan = plan
            .transform_down(|node| {
                let rebuilt: Arc<dyn ExecutionPlan> =
                    if let Some(flat) = node.downcast_ref::<FlatMatchQueryExec>() {
                        // Adds the rows it reads and publishes the sum to the
                        // indexed search. `with_limit` is the node's one public
                        // copy that keeps that link, and a flat search ignores
                        // the limit.
                        let limit = flat.params().limit.unwrap_or(usize::MAX);
                        Arc::new(
                            flat.with_limit(limit)
                                .with_base_scorer(Arc::clone(&self.scorer)),
                        )
                    } else if let Some(indexed) = node.downcast_ref::<MatchQueryExec>() {
                        if indexed.has_shared_scorer() {
                            return Ok(Transformed::no(node));
                        }
                        Arc::new(self.rescored(indexed))
                    } else {
                        scored |= node.is::<EmptyExec>();
                        return Ok(Transformed::no(node));
                    };
                scored = true;
                Ok(Transformed::new(rebuilt, true, TreeNodeRecursion::Jump))
            })
            .map_err(OmniError::datafusion)?
            .data;
        if !scored {
            return Err(OmniError::manifest_internal(
                "a BM25 plan holds no full-text search to give the live statistics to",
            ));
        }
        Ok(plan)
    }

    /// The copy `MatchQueryExec` documents, with this scorer.
    fn rescored(&self, indexed: &MatchQueryExec) -> MatchQueryExec {
        let (dataset, query, params, prefilter) = (
            indexed.dataset().clone(),
            indexed.query().clone(),
            indexed.params().clone(),
            indexed.prefilter_source().clone(),
        );
        let granularity = indexed.document_granularity();
        let copy = match indexed.preset_segments() {
            Some(segments) => MatchQueryExec::new_with_segments_and_document_granularity(
                dataset,
                query,
                params,
                prefilter,
                segments.to_vec(),
                granularity,
            ),
            None => MatchQueryExec::new_with_document_granularity(
                dataset,
                query,
                params,
                prefilter,
                granularity,
            ),
        }
        .with_external_mask(indexed.external_mask().cloned())
        .with_base_scorer(Arc::clone(&self.scorer));
        match indexed.overlay_block() {
            Some(mask) => copy.with_overlay_block(mask.clone()),
            None => copy,
        }
    }
}

/// Keep the order used by the frequency vector. A linear search for each
/// term makes long queries with mostly distinct terms quadratic.
fn distinct_terms<'a>(tokens: impl IntoIterator<Item = &'a String>) -> Vec<String> {
    let mut seen = HashSet::new();
    tokens
        .into_iter()
        .filter(|token| seen.insert(token.as_str()))
        .cloned()
        .collect()
}

/// `(tokens, documents, documents holding each term)`.
type Counts = (u64, usize, Vec<usize>);

/// Count the live contribution and the ids probed. Lance subtracts a
/// supplied set from the whole segment. Use the smaller set and request
/// separate totals only when subtracting live ids yields the stale counts.
async fn segment_statistics(
    ds: &Dataset,
    index: &InvertedIndex,
    terms: &[String],
    live: Option<&RowAddrTreeMap>,
) -> Result<(Counts, u64)> {
    let without = async |rows: Option<&RowAddrTreeMap>| {
        index
            .bm25_row_stats_for_terms(terms, rows, None)
            .await
            .map_err(|error| OmniError::storage_context("full-text statistics", error))
    };
    let Some(live) = live else {
        return Ok((without(None).await?, 0));
    };
    let live_rows = live.len().ok_or_else(|| {
        OmniError::manifest_internal("live rows of a full-text index are not enumerable")
    })?;
    let manifest = ds.manifest();
    if !manifest.uses_stable_row_ids() {
        return Err(OmniError::manifest_internal(
            "a graph table has no stable row ids",
        ));
    }
    if manifest.next_row_id.saturating_sub(live_rows) <= live_rows {
        // Every id the table ever assigned, without the live ones.
        let mut others = RowAddrTreeMap::new();
        others.insert_range(0..manifest.next_row_id);
        let others = others - live;
        let checked = others.len().unwrap_or(0);
        return Ok((without(Some(&others)).await?, checked));
    }
    let stored = without(None).await?;
    let lost = without(Some(live)).await?;
    Ok((
        (
            stored.0 - lost.0,
            stored.1 - lost.1,
            stored
                .2
                .iter()
                .zip(lost.2)
                .map(|(all, lost)| all - lost)
                .collect(),
        ),
        live_rows,
    ))
}

#[cfg(test)]
mod tests {
    use super::distinct_terms;

    #[test]
    fn distinct_terms_keep_the_first_appearance_of_each() {
        let tokens = ["b", "a", "b", "c", "a", "d", "c"].map(String::from);
        assert_eq!(distinct_terms(&tokens), ["b", "a", "c", "d"]);
        assert!(distinct_terms(&[]).is_empty());
    }
}

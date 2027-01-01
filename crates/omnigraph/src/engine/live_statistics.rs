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

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::union::UnionExec;
use lance::Dataset;
use lance::index::DatasetIndexInternalExt;
use lance::index::prefilter::DatasetPreFilter;
use lance::index::scalar::load_segments;
use lance::io::exec::fts::{FlatMatchQueryExec, MatchQueryExec, SharedFtsScorerExec};
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::scalar::inverted::query::collect_query_tokens;
use lance_index::scalar::inverted::{DocumentGranularity, InvertedIndex, MemBM25Scorer};
use lance_select::{RowAddrTreeMap, RowSetOps};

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

#[derive(Clone, Copy)]
enum Scope {
    Scan,
    Corpus,
    Arm,
}

impl LiveStatistics {
    /// `None` when no indexed statistics need correction.
    async fn of(ds: &Dataset, column: &str, text: &str) -> Result<Option<Self>> {
        // An overlay can replace indexed text without moving or deleting a row.
        // Graph writes currently rewrite rows or whole columns.
        let field = ds.schema().field(column).ok_or_else(|| {
            OmniError::manifest_internal(format!("missing BM25 column '{column}'"))
        })?;
        if ds.manifest().fragments.iter().any(|fragment| {
            fragment
                .overlays
                .iter()
                .any(|overlay| overlay.data_file.fields.contains(&field.id))
        }) {
            return Err(OmniError::manifest_internal(format!(
                "cannot prove BM25 statistics for overlaid column '{column}'"
            )));
        }
        let Some(indices) = load_segments(ds, column, DocumentGranularity::Row)
            .await
            .map_err(OmniError::storage)?
        else {
            // A newly created table can have neither fragments nor a declaration.
            if ds.manifest().fragments.is_empty() {
                return Ok(None);
            }
            return Err(OmniError::manifest_internal(format!(
                "no row full-text index for '{column}'"
            )));
        };
        let dataset = Arc::new(ds.clone());
        let mut segments = Vec::new();
        let mut proven = true;
        for segment in indices {
            let covered = segment.fragment_bitmap.ok_or_else(|| {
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
        self.bind(plan, Scope::Scan)
            .map(|bound| bound.data)
            .map_err(OmniError::datafusion_internal)
    }

    // Only the shared corpus may fork. Stop at the scoring leaves: their
    // children supply candidates or documents and can branch independently.
    fn bind(
        &self,
        node: Arc<dyn ExecutionPlan>,
        scope: Scope,
    ) -> datafusion::common::Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let unsupported = || {
            datafusion::error::DataFusionError::Internal(format!(
                "unsupported BM25 scoring plan at {}",
                node.name()
            ))
        };
        // Lance can project or take columns above an empty scan. An empty
        // arm of a shared corpus cannot publish or consume statistics.
        if matches!(scope, Scope::Scan) && node.is::<EmptyExec>() {
            return Ok(Transformed::no(node));
        }
        if let Some(indexed) = node.downcast_ref::<MatchQueryExec>() {
            return match scope {
                Scope::Scan if !indexed.has_shared_scorer() => {
                    Ok(Transformed::yes(Arc::new(self.rescored(indexed))))
                }
                Scope::Arm
                    if indexed.has_shared_scorer()
                        && indexed.base_scorer().is_none()
                        && indexed.prepared_query().is_none() =>
                {
                    Ok(Transformed::no(node))
                }
                _ => Err(unsupported()),
            };
        }
        if let Some(flat) = node.downcast_ref::<FlatMatchQueryExec>() {
            if !matches!(scope, Scope::Arm) || !flat.has_shared_scorer() {
                return Err(unsupported());
            }
            // The only public copy retaining the scorer link. Flat execution
            // ignores the limit and publishes the sum before filtering.
            let limit = flat.params().limit.unwrap_or(usize::MAX);
            return Ok(Transformed::yes(Arc::new(
                flat.with_limit(limit)
                    .with_base_scorer(Arc::clone(&self.scorer)),
            )));
        }
        let next = if let Some(owner) = node.downcast_ref::<SharedFtsScorerExec>() {
            if !matches!(scope, Scope::Scan) {
                return Err(unsupported());
            }
            // Lance checks that exactly one producer and one consumer share
            // this owner's scorer by identity, independent of branch order.
            owner.binding()?;
            Scope::Corpus
        } else {
            match (scope, node.children().len()) {
                (Scope::Corpus, 2) if node.is::<UnionExec>() => Scope::Arm,
                (_, 1) => scope,
                _ => return Err(unsupported()),
            }
        };
        node.map_children(|child| self.bind(child, next))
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
    use super::*;
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;

    #[test]
    fn empty_branch_does_not_certify_other_outputs() {
        let statistics = LiveStatistics {
            scorer: Arc::new(MemBM25Scorer::new(0, 0, HashMap::new())),
            rows_checked: 0,
        };
        let schema = Arc::new(arrow_schema::Schema::empty());
        let empty: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));
        assert!(statistics.apply(empty.clone()).is_ok());
        let projected = datafusion::physical_plan::projection::ProjectionExec::try_new(
            [(
                datafusion::physical_expr::expressions::lit(1_i32),
                "value".to_owned(),
            )],
            empty.clone(),
        )
        .unwrap();
        assert!(statistics.apply(Arc::new(projected)).is_ok());
        assert!(statistics.bind(empty.clone(), Scope::Arm).is_err());
        let mixed =
            UnionExec::try_new(vec![empty, Arc::new(PlaceholderRowExec::new(schema))]).unwrap();
        assert!(statistics.apply(mixed).is_err());
    }

    // A graph rebuild replaces all segments. Use Lance directly to force an
    // append-only delta and a competing logical index over the same field.
    #[tokio::test]
    async fn counts_only_the_selected_indexes_live_documents() {
        use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
        use lance::dataset::{WriteMode, WriteParams};
        use lance::index::DatasetIndexExt;
        use lance_index::{IndexType, optimize::OptimizeOptions};

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("docs.lance");
        let write = |mode, texts: Vec<&'static str>| {
            let batch = RecordBatch::try_from_iter([(
                "text",
                Arc::new(StringArray::from(texts)) as arrow_array::ArrayRef,
            )])
            .unwrap();
            let schema = batch.schema();
            // forbidden-api-allow: isolated Lance fixture with competing indexes that graph publication excludes.
            Dataset::write(
                RecordBatchIterator::new(vec![Ok(batch)], schema),
                uri.to_str().unwrap(),
                Some(WriteParams {
                    mode,
                    enable_stable_row_ids: true,
                    ..Default::default()
                }),
            )
        };
        let mut ds = write(WriteMode::Create, vec!["alpha alpha", "beta", "gamma"])
            .await
            .unwrap();
        for name in ["first", "second"] {
            ds.create_index(
                &["text"],
                IndexType::Inverted,
                Some(name.into()),
                &omnigraph_core::fts_compat::index_params(),
                true,
            )
            .await
            .unwrap();
        }
        assert!(
            LiveStatistics::of(&ds, "text", "alpha beta")
                .await
                .unwrap()
                .is_none(),
            "one segment covers all live rows without deletions"
        );
        let mut ds = write(WriteMode::Append, vec!["alpha beta", "the of"])
            .await
            .unwrap();
        ds.optimize_indices(&OptimizeOptions::append())
            .await
            .unwrap();
        let stats = LiveStatistics::of(&ds, "text", "alpha beta")
            .await
            .unwrap()
            .expect("each segment covers only its own fragments");
        assert_eq!((stats.scorer.num_docs, stats.scorer.total_tokens), (4, 6));
        assert_eq!(stats.scorer.token_docs["beta"], 2);
        ds.delete("text = 'beta'").await.unwrap();
        let selected = load_segments(&ds, "text", DocumentGranularity::Row)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(selected.len(), 2);
        assert_eq!(
            ds.load_indices()
                .await
                .unwrap()
                .iter()
                .filter(|i| i.fields == selected[0].fields)
                .count(),
            4
        );
        let stats = LiveStatistics::of(&ds, "text", "alpha beta")
            .await
            .unwrap()
            .unwrap();
        assert_eq!((stats.scorer.num_docs, stats.scorer.total_tokens), (3, 5));
        assert_eq!(stats.scorer.token_docs["alpha"], 2);
        assert_eq!(stats.scorer.token_docs["beta"], 1);
    }

    #[test]
    fn distinct_terms_keep_the_first_appearance_of_each() {
        let tokens = ["b", "a", "b", "c", "a", "d", "c"].map(String::from);
        assert_eq!(distinct_terms(&tokens), ["b", "a", "c", "d"]);
        assert!(distinct_terms(&[]).is_empty());
    }
}

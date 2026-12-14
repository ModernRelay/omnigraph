use std::collections::{BTreeMap, BTreeSet, HashSet};

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::prelude::Expr;
use lance::Dataset;
use lance::dataset::scanner::Scanner;
use lance::index::DatasetIndexExt;
use lance::index::scalar::IndexDetails;
use lance_index::is_system_index;
use lance_table::format::IndexMetadata;

use crate::error::{OmniError, Result};

/// Whether a `key_col IN (...)` scan on a dataset will be served by the
/// persisted scalar (BTREE) index, or silently fall back to a full filtered
/// scan. Detection-only (metadata, no IO); the scan returns the correct rows
/// either way. Surfaced by the indexed traversal path so the silent perf
/// fallback is observable, and available to a future cost-based planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexCoverage {
    /// The column has a usable BTREE and every fragment records `physical_rows`.
    Indexed,
    /// Lance will not use the scalar index for this scan (correct, full scan).
    Degraded { reason: String },
}

/// Which FTS-index columns a filter expression reads through
/// `contains_tokens(column, ...)`. `all_columns` is the fail-closed verdict
/// for a call whose first argument is not a plain column.
#[derive(Debug, Default)]
pub struct FtsFilterDemand {
    pub all_columns: bool,
    pub columns: HashSet<String>,
}

impl FtsFilterDemand {
    pub fn from_filter(filter: &Expr) -> Self {
        let mut demand = Self::default();
        filter
            .apply(|expr| {
                if let Expr::ScalarFunction(function) = expr
                    && function.name() == "contains_tokens"
                {
                    match function.args.first() {
                        Some(Expr::Column(column)) => {
                            demand.columns.insert(column.name.clone());
                        }
                        // An unfamiliar expression must not bypass the gate.
                        _ => demand.all_columns = true,
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("the visitor returns Ok on every node");
        demand
    }

    pub fn merge(&mut self, other: Self) {
        self.all_columns |= other.all_columns;
        self.columns.extend(other.columns);
    }

    pub fn is_empty(&self) -> bool {
        !self.all_columns && self.columns.is_empty()
    }
}

/// Check only full-text reads, against this exact snapshot's artifacts.
/// SQL SDK filters are inspected as typed expressions, not string-matched.
pub async fn validate_full_text_scan(ds: &Dataset, scanner: &Scanner) -> Result<()> {
    let filter_demand = match scanner.get_expr_filter().map_err(OmniError::storage)? {
        Some(filter) => FtsFilterDemand::from_filter(&filter),
        None => FtsFilterDemand::default(),
    };
    validate_full_text_demand(ds, filter_demand).await
}

/// The validation proper, over an already-derived demand: what the filters
/// read through `contains_tokens`. A raw filter names no field analysis, and
/// [`crate::fts_compat::verify_index`] qualifies a segment only for the
/// accepted fingerprint of the field it serves, so a raw filter over a column
/// that holds a full-text segment refuses with
/// [`OmniError::FullTextIndexRebuildRequired`] before it reads the postings.
/// A column without a segment has no postings to read. No lexical query
/// reads a full-text index; the exact scan answers it.
pub async fn validate_full_text_demand(ds: &Dataset, filter_demand: FtsFilterDemand) -> Result<()> {
    crate::instrumentation::record_fts_validation();
    let all_columns = filter_demand.all_columns;
    let requested = filter_demand.columns;
    if !all_columns && requested.is_empty() {
        return Ok(());
    }
    let fields: HashSet<_> = requested
        .iter()
        .filter_map(|column| ds.schema().field(column).map(|field| field.id))
        .collect();
    // Ordinary reads return above without allocating. Keep the optional
    // storage-validation future out of every caller's scan/count state.
    Box::pin(async move {
        let indices = ds.load_indices().await.map_err(OmniError::storage)?;
        if let Some(index) = indices.iter().find(|index| {
            (is_full_text_index(index) || index.index_details.is_none())
                && (all_columns || index.fields.iter().any(|field| fields.contains(field)))
        }) {
            return Err(OmniError::FullTextIndexRebuildRequired {
                index: index.name.clone(),
                reason: format!(
                    "a raw `contains_tokens` filter names no field analysis, so no full-text \
                     segment qualifies for it (index UUID {})",
                    index.uuid
                ),
            });
        }
        Ok(())
    })
    .await
}

pub fn is_full_text_index(index: &IndexMetadata) -> bool {
    index
        .index_details
        .as_ref()
        .is_some_and(|details| IndexDetails(details.clone()).supports_fts())
}

/// The current fragments that the segments of one index cover together.
///
/// Lance stores an index as one or more segments under one name and serves a
/// scan from the union of their fragment bitmaps: `scalar_index_info` unions
/// each `(column, name)` entry and `unindexed_fragments` does the same. This is
/// the one place Omnigraph computes that union, for the planner's index facts,
/// the run-time key-column check and maintenance's lag reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentCoverage {
    /// Current fragments that a segment reporting its bitmap covers.
    pub covered: BTreeSet<u64>,
    /// Whether every segment reports its bitmap. When one does not, `covered`
    /// is a lower bound and Omnigraph treats the coverage as unknown. Each
    /// caller decides what unknown means for its decision.
    ///
    /// For scalar search this is more conservative than Lance 13.
    /// `unindexed_fragments` errors on such a segment, but
    /// `scalar_index_info` first filters out every segment whose bitmap is
    /// absent, empty, or holds no current fragment, except a full-text
    /// segment, and serves the union of the others. So a BTREE with one
    /// complete segment and one segment without a bitmap is used by Lance
    /// but is unknown (and run-time `Degraded`) here. Only a full-text
    /// segment without a bitmap makes Lance's own entry unknown. The
    /// difference is cost only.
    pub known: bool,
}

impl SegmentCoverage {
    pub fn of<'a>(
        segments: impl IntoIterator<Item = &'a IndexMetadata>,
        current: &BTreeSet<u64>,
    ) -> Self {
        let mut coverage = Self {
            covered: BTreeSet::new(),
            known: true,
        };
        for segment in segments {
            match segment.fragment_bitmap.as_ref() {
                Some(bitmap) => coverage.covered.extend(
                    bitmap
                        .iter()
                        .map(u64::from)
                        .filter(|fragment| current.contains(fragment)),
                ),
                None => coverage.known = false,
            }
        }
        coverage
    }

    /// Known coverage of every fragment in `current`.
    pub fn covers_every(&self, current: &BTreeSet<u64>) -> bool {
        self.known && self.covered.len() == current.len()
    }
}

/// The ids of the dataset's current fragments.
pub fn current_fragments(ds: &Dataset) -> BTreeSet<u64> {
    ds.fragments().iter().map(|fragment| fragment.id).collect()
}

/// Whether `index` is a BTREE, by the plugin its details name. Details Lance
/// cannot resolve to a plugin are not a BTREE, whatever their type URL says.
pub fn is_btree_index(index: &IndexMetadata) -> bool {
    index.index_details.as_ref().is_some_and(|details| {
        IndexDetails(details.clone())
            .get_plugin()
            .is_ok_and(|plugin| plugin.name() == "BTree")
    })
}

/// Metadata-only check (no IO) of whether a `key_col IN (...)` filter on `ds`
/// will be served by persisted BTREE coverage of the whole table, or read
/// some fragments by a full filtered scan. The scan returns the correct rows
/// either way; this decides cost and surfaces the fallback.
///
/// It is the planner's rule (`IndexFact::fully_covers_btree` over every
/// index keyed on the column, built in the engine's `plan_source::indexes`),
/// so a run that has to probe coverage decides as a plan would: every index
/// keyed on `column` is a BTREE whose segments together cover every current
/// fragment, coverage is known, the table has a fragment, and every fragment
/// records `physical_rows` (Lance disables scalar indices for the whole scan
/// otherwise, `dataset/scanner.rs` `create_filter_plan`).
pub async fn key_column_index_coverage(ds: &Dataset, column: &str) -> Result<IndexCoverage> {
    let Some(field_id) = ds.schema().field(column).map(|field| field.id) else {
        return Ok(IndexCoverage::Degraded {
            reason: format!("column '{}' not in schema", column),
        });
    };
    let indices = ds.load_indices().await.map_err(OmniError::storage)?;
    Ok(key_column_coverage(
        &indices,
        field_id,
        column,
        &current_fragments(ds),
        ds.fragments()
            .iter()
            .all(|fragment| fragment.physical_rows.is_some()),
    ))
}

/// The current fragments of `ds` that a `key_col IN (...)` filter reads by a
/// filtered scan beside the BTREE, under [`key_column_index_coverage`]'s
/// rule: `None` when Lance serves no part of the filter from a BTREE (no
/// BTREE, another index kind on the column, unknown coverage, a fragment
/// without `physical_rows`, or no fragment), else the widest tail one index
/// on the column leaves uncovered. Lance plans the filter once per uncovered
/// fragment, so `fragments` counts the copies of the IN list a probe holds.
pub async fn key_column_uncovered_tail(
    ds: &Dataset,
    column: &str,
) -> Result<Option<KeyColumnTail>> {
    let Some(field_id) = ds.schema().field(column).map(|field| field.id) else {
        return Ok(None);
    };
    let indices = ds.load_indices().await.map_err(OmniError::storage)?;
    let Ok(tails) = key_column_tails(
        &indices,
        field_id,
        column,
        &current_fragments(ds),
        ds.fragments()
            .iter()
            .all(|fragment| fragment.physical_rows.is_some()),
    ) else {
        return Ok(None);
    };
    let mut widest = KeyColumnTail {
        fragments: 0,
        data_file_bytes: Some(0),
    };
    for (_, tail) in tails {
        let Ok(uncovered) = tail else {
            return Ok(None);
        };
        let data_file_bytes = ds
            .fragments()
            .iter()
            .filter(|fragment| uncovered.contains(&fragment.id))
            .flat_map(|fragment| fragment.files.iter())
            .try_fold(0u64, |total, file| {
                file.file_size_bytes
                    .get()
                    .map(|size| total.saturating_add(size.get()))
            });
        widest = KeyColumnTail {
            fragments: widest.fragments.max(uncovered.len()),
            data_file_bytes: widest
                .data_file_bytes
                .zip(data_file_bytes)
                .map(|(widest, bytes)| widest.max(bytes)),
        };
    }
    Ok(Some(widest))
}

/// The current fragments of `ds` on which every index keyed on `column` is a
/// BTREE that covers them, under [`key_column_index_coverage`]'s rule: on
/// these Lance answers a `column IN (...)` test from the index and plans no
/// filter, and on every other fragment it plans the filter, with its own copy
/// of the key list. Empty when no BTREE can serve the column (none, another
/// index kind, a segment that does not report its coverage, a fragment
/// without `physical_rows`), since Lance then filters every fragment.
pub async fn key_column_covered_fragments(ds: &Dataset, column: &str) -> Result<BTreeSet<u64>> {
    let Some(field_id) = ds.schema().field(column).map(|field| field.id) else {
        return Ok(BTreeSet::new());
    };
    let indices = ds.load_indices().await.map_err(OmniError::storage)?;
    let current = current_fragments(ds);
    let Ok(tails) = key_column_tails(
        &indices,
        field_id,
        column,
        &current,
        ds.fragments()
            .iter()
            .all(|fragment| fragment.physical_rows.is_some()),
    ) else {
        return Ok(BTreeSet::new());
    };
    let mut covered = current;
    for (_, tail) in tails {
        let Ok(uncovered) = tail else {
            return Ok(BTreeSet::new());
        };
        covered.retain(|fragment| !uncovered.contains(fragment));
    }
    Ok(covered)
}

/// The fragments a BTREE on a key column leaves uncovered, as
/// [`key_column_uncovered_tail`] reports them: the largest count of such
/// fragments one index leaves, and the largest total of their data-file
/// sizes as the manifest records them, `None` when a file's size is not
/// recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyColumnTail {
    pub fragments: usize,
    pub data_file_bytes: Option<u64>,
}

/// [`key_column_index_coverage`] over already-loaded metadata.
pub fn key_column_coverage(
    indices: &[IndexMetadata],
    field_id: i32,
    column: &str,
    current: &BTreeSet<u64>,
    physical_rows_known: bool,
) -> IndexCoverage {
    match key_column_tails(indices, field_id, column, current, physical_rows_known) {
        Err(reason) => IndexCoverage::Degraded { reason },
        Ok(tails) => {
            for (name, tail) in tails {
                match tail {
                    Err(reason) => return IndexCoverage::Degraded { reason },
                    Ok(uncovered) if uncovered.is_empty() => {}
                    Ok(uncovered) => {
                        let uncovered = uncovered.len();
                        return IndexCoverage::Degraded {
                            reason: format!(
                                "{uncovered} fragment(s) not covered by the index '{name}' on '{column}'"
                            ),
                        };
                    }
                }
            }
            IndexCoverage::Indexed
        }
    }
}

/// Each index keyed on `field_id`, in name order, with the current fragments
/// it leaves uncovered or why it cannot serve the column; `Err`
/// when no BTREE can serve it at all.
#[allow(clippy::type_complexity)]
fn key_column_tails<'a>(
    indices: &'a [IndexMetadata],
    field_id: i32,
    column: &str,
    current: &BTreeSet<u64>,
    physical_rows_known: bool,
) -> std::result::Result<Vec<(&'a str, std::result::Result<BTreeSet<u64>, String>)>, String> {
    let mut by_name = BTreeMap::<&str, Vec<&IndexMetadata>>::new();
    for index in indices
        .iter()
        .filter(|index| !is_system_index(index) && index.keyed_field() == Some(field_id))
    {
        by_name.entry(index.name.as_str()).or_default().push(index);
    }
    if !by_name
        .values()
        .any(|segments| segments.iter().all(|segment| is_btree_index(segment)))
    {
        return Err(format!("no BTREE index on '{}'", column));
    }
    if !physical_rows_known {
        return Err("a fragment is missing physical_rows".to_string());
    }
    if current.is_empty() {
        return Err(format!("no fragment to index on '{}'", column));
    }
    Ok(by_name
        .into_iter()
        .map(|(name, segments)| {
            if !segments.iter().all(|segment| is_btree_index(segment)) {
                return (
                    name,
                    Err(format!("index '{}' on '{}' is not a BTREE", name, column)),
                );
            }
            let coverage = SegmentCoverage::of(segments, current);
            if !coverage.known {
                return (
                    name,
                    Err(format!(
                        "index '{}' on '{}' does not report its fragment coverage",
                        name, column
                    )),
                );
            }
            (
                name,
                Ok(current.difference(&coverage.covered).copied().collect()),
            )
        })
        .collect())
}

/// True if any non-system index on `ds` leaves at least one current
/// fragment uncovered by all of its segments together, i.e. rows that the
/// index does not yet account for (appended after the index was built, or
/// rewritten by compaction). Such fragments are scanned unindexed until index
/// maintenance covers them (full-text requires explicit rebuilding). Returns
/// false when every index covers every fragment, or when the table has no
/// (non-system) indices to optimize. Unknown coverage (a segment without a
/// fragment bitmap) is not evidence of uncovered rows, as for the fold's lag.
///
/// This reports physical coverage, not whether ordinary optimize can fix it.
pub async fn has_unindexed_fragments(ds: &Dataset) -> Result<bool> {
    let indices = ds.load_indices().await.map_err(OmniError::storage)?;
    let current = current_fragments(ds);
    let mut by_name = BTreeMap::<&str, Vec<&IndexMetadata>>::new();
    for index in indices.iter().filter(|index| !is_system_index(index)) {
        by_name.entry(index.name.as_str()).or_default().push(index);
    }
    Ok(by_name.into_values().any(|segments| {
        let coverage = SegmentCoverage::of(segments, &current);
        coverage.known && !coverage.covers_every(&current)
    }))
}

/// The user segments keyed on exactly `field_id`: the one enumeration the
/// planner (`has_*_on`) and `index status` both read an index's segments by.
pub fn user_segments_for_field(
    indices: &[IndexMetadata],
    field_id: i32,
) -> impl Iterator<Item = &IndexMetadata> {
    indices
        .iter()
        .filter(|index| !is_system_index(index))
        .filter(move |index| index.fields.len() == 1 && index.fields[0] == field_id)
}

pub async fn user_indices_for_column(ds: &Dataset, column: &str) -> Result<Vec<IndexMetadata>> {
    let field_id = ds
        .schema()
        .field(column)
        .map(|field| field.id)
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "dataset is missing expected index column '{}'",
                column
            ))
        })?;
    let indices = ds.load_indices().await.map_err(OmniError::storage)?;
    Ok(user_segments_for_field(&indices, field_id)
        .cloned()
        .collect())
}

/// A scalar index family Omnigraph builds on a declared property
/// (the query language RFC, section 4): BTREE for equality, ranges and
/// order, BITMAP for an enum or `Bool`, LABEL_LIST for a list's membership and
/// NGRAM for a String's substring test. Every family is derived acceleration;
/// a fold rebuilds an index whole in its own family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ScalarIndexFamily {
    BTree,
    Bitmap,
    LabelList,
    NGram,
}

impl ScalarIndexFamily {
    /// The family of `index`, read from its details type URL; `None` for any
    /// other index (full text, vector, a zone map or Bloom filter another
    /// writer built, or one with no details).
    pub fn of(index: &IndexMetadata) -> Option<Self> {
        let url = &index.index_details.as_ref()?.type_url;
        let message = url.rsplit(['.', '/']).next()?;
        [
            (Self::BTree, "BTreeIndexDetails"),
            (Self::Bitmap, "BitmapIndexDetails"),
            (Self::LabelList, "LabelListIndexDetails"),
            (Self::NGram, "NGramIndexDetails"),
        ]
        .into_iter()
        .find_map(|(family, details)| (message == details).then_some(family))
    }

    /// The Lance index type that builds this family.
    pub fn index_type(self) -> lance_index::IndexType {
        match self {
            Self::BTree => lance_index::IndexType::BTree,
            Self::Bitmap => lance_index::IndexType::Bitmap,
            Self::LabelList => lance_index::IndexType::LabelList,
            Self::NGram => lance_index::IndexType::NGram,
        }
    }

    /// The family's name in reports and index names (`btree`, `bitmap`,
    /// `label_list`, `ngram`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BTree => "btree",
            Self::Bitmap => "bitmap",
            Self::LabelList => "label_list",
            Self::NGram => "ngram",
        }
    }
}

/// Whether `column` of `ds` carries an index of `family`.
pub async fn has_scalar_index_on(
    ds: &Dataset,
    column: &str,
    family: ScalarIndexFamily,
) -> Result<bool> {
    let indices = user_indices_for_column(ds, column).await?;
    Ok(indices
        .iter()
        .any(|index| ScalarIndexFamily::of(index) == Some(family)))
}

/// Whether `index` is a BTREE by its details' type URL: the rule the planner
/// builds by ([`has_btree_index_on`]) and `index status` reports by.
pub fn is_btree_details(index: &IndexMetadata) -> bool {
    index
        .index_details
        .as_ref()
        .is_some_and(|details| details.type_url.ends_with("BTreeIndexDetails"))
}

/// Whether `index` is a vector index.
pub fn is_vector_index(index: &IndexMetadata) -> bool {
    index
        .index_details
        .as_ref()
        .is_some_and(|details| IndexDetails(details.clone()).is_vector())
}

pub async fn has_btree_index_on(ds: &Dataset, column: &str) -> Result<bool> {
    let indices = user_indices_for_column(ds, column).await?;
    Ok(indices.iter().any(is_btree_details))
}

pub async fn has_fts_index_on(ds: &Dataset, column: &str) -> Result<bool> {
    let indices = user_indices_for_column(ds, column).await?;
    Ok(indices.iter().any(|index| {
        index
            .index_details
            .as_ref()
            .map(|details| IndexDetails(details.clone()).supports_fts())
            .unwrap_or(false)
    }))
}

/// Whether index segment `index` covers no fragment: its fragment bitmap is
/// present and empty, so it holds no rows. Lance uses the same test, for
/// every index kind, when it reports a segment's statistics as an empty
/// object. A segment without a bitmap has unknown coverage, not none.
pub fn covers_no_fragment(index: &IndexMetadata) -> bool {
    index
        .fragment_bitmap
        .as_ref()
        .is_some_and(|bitmap| bitmap.is_empty())
}

/// Whether `index` is an untrained full-text segment: an empty fragment
/// bitmap and no postings. It only declares a declared column's analyzer,
/// which Lance applies to every row no segment covers, and indexes no row.
pub fn is_untrained_full_text(index: &IndexMetadata) -> bool {
    is_full_text_index(index) && covers_no_fragment(index)
}

/// Whether a full-text segment on `column` holds postings: it covers a
/// fragment, or its coverage is unknown ([`is_untrained_full_text`] does not).
pub async fn has_fts_postings_on(ds: &Dataset, column: &str) -> Result<bool> {
    let indices = user_indices_for_column(ds, column).await?;
    Ok(indices
        .iter()
        .any(|index| is_full_text_index(index) && !is_untrained_full_text(index)))
}

pub async fn has_vector_index_on(ds: &Dataset, column: &str) -> Result<bool> {
    let indices = user_indices_for_column(ds, column).await?;
    Ok(indices.iter().any(is_vector_index))
}

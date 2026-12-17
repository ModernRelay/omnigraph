//! Finds the changed rows of one interval from Lance fragment metadata, so the change
//! enumerator can skip the full merge (RFC-030 §4.2 and §4.3).
//!
//! [`super::enumerate`] can always derive the changes between two pinned versions by an
//! ordered merge of both, at a cost of the whole dataset. This module decides, per
//! interval, whether the one transaction between them shows the same changes: candidate
//! rows are in the child fragments it added, and before-images are in the parent
//! fragments it updated or removed. On any doubt the caller runs the full merge.
//!
//! **Two proofs admit an interval** ([`IntervalProof`]). On the stamp path the
//! endpoints are linear versions one apart, and a window over
//! `_row_last_updated_at_version` drops the rows that a fragment rewrite carried along.
//! On the commit path (RFC "Detached-only tables", Change discovery) the `to` side is a
//! detached pin whose recorded transaction names the opened `from` version as its base.
//! Every row of a new fragment was written by that commit, so it needs no window, and a
//! `Delete` can be derived when its transaction records the removed ids
//! (`omnigraph.deleted_ids`).
//!
//! One engine transaction never both writes and deletes rows, because the D2 rule
//! refuses such a mutation when it is parsed. [`transaction_is_row_set_preserving`]
//! says which transactions can be trusted to delete nothing.

use std::collections::HashSet;

use datafusion::prelude::{Expr, col, lit};
use lance::Dataset;
use lance::dataset::transaction::{Operation, Transaction, UpdateMode};
use lance_table::format::Fragment;

use super::enumerate::{Emit, next_emit};
use super::model::{ChangeFeedScope, ChangeOpKind};
use super::row_compare::{OrderedRows, ScanTargets, rows_equal_across_vintages};
use super::row_identity::{row_id_filter, row_identity_plan, verify_emit_agreement};
use crate::db::DatasetEntry;
use crate::error::Result;
use crate::staging::is_detached_version;
use crate::table_store::{
    StagedTransactionIdentity, has_insert_absence_certificate, has_no_by_source_delete_marker,
    load_deleted_ids,
};
use omnigraph_compiler::SystemColumns;

/// With more recorded ids than this, the delete emitter filters by its id set alone and
/// pushes no `IN` list into the parent scan.
const DELETE_ID_FILTER_MAX: usize = 1024;

/// Whether the operation can only add rows or modify them in place, never remove, reuse
/// or re-stamp a logical id.
///
/// The match has no wildcard arm, so a new Lance `Operation` does not compile until
/// someone classifies it (RFC-030 §9).
pub(crate) fn operation_is_row_set_preserving(operation: &Operation) -> bool {
    match operation {
        Operation::Append { .. } => true,
        // Every keyed write of the engine is a `RewriteRows` merge. Another mode is a
        // column patch, which the caller handles, or foreign.
        Operation::Update { update_mode, .. } => update_mode == &Some(UpdateMode::RewriteRows),
        Operation::Delete { .. }
        | Operation::Overwrite { .. }
        | Operation::CreateIndex { .. }
        | Operation::Rewrite { .. }
        | Operation::DataReplacement { .. }
        | Operation::DataOverlay { .. }
        | Operation::Merge { .. }
        | Operation::Restore { .. }
        | Operation::ReserveFragments { .. }
        | Operation::Project { .. }
        | Operation::UpdateConfig { .. }
        | Operation::UpdateMemWalState { .. }
        | Operation::Clone { .. }
        | Operation::UpdateBases { .. }
        | Operation::Unknown { .. }
        | Operation::CompositeOperation(_) => false,
    }
}

/// A column patch, as an `update` stages for issue #1264: data files attached to
/// existing fragments, with no fragment added or removed.
fn is_column_patch(operation: &Operation) -> bool {
    matches!(
        operation,
        Operation::Update {
            removed_fragment_ids,
            new_fragments,
            update_mode: Some(UpdateMode::RewriteColumns),
            ..
        } if removed_fragment_ids.is_empty() && new_fragments.is_empty()
    )
}

/// Whether one transaction can be derived from its candidate fragments, which have no
/// delete pass.
///
/// The operation's shape is not enough for an `Update`. An external Lance merge that
/// deletes the target rows its source lacks persists as the same
/// `Update { RewriteRows }`, and earlier releases could adopt one into a table's
/// history. So an `Update` also needs durable proof from its writer that it removed no
/// row: the `omnigraph.no_by_source_delete` marker of the general keyed writes, or the
/// `insert_absence` certificate (RFC-023) of a proven strict insert. The
/// `no_delete_capable_merge_arm_in_engine_source` guard covers only the current
/// engine's code, not a transaction that is already stored.
pub(crate) fn transaction_is_row_set_preserving(transaction: &Transaction) -> bool {
    if !operation_is_row_set_preserving(&transaction.operation) {
        return false;
    }
    match &transaction.operation {
        Operation::Append { .. } => true,
        Operation::Update { .. } => {
            has_no_by_source_delete_marker(transaction)
                || has_insert_absence_certificate(transaction)
        }
        // The shape check rejected every other variant. One it starts to accept must be
        // classified here too.
        _ => false,
    }
}

/// What one interval's emitter scans.
#[derive(Debug, Clone)]
pub(crate) enum CandidatePlan {
    /// Candidate rows from the new child fragments, before-images from the touched
    /// parent fragments.
    Upserts {
        child_fragments: Vec<Fragment>,
        parent_fragments: Vec<Fragment>,
        /// The `_row_last_updated_at_version` window `(from, to]`. `None` on the commit
        /// path.
        stamp_window: Option<(u64, u64)>,
    },
    /// Before-images by recorded id, from the parent fragments the delete touched.
    Deletes {
        parent_fragments: Vec<Fragment>,
        ids: Vec<String>,
    },
    /// Rows paired by `_rowid` across the two versions. Each side scans the fragments
    /// whose files differ, narrowed to the row ids whose stamp differs or that are live
    /// on that side only (`None`: every live row).
    RowIdentity {
        from_fragments: Vec<Fragment>,
        from_row_ids: Option<Vec<u64>>,
        to_fragments: Vec<Fragment>,
        to_row_ids: Option<Vec<u64>>,
    },
}

/// How an interval is proven before its one transaction is read. The module docs
/// describe both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IntervalProof {
    Stamp { from: u64, to: u64 },
    Commit,
}

impl IntervalProof {
    fn stamp_window(self) -> Option<(u64, u64)> {
        match self {
            Self::Stamp { from, to } => Some((from, to)),
            Self::Commit => None,
        }
    }
}

/// The candidate plan of one interval, or `None` for the exact ordered merge.
///
/// An interval with no proof reads no transaction: it pairs rows by identity when
/// `pair_rows_by_identity` allows it. A stateless page can be resumed many times, so
/// walking the history on each page would multiply that work by the number of pages. A
/// proven interval reads one transaction, the child's own.
///
/// Fragment discovery relies on Lance's manifest: fragments are sorted by id, ids are
/// never reused, and one Append or Update gives its new fragments consecutive ids above
/// the parent's highest. So binary searches find them, and the cost follows the touched
/// fragments and not the dataset.
///
/// The transaction file is the one the pinned child manifest names, and the caller
/// stores the whole plan before its final check of the branch head. Emission reads no
/// history.
pub(crate) async fn interval_candidate_plan(
    from_entry: &DatasetEntry,
    to_entry: &DatasetEntry,
    from_dataset: &Dataset,
    to_dataset: &Dataset,
    pair_rows_by_identity: bool,
) -> Result<Option<CandidatePlan>> {
    if from_entry.native_dataset_branch != to_entry.native_dataset_branch
        || from_entry.identity != to_entry.identity
        || !to_dataset.manifest.uses_stable_row_ids()
        || !from_dataset.manifest.uses_stable_row_ids()
    {
        return Ok(None);
    }
    let from_opened = from_dataset.version().version;
    let to_opened = to_dataset.version().version;
    let Some(proof) = interval_proof(from_entry, to_entry, from_opened, to_opened, to_dataset)
    else {
        if !pair_rows_by_identity {
            return Ok(None);
        }
        return row_identity_plan(from_dataset, to_dataset).await;
    };

    crate::instrumentation::record_candidate_transaction_read();
    let Ok(Some(transaction)) = to_dataset.read_transaction().await else {
        return Ok(None);
    };
    if transaction.read_version != from_opened {
        return Ok(None);
    }
    if transaction_is_row_set_preserving(&transaction) {
        return Ok(upsert_plan_from_transaction(
            &transaction.operation,
            from_dataset,
            to_dataset,
            proof.stamp_window(),
        ));
    }
    if is_column_patch(&transaction.operation) {
        // A column patch adds no fragment, so there is no candidate suffix. It
        // re-stamps exactly the rows it updated and names the opened `from` as its
        // parent, which is the lineage that pairing rows by identity needs.
        if !pair_rows_by_identity {
            return Ok(None);
        }
        return row_identity_plan(from_dataset, to_dataset).await;
    }
    if proof != IntervalProof::Commit {
        return Ok(None);
    }
    let Operation::Delete {
        updated_fragments,
        deleted_fragment_ids,
        ..
    } = &transaction.operation
    else {
        return Ok(None);
    };
    let Some(ids) = load_deleted_ids(to_dataset, &transaction).await? else {
        return Ok(None);
    };
    Ok(delete_plan(
        from_dataset,
        updated_fragments,
        deleted_fragment_ids,
        ids,
    ))
}

/// The proof an interval offers from its registrations and opened manifests, before any
/// transaction read.
fn interval_proof(
    from_entry: &DatasetEntry,
    to_entry: &DatasetEntry,
    from_opened: u64,
    to_opened: u64,
    to_dataset: &Dataset,
) -> Option<IntervalProof> {
    if is_detached_version(to_opened) {
        if to_entry.version_metadata.staged_version() != Some(to_opened) {
            return None;
        }
        let recorded = StagedTransactionIdentity::recorded_by(to_dataset)?;
        if Some(recorded.uuid.as_str()) != to_entry.version_metadata.transaction_uuid()
            || recorded.read_version != from_opened
        {
            return None;
        }
        return Some(IntervalProof::Commit);
    }
    if from_entry.published_dataset_version.checked_add(1)
        != Some(to_entry.published_dataset_version)
        || to_opened != to_entry.published_dataset_version
        || from_opened != from_entry.published_dataset_version
    {
        return None;
    }
    Some(IntervalProof::Stamp {
        from: from_entry.published_dataset_version,
        to: to_entry.published_dataset_version,
    })
}

/// `None` when the base manifest lacks a fragment the delete touched.
fn delete_plan(
    from_dataset: &Dataset,
    updated_fragments: &[Fragment],
    deleted_fragment_ids: &[u64],
    ids: Vec<String>,
) -> Option<CandidatePlan> {
    let mut parent_fragment_ids: Vec<u64> = updated_fragments
        .iter()
        .map(|fragment| fragment.id)
        .chain(deleted_fragment_ids.iter().copied())
        .collect();
    parent_fragment_ids.sort_unstable();
    parent_fragment_ids.dedup();
    let mut metadata_steps = 0u64;
    let mut parent_fragments = Vec::with_capacity(parent_fragment_ids.len());
    for fragment_id in parent_fragment_ids {
        let (fragment, steps) = find_fragment(from_dataset.fragments(), fragment_id);
        metadata_steps = metadata_steps.saturating_add(steps);
        let Some(fragment) = fragment else {
            crate::instrumentation::record_candidate_fragment_metadata_steps(metadata_steps);
            return None;
        };
        parent_fragments.push(fragment.clone());
    }
    crate::instrumentation::record_candidate_fragment_metadata_steps(metadata_steps);
    Some(CandidatePlan::Deletes {
        parent_fragments,
        ids,
    })
}

fn upsert_plan_from_transaction(
    operation: &Operation,
    from_dataset: &Dataset,
    to_dataset: &Dataset,
    stamp_window: Option<(u64, u64)>,
) -> Option<CandidatePlan> {
    let (new_fragment_count, mut parent_fragment_ids) = match operation {
        Operation::Append { fragments } => (fragments.len(), Vec::new()),
        Operation::Update {
            removed_fragment_ids,
            updated_fragments,
            new_fragments,
            ..
        } => {
            let mut ids = Vec::with_capacity(
                removed_fragment_ids
                    .len()
                    .saturating_add(updated_fragments.len()),
            );
            ids.extend(removed_fragment_ids.iter().copied());
            ids.extend(updated_fragments.iter().map(|fragment| fragment.id));
            (new_fragments.len(), ids)
        }
        _ => return None,
    };
    parent_fragment_ids.sort_unstable();
    parent_fragment_ids.dedup();

    let parent_high_water = from_dataset.manifest.max_fragment_id();
    let (suffix_start, mut metadata_steps) =
        first_fragment_after(to_dataset.fragments(), parent_high_water);
    let child_fragments = &to_dataset.fragments()[suffix_start..];
    metadata_steps = metadata_steps.saturating_add(child_fragments.len() as u64);
    if child_fragments.len() != new_fragment_count {
        crate::instrumentation::record_candidate_fragment_metadata_steps(metadata_steps);
        return None;
    }

    let expected_first = match parent_high_water {
        Some(id) => id.checked_add(1)?,
        None => 0,
    };
    for (offset, fragment) in child_fragments.iter().enumerate() {
        let expected_id = expected_first.checked_add(u64::try_from(offset).ok()?)?;
        if fragment.id != expected_id {
            crate::instrumentation::record_candidate_fragment_metadata_steps(metadata_steps);
            return None;
        }
    }
    let expected_high_water = if new_fragment_count == 0 {
        parent_high_water
    } else {
        Some(expected_first.checked_add(u64::try_from(new_fragment_count - 1).ok()?)?)
    };
    if to_dataset.manifest.max_fragment_id() != expected_high_water {
        crate::instrumentation::record_candidate_fragment_metadata_steps(metadata_steps);
        return None;
    }

    let mut parent_fragments = Vec::with_capacity(parent_fragment_ids.len());
    for fragment_id in parent_fragment_ids {
        let (fragment, steps) = find_fragment(from_dataset.fragments(), fragment_id);
        metadata_steps = metadata_steps.saturating_add(steps);
        let Some(fragment) = fragment else {
            crate::instrumentation::record_candidate_fragment_metadata_steps(metadata_steps);
            return None;
        };
        parent_fragments.push(fragment.clone());
    }

    // The scan filters on `_row_last_updated_at_version`, and Lance fills that
    // column with 1 when a fragment has no sequence for it. With a window that starts
    // above 1, such rows would fall outside it and real updates would vanish without an
    // error. The exact merge does not read the column.
    if stamp_window.is_some()
        && !child_fragments
            .iter()
            .all(fragment_version_metadata_is_loadable)
    {
        crate::instrumentation::record_candidate_fragment_metadata_steps(metadata_steps);
        return None;
    }
    crate::instrumentation::record_candidate_fragment_metadata_steps(metadata_steps);
    Some(CandidatePlan::Upserts {
        child_fragments: child_fragments.to_vec(),
        parent_fragments,
        stamp_window,
    })
}

/// Binary search, counting its comparisons for the fragment-scaling cost test.
fn first_fragment_after(fragments: &[Fragment], high_water: Option<u64>) -> (usize, u64) {
    let Some(high_water) = high_water else {
        return (0, 0);
    };
    let mut left = 0usize;
    let mut right = fragments.len();
    let mut steps = 0u64;
    while left < right {
        steps = steps.saturating_add(1);
        let middle = left + (right - left) / 2;
        if fragments[middle].id <= high_water {
            left = middle + 1;
        } else {
            right = middle;
        }
    }
    (left, steps)
}

fn find_fragment(fragments: &[Fragment], id: u64) -> (Option<&Fragment>, u64) {
    let mut left = 0usize;
    let mut right = fragments.len();
    let mut steps = 0u64;
    while left < right {
        steps = steps.saturating_add(1);
        let middle = left + (right - left) / 2;
        match fragments[middle].id.cmp(&id) {
            std::cmp::Ordering::Less => left = middle + 1,
            std::cmp::Ordering::Greater => right = middle,
            std::cmp::Ordering::Equal => return (Some(&fragments[middle]), steps),
        }
    }
    (None, steps)
}

/// Whether the fragment's `_row_last_updated_at_version` sequence is present, decodable
/// and as long as `physical_rows`. `uses_stable_row_ids()` is a flag of the dataset and
/// proves nothing about one fragment. A spilled sequence would need dataset IO, so it
/// counts as not loadable.
fn fragment_version_metadata_is_loadable(fragment: &Fragment) -> bool {
    let Some(lance_table::rowids::version::RowDatasetVersionMeta::Inline(data)) =
        fragment.last_updated_at_version_meta.as_ref()
    else {
        return false;
    };
    let Ok(sequence) = lance_table::rowids::version::read_dataset_versions(data) else {
        return false;
    };
    fragment
        .physical_rows
        .is_some_and(|rows| sequence.len() == rows as u64)
}

/// Emits the inserts and updates of one interval by merging two scans in id order.
/// Parent payloads are read only for the ids that also appear in the current chunk of
/// candidates. No BTREE is used, so a missing or partial index cannot turn the parent
/// lookup into a hidden scan of the whole dataset. At most one prepared row of each
/// side is held.
pub(crate) struct CandidateUpserts {
    parent_dataset: Dataset,
    parents: Option<OrderedRows>,
    candidates: OrderedRows,
    scope: ChangeFeedScope,
    from_columns: SystemColumns,
    to_columns: SystemColumns,
    is_edge: bool,
}

impl CandidateUpserts {
    #[allow(clippy::too_many_arguments)]
    async fn open(
        from_entry: &DatasetEntry,
        from_dataset: Dataset,
        to_dataset: Dataset,
        child_fragments: Vec<Fragment>,
        parent_fragments: Vec<Fragment>,
        stamp_window: Option<(u64, u64)>,
        after_id: Option<&str>,
        scope: ChangeFeedScope,
        scan_targets: ScanTargets,
        from_columns: SystemColumns,
        to_columns: SystemColumns,
    ) -> Result<Self> {
        crate::instrumentation::record_candidate_scan_targets(
            scan_targets.rows(),
            scan_targets.bytes(),
        );
        // The window drops the rows a fragment rewrite carried over, which leaves the
        // inserted and updated ones.
        let window = stamp_window.map(|(from, to)| {
            col("_row_last_updated_at_version")
                .gt(lit(from))
                .and(col("_row_last_updated_at_version").lt_eq(lit(to)))
        });
        let candidates = OrderedRows::open_scan(
            to_dataset,
            after_id,
            window,
            Some(child_fragments),
            scan_targets,
            to_columns.id,
        )
        .await?;
        let parents = if parent_fragments.is_empty() {
            None
        } else {
            Some(
                OrderedRows::open_scan(
                    from_dataset.clone(),
                    after_id,
                    None,
                    Some(parent_fragments),
                    scan_targets,
                    from_columns.id,
                )
                .await?,
            )
        };
        Ok(Self {
            parent_dataset: from_dataset,
            parents,
            candidates,
            scope,
            from_columns,
            to_columns,
            is_edge: from_entry.type_key.starts_with("edge:"),
        })
    }

    fn parent_dataset(&self) -> &Dataset {
        &self.parent_dataset
    }

    fn child_dataset(&self) -> &Dataset {
        self.candidates.dataset()
    }

    async fn next(&mut self) -> Result<Option<Emit>> {
        loop {
            let Some(candidate) = self.candidates.pop().await? else {
                return Ok(None);
            };
            crate::instrumentation::record_candidate_row_examined();

            let before = match &mut self.parents {
                Some(parents) => {
                    parents
                        .pop_matching(&candidate.id, &mut self.candidates)
                        .await?
                }
                None => None,
            };

            let emit = match before {
                None => Emit::Insert(candidate),
                Some(before) => {
                    if rows_equal_across_vintages(
                        &self.parent_dataset,
                        &before,
                        self.candidates.dataset(),
                        &candidate,
                        self.from_columns,
                        self.to_columns,
                        self.is_edge,
                    )
                    .await?
                    {
                        continue;
                    }
                    Emit::Update {
                        before,
                        after: candidate,
                    }
                }
            };
            if self.scope.wants_op(emit.op()) {
                return Ok(Some(emit));
            }
        }
    }
}

/// Emits the deletes of one interval: the touched parent fragments in id order, kept to
/// the recorded ids.
pub(crate) struct CandidateDeletes {
    child_dataset: Dataset,
    parents: OrderedRows,
    ids: HashSet<String>,
    scope: ChangeFeedScope,
}

impl CandidateDeletes {
    async fn open(
        from_dataset: Dataset,
        to_dataset: Dataset,
        parent_fragments: Vec<Fragment>,
        ids: Vec<String>,
        after_id: Option<&str>,
        scope: ChangeFeedScope,
        scan_targets: ScanTargets,
        from_columns: SystemColumns,
    ) -> Result<Self> {
        crate::instrumentation::record_candidate_scan_targets(
            scan_targets.rows(),
            scan_targets.bytes(),
        );
        let membership: Option<Expr> = (ids.len() <= DELETE_ID_FILTER_MAX).then(|| {
            col(from_columns.id).in_list(ids.iter().map(|id| lit(id.as_str())).collect(), false)
        });
        let parents = OrderedRows::open_scan(
            from_dataset,
            after_id,
            membership,
            Some(parent_fragments),
            scan_targets,
            from_columns.id,
        )
        .await?;
        Ok(Self {
            child_dataset: to_dataset,
            parents,
            ids: ids.into_iter().collect(),
            scope,
        })
    }

    async fn next(&mut self) -> Result<Option<Emit>> {
        if !self.scope.wants_op(ChangeOpKind::Delete) {
            return Ok(None);
        }
        loop {
            let Some(row) = self.parents.pop().await? else {
                return Ok(None);
            };
            crate::instrumentation::record_candidate_row_examined();
            if self.ids.contains(&row.id) {
                return Ok(Some(Emit::Delete(row)));
            }
        }
    }
}

pub(crate) struct FullMergeRows {
    from: OrderedRows,
    to: OrderedRows,
    scope: ChangeFeedScope,
    from_columns: SystemColumns,
    to_columns: SystemColumns,
    is_edge: bool,
}

/// The change emitter of one interval. Every variant yields the same `Emit` stream in
/// id order, with before-images from the parent handle and after-images from the child
/// handle.
pub(crate) enum EmitSource {
    FullMerge(Box<FullMergeRows>),
    Pruned(Box<CandidateUpserts>),
    Deleted(Box<CandidateDeletes>),
    /// `change_lineage = verify`: the row-identity emitter answers, and the exact merge
    /// of the same interval runs beside it. The page is refused at the first change on
    /// which they disagree.
    Verified {
        primary: Box<EmitSource>,
        oracle: Box<EmitSource>,
        type_key: String,
    },
}

impl EmitSource {
    pub(crate) fn verified(primary: EmitSource, oracle: EmitSource, type_key: &str) -> Self {
        Self::Verified {
            primary: Box::new(primary),
            oracle: Box::new(oracle),
            type_key: type_key.to_string(),
        }
    }

    /// Open the emitter for the plan that [`interval_candidate_plan`] made. It reads no
    /// live history, so a branch deleted and created again after the caller's final
    /// head check cannot change the route.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn plan(
        from_entry: &DatasetEntry,
        from_dataset: Dataset,
        to_dataset: Dataset,
        candidate_plan: Option<CandidatePlan>,
        after_id: Option<&str>,
        scope: &ChangeFeedScope,
        scan_targets: ScanTargets,
        from_columns: SystemColumns,
        to_columns: SystemColumns,
    ) -> Result<Self> {
        match candidate_plan {
            Some(CandidatePlan::Upserts {
                child_fragments,
                parent_fragments,
                stamp_window,
            }) => Ok(Self::Pruned(Box::new(
                CandidateUpserts::open(
                    from_entry,
                    from_dataset,
                    to_dataset,
                    child_fragments,
                    parent_fragments,
                    stamp_window,
                    after_id,
                    scope.clone(),
                    scan_targets,
                    from_columns,
                    to_columns,
                )
                .await?,
            ))),
            Some(CandidatePlan::Deletes {
                parent_fragments,
                ids,
            }) => Ok(Self::Deleted(Box::new(
                CandidateDeletes::open(
                    from_dataset,
                    to_dataset,
                    parent_fragments,
                    ids,
                    after_id,
                    scope.clone(),
                    scan_targets,
                    from_columns,
                )
                .await?,
            ))),
            Some(CandidatePlan::RowIdentity {
                from_fragments,
                from_row_ids,
                to_fragments,
                to_row_ids,
            }) => {
                crate::instrumentation::record_candidate_scan_targets(
                    scan_targets.rows(),
                    scan_targets.bytes(),
                );
                let from = OrderedRows::open_scan(
                    from_dataset,
                    after_id,
                    row_id_filter(from_row_ids),
                    Some(from_fragments),
                    scan_targets,
                    from_columns.id,
                )
                .await?;
                let to = OrderedRows::open_scan(
                    to_dataset,
                    after_id,
                    row_id_filter(to_row_ids),
                    Some(to_fragments),
                    scan_targets,
                    to_columns.id,
                )
                .await?;
                Ok(Self::FullMerge(Box::new(FullMergeRows {
                    from,
                    to,
                    scope: scope.clone(),
                    from_columns,
                    to_columns,
                    is_edge: from_entry.type_key.starts_with("edge:"),
                })))
            }
            None => {
                let from = OrderedRows::open(from_dataset, after_id, from_columns.id).await?;
                let to = OrderedRows::open(to_dataset, after_id, to_columns.id).await?;
                Ok(Self::FullMerge(Box::new(FullMergeRows {
                    from,
                    to,
                    scope: scope.clone(),
                    from_columns,
                    to_columns,
                    is_edge: from_entry.type_key.starts_with("edge:"),
                })))
            }
        }
    }

    pub(crate) async fn next(&mut self) -> Result<Option<Emit>> {
        match self {
            Self::FullMerge(full) => {
                next_emit(
                    &mut full.from,
                    &mut full.to,
                    &full.scope,
                    full.from_columns,
                    full.to_columns,
                    full.is_edge,
                )
                .await
            }
            Self::Pruned(candidates) => candidates.next().await,
            Self::Deleted(deletes) => deletes.next().await,
            Self::Verified {
                primary,
                oracle,
                type_key,
            } => {
                let expected = Box::pin(oracle.next()).await?;
                let actual = Box::pin(primary.next()).await?;
                verify_emit_agreement(
                    type_key,
                    primary.parent_dataset(),
                    primary.child_dataset(),
                    expected.as_ref(),
                    actual.as_ref(),
                )
                .await?;
                Ok(actual)
            }
        }
    }

    pub(crate) fn parent_dataset(&self) -> &Dataset {
        match self {
            Self::FullMerge(full) => full.from.dataset(),
            Self::Pruned(candidates) => candidates.parent_dataset(),
            Self::Deleted(deletes) => deletes.parents.dataset(),
            Self::Verified { primary, .. } => primary.parent_dataset(),
        }
    }

    pub(crate) fn child_dataset(&self) -> &Dataset {
        match self {
            Self::FullMerge(full) => full.to.dataset(),
            Self::Pruned(candidates) => candidates.child_dataset(),
            Self::Deleted(deletes) => &deletes.child_dataset,
            Self::Verified { primary, .. } => primary.child_dataset(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use lance::dataset::transaction::Operation;
    use lance_table::format::Fragment;

    fn update(mode: Option<UpdateMode>) -> Operation {
        Operation::Update {
            removed_fragment_ids: Vec::new(),
            updated_fragments: Vec::new(),
            new_fragments: vec![Fragment::new(0)],
            fields_modified: Vec::new(),
            compacted_sstables: Vec::new(),
            mem_wal_dir_id: None,
            fields_for_preserving_frag_bitmap: Vec::new(),
            update_mode: mode,
            inserted_rows_filter: None,
            updated_fragment_offsets: None,
        }
    }

    #[test]
    fn append_and_rewrite_rows_update_are_row_set_preserving() {
        assert!(operation_is_row_set_preserving(&Operation::Append {
            fragments: vec![Fragment::new(7)],
        }));
        // An Update that also touches existing fragments still deletes no row.
        let mut upsert = update(Some(UpdateMode::RewriteRows));
        if let Operation::Update {
            updated_fragments,
            removed_fragment_ids,
            ..
        } = &mut upsert
        {
            updated_fragments.push(Fragment::new(1));
            removed_fragment_ids.push(1);
        }
        assert!(operation_is_row_set_preserving(&upsert));
    }

    #[test]
    fn foreign_update_mode_and_removing_ops_fall_back() {
        assert!(!operation_is_row_set_preserving(&update(Some(
            UpdateMode::RewriteColumns
        ))));
        assert!(!operation_is_row_set_preserving(&update(None)));
        assert!(!operation_is_row_set_preserving(&Operation::Delete {
            updated_fragments: Vec::new(),
            deleted_fragment_ids: Vec::new(),
            predicate: String::new(),
        }));
        assert!(!operation_is_row_set_preserving(&Operation::Restore {
            version: 0
        }));
        assert!(!operation_is_row_set_preserving(
            &Operation::ReserveFragments { num_fragments: 1 }
        ));
    }

    fn txn(operation: Operation, properties: &[(&str, &str)]) -> Transaction {
        let transaction_properties = (!properties.is_empty()).then(|| {
            std::sync::Arc::new(
                properties
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect::<HashMap<_, _>>(),
            )
        });
        Transaction {
            read_version: 0,
            uuid: "test".to_string(),
            operation,
            tag: None,
            transaction_properties,
        }
    }

    #[test]
    fn transaction_update_prunes_only_with_a_durable_no_delete_proof() {
        use crate::table_store::{
            INSERT_ABSENCE_PROPERTY, INSERT_ABSENCE_V1, NO_BY_SOURCE_DELETE_PROPERTY,
            NO_BY_SOURCE_DELETE_V1,
        };
        assert!(transaction_is_row_set_preserving(&txn(
            Operation::Append {
                fragments: vec![Fragment::new(1)],
            },
            &[],
        )));
        assert!(transaction_is_row_set_preserving(&txn(
            update(Some(UpdateMode::RewriteRows)),
            &[(NO_BY_SOURCE_DELETE_PROPERTY, NO_BY_SOURCE_DELETE_V1)],
        )));
        assert!(transaction_is_row_set_preserving(&txn(
            update(Some(UpdateMode::RewriteRows)),
            &[(INSERT_ABSENCE_PROPERTY, INSERT_ABSENCE_V1)],
        )));
        // An external Lance merge that deletes rows has this shape and no marker.
        // Pruning it would lose its deletes.
        assert!(operation_is_row_set_preserving(&update(Some(
            UpdateMode::RewriteRows
        ))));
        assert!(!transaction_is_row_set_preserving(&txn(
            update(Some(UpdateMode::RewriteRows)),
            &[],
        )));
        assert!(!transaction_is_row_set_preserving(&txn(
            update(Some(UpdateMode::RewriteRows)),
            &[("lance.something", "x")],
        )));
        // A marker on a removing operation must not make it prune.
        assert!(!transaction_is_row_set_preserving(&txn(
            Operation::Delete {
                updated_fragments: Vec::new(),
                deleted_fragment_ids: Vec::new(),
                predicate: String::new(),
            },
            &[(NO_BY_SOURCE_DELETE_PROPERTY, NO_BY_SOURCE_DELETE_V1)],
        )));
    }

    #[test]
    fn fragment_discovery_is_binary_search_plus_delta() {
        let fragments = (0..65_536).map(Fragment::new).collect::<Vec<_>>();

        let (suffix, suffix_steps) = first_fragment_after(&fragments, Some(65_530));
        assert_eq!(suffix, 65_531);
        assert!(
            suffix_steps <= 17,
            "65k-fragment suffix lookup must stay logarithmic, got {suffix_steps} steps"
        );

        let (fragment, lookup_steps) = find_fragment(&fragments, 42_424);
        assert_eq!(fragment.map(|fragment| fragment.id), Some(42_424));
        assert!(
            lookup_steps <= 17,
            "65k-fragment parent lookup must stay logarithmic, got {lookup_steps} steps"
        );
    }

    #[test]
    fn missing_row_version_metadata_is_not_loadable() {
        // The default of `Fragment::new` has no sequence. Real fragments with one are
        // covered by the pruned cost tests, which would fail if the interval fell back.
        assert!(!fragment_version_metadata_is_loadable(&Fragment::new(7)));
    }

    #[test]
    fn spilled_row_version_metadata_is_not_loadable() {
        let mut fragment = Fragment::new(7);
        fragment.last_updated_at_version_meta =
            Some(lance_table::rowids::version::RowDatasetVersionMeta::Column);
        assert!(!fragment_version_metadata_is_loadable(&fragment));
    }

    #[test]
    fn short_row_version_sequence_is_not_loadable() {
        // Lance takes a sequence with a single run as covering every row it is asked
        // for, without checking its length.
        use lance_table::rowids::version::{
            RowDatasetVersionMeta, RowDatasetVersionSequence, write_dataset_versions,
        };

        let mut fragment = Fragment::new(7);
        fragment.physical_rows = Some(5);
        let short = RowDatasetVersionSequence::from_uniform_row_count(3, 42);
        fragment.last_updated_at_version_meta = Some(RowDatasetVersionMeta::Inline(
            write_dataset_versions(&short).into(),
        ));
        assert!(!fragment_version_metadata_is_loadable(&fragment));

        let exact = RowDatasetVersionSequence::from_uniform_row_count(5, 42);
        fragment.last_updated_at_version_meta = Some(RowDatasetVersionMeta::Inline(
            write_dataset_versions(&exact).into(),
        ));
        assert!(fragment_version_metadata_is_loadable(&fragment));

        fragment.physical_rows = None;
        assert!(!fragment_version_metadata_is_loadable(&fragment));
    }
}

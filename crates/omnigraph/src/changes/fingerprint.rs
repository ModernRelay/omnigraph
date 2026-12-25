//! Fingerprint scans read complete rows in physical order. The tree orders
//! logical IDs, so neither path needs a sort or a change-feed image.

use arrow_array::RecordBatch;
use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use lance::Dataset;
use lance_table::format::Fragment;

use super::candidate_scan::CandidatePlan;
use super::row_compare::ScanTargets;
use super::row_identity::{row_id_filter, row_identity_plan};
use crate::db::DatasetEntry;
use crate::error::{OmniError, Result};
use crate::table_store::TableStore;

pub(crate) type BatchStream = BoxStream<'static, Result<RecordBatch>>;

pub(crate) async fn full_batches(dataset: &Dataset) -> Result<BatchStream> {
    scan(dataset.clone(), None, None).await
}

/// The caller must prove a first-parent interval containing no merge, and
/// identical row encoding and schema identities. Sibling commits can stamp
/// distinct updates to the same row with the same version.
///
/// Unlike paginated diff, the tree can remove all before-images before
/// adding any after-images. Row identity gives both exact sets (including
/// deletes) even for adjacent commits, with one candidate bound for all
/// intervals. An unavailable proof means scan the target once.
pub(crate) async fn candidate_batches(
    from_entry: &DatasetEntry,
    to_entry: &DatasetEntry,
    from_dataset: &Dataset,
    to_dataset: &Dataset,
) -> Result<Option<(BatchStream, BatchStream)>> {
    if from_entry.identity != to_entry.identity
        || from_entry.native_dataset_branch != to_entry.native_dataset_branch
        || from_entry.dataset_path != to_entry.dataset_path
        || !from_dataset.manifest.uses_stable_row_ids()
        || !to_dataset.manifest.uses_stable_row_ids()
    {
        return Ok(None);
    }
    let Some(CandidatePlan::RowIdentity {
        from_fragments,
        from_row_ids,
        to_fragments,
        to_row_ids,
    }) = row_identity_plan(from_dataset, to_dataset).await?
    else {
        return Ok(None);
    };
    Ok(
        selected(from_dataset, from_fragments, from_row_ids).zip(selected(
            to_dataset,
            to_fragments,
            to_row_ids,
        )),
    )
}

/// Check each side independently. Missing the same update on both sides
/// would escape a check of the final tree's row count.
fn selected(
    dataset: &Dataset,
    fragments: Vec<Fragment>,
    ids: Option<Vec<u64>>,
) -> Option<BatchStream> {
    let count = match &ids {
        Some(ids) => ids.len(),
        None => fragments.iter().try_fold(0usize, |count, fragment| {
            let deleted = match &fragment.deletion_file {
                None => 0,
                Some(file) => file.num_deleted_rows?,
            };
            count.checked_add(fragment.physical_rows?.checked_sub(deleted)?)
        })?,
    };
    if count == 0 {
        return Some(stream::empty().boxed());
    }
    // Start each read on its first poll, so only one side decodes ahead.
    let batches = stream::once(scan(dataset.clone(), Some(fragments), ids))
        .try_flatten()
        .boxed();
    Some(checked_batches(batches, count))
}

fn checked_batches(batches: BatchStream, count: usize) -> BatchStream {
    stream::try_unfold((batches, count), |(mut batches, remaining)| async move {
        let mismatch = || {
            OmniError::manifest_internal("fingerprint candidate count disagrees with row lineage")
        };
        let Some(batch) = batches.try_next().await? else {
            return if remaining == 0 {
                Ok(None)
            } else {
                Err(mismatch())
            };
        };
        let remaining = remaining
            .checked_sub(batch.num_rows())
            .ok_or_else(mismatch)?;
        Ok(Some((batch, (batches, remaining))))
    })
    .boxed()
}

/// Both scans project all stored columns (including Blob descriptors) and
/// the stable row ID needed to fetch managed payloads. The targets control
/// read-ahead, the fingerprint reader charges actual batch and Blob sizes.
async fn scan(
    dataset: Dataset,
    fragments: Option<Vec<Fragment>>,
    ids: Option<Vec<u64>>,
) -> Result<BatchStream> {
    let targets = ScanTargets::default();
    Ok(
        TableStore::scan_stream_with(&dataset, None, None, None, true, |scan| {
            scan.pipelined()
                .batch_size(targets.rows())
                .batch_size_bytes(targets.bytes());
            if let Some(fragments) = fragments {
                scan.with_fragments(fragments);
            }
            if let Some(filter) = row_id_filter(ids) {
                scan.filter_expr(filter);
            }
            Ok(())
        })
        .await?
        .map_err(TableStore::ordered_scan_error)
        .boxed(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn incomplete_or_excess_candidates_are_not_a_difference() {
        for count in [0, 1, 2] {
            let batch = RecordBatch::try_new_with_options(
                std::sync::Arc::new(arrow_schema::Schema::empty()),
                vec![],
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
            )
            .unwrap();
            let batches = stream::iter([Ok(batch)]).boxed();
            let result = checked_batches(batches, count)
                .try_collect::<Vec<_>>()
                .await;
            assert_eq!(result.is_ok(), count == 1);
        }
    }
}

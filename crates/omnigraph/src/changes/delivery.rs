//! Keep the snapshots needed by a selected change page until its last
//! consumer stops reading. The continuation belongs to the completed page.
//! A cached cut or a continuation alone never retains a read pin.
use super::enumerate::PendingChange;
use super::model::{
    ChangeCause, ChangeFeedContinuation, ChangeFeedPage, CommitChangesPage, GraphChangeBlock,
    GraphDiffPage, GraphEntityChange,
};
use crate::db::{Snapshot, write_queue::ReadPin};
use crate::error::{OmniError, Result};
use std::sync::Arc;

/// Endpoints resolved at the first page of a two-point or branch diff.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiffRange {
    pub from_commit_id: String,
    pub to_commit_id: String,
    pub base_commit_id: Option<String>,
}

/// A bounded selection for one range. Selection may compare equal-length
/// payloads to identify changes. It does not collect the output images.
#[must_use]
pub struct PreparedChanges<H> {
    block: PreparedBlock<H>,
    continuation: Option<String>,
}

pub type PreparedCommitChanges = PreparedChanges<ChangeCause>;
pub type PreparedDiff = PreparedChanges<DiffRange>;

/// One feed poll. Empty blocks have a cause and advance the poll too.
#[must_use]
pub struct PreparedChangeFeed {
    pub(super) blocks: Vec<PreparedBlock<ChangeCause>>,
    pub(super) continuation: ChangeFeedContinuation,
}

/// One range of changes with the cause or endpoints that identify it.
pub struct PreparedBlock<H> {
    header: H,
    changes: Vec<PendingChange>,
    pins: Vec<Arc<ReadPin>>,
}

/// A consumer borrows a block until it has finished reading its images.
/// On failure discard the partial page and retry from the previous position.
pub trait ChangeBlockSink<H> {
    fn write_block(&mut self, block: &PreparedBlock<H>) -> impl Future<Output = Result<()>> + Send;
}

// Check all admitted changes together, including every block of a feed.
// Later blocks must be able to refuse before the first deferred read.
fn check_collection<'a>(
    mut changes: impl Iterator<Item = &'a PendingChange>,
    limit: u64,
) -> Result<()> {
    let actual = changes.try_fold(0_u64, |total, change| {
        total
            .checked_add(change.encoded_bytes)
            .ok_or_else(|| OmniError::manifest_internal("change page size exceeds u64"))
    })?;
    if actual > limit {
        return Err(OmniError::resource_limit(
            "collected_change_bytes",
            limit,
            actual,
        ));
    }
    Ok(())
}

impl<H> PreparedBlock<H> {
    pub fn header(&self) -> &H {
        &self.header
    }

    pub fn changes(&self) -> impl ExactSizeIterator<Item = super::ChangeView<'_>> {
        self.changes.iter().map(PendingChange::view)
    }

    pub(super) fn selected(
        header: H,
        changes: Vec<PendingChange>,
        before: &Snapshot,
        after: &Snapshot,
    ) -> Result<Self> {
        let (old, new) = changes.iter().fold((false, false), |(a, b), change| {
            let (before, after) = change.deferred_sides();
            (a || before, b || after)
        });
        let pins = [(old, before), (new, after)]
            .into_iter()
            .filter(|(needed, _)| *needed)
            .map(|(_, snap)| {
                snap.read_pin()
                    .ok_or_else(|| OmniError::manifest_internal("unprotected change image"))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            header,
            changes,
            pins,
        })
    }

    async fn materialize(self) -> Result<(H, Vec<GraphEntityChange>)> {
        let mut changes = Vec::with_capacity(self.changes.len());
        for pending in self.changes {
            changes.push(pending.materialize().await?);
        }
        drop(self.pins);
        Ok((self.header, changes))
    }
}

impl PreparedBlock<ChangeCause> {
    async fn into_block(self) -> Result<GraphChangeBlock> {
        let (cause, changes) = self.materialize().await?;
        Ok(GraphChangeBlock { cause, changes })
    }
}

impl<H> PreparedChanges<H> {
    pub(crate) fn selected(
        header: H,
        changes: Vec<PendingChange>,
        continuation: Option<String>,
        before: &Snapshot,
        after: &Snapshot,
    ) -> Result<Self> {
        // Both endpoints were protected before releasing the capture.
        // Keep only the sides that still need payload I/O.
        let block = PreparedBlock::selected(header, changes, before, after)?;
        Ok(Self {
            block,
            continuation,
        })
    }

    pub fn header(&self) -> &H {
        self.block.header()
    }

    /// The row count is fixed at selection time, even with deferred images.
    pub fn change_count(&self) -> usize {
        self.block.changes.len()
    }

    /// Whether any selected image needs further storage reads.
    pub fn has_deferred_images(&self) -> bool {
        !self.block.pins.is_empty()
    }

    /// Deliver the block, then return the next page token.
    pub async fn write_to(self, sink: &mut impl ChangeBlockSink<H>) -> Result<Option<String>> {
        sink.write_block(&self.block).await?;
        Ok(self.continuation)
    }
}

impl PreparedCommitChanges {
    /// Collect this commit page only if the sum of
    /// serialized [GraphEntityChange] sizes fits `max_change_bytes`, inclusive.
    /// This counts both images, excluding envelopes and continuations.
    /// Unlike page packing, a single oversized change is refused before
    /// reading deferred images. Retry with [Self::write_to] from the prior position.
    pub async fn collect_with_limit(self, max_change_bytes: u64) -> Result<CommitChangesPage> {
        check_collection(self.block.changes.iter(), max_change_bytes)?;
        self.collect().await
    }

    /// Collect complete images in memory without a byte ceiling. See
    /// [Self::collect_with_limit] for a limit or [Self::write_to] to stream.
    pub async fn collect(self) -> Result<CommitChangesPage> {
        Ok(CommitChangesPage {
            block: self.block.into_block().await?,
            next_page_token: self.continuation,
        })
    }
}

impl PreparedDiff {
    /// Collect this diff page only if the sum of
    /// serialized [GraphEntityChange] sizes fits `max_change_bytes`, inclusive.
    /// This counts both images, excluding envelopes and continuations.
    /// Unlike page packing, a single oversized change is refused before
    /// reading deferred images. Retry with [Self::write_to] from the prior position.
    pub async fn collect_with_limit(self, max_change_bytes: u64) -> Result<GraphDiffPage> {
        check_collection(self.block.changes.iter(), max_change_bytes)?;
        self.collect().await
    }

    /// Collect complete images in memory without a byte ceiling. See
    /// [Self::collect_with_limit] for a limit or [Self::write_to] to stream.
    pub async fn collect(self) -> Result<GraphDiffPage> {
        let (range, changes) = self.block.materialize().await?;
        Ok(GraphDiffPage {
            from_commit_id: range.from_commit_id,
            to_commit_id: range.to_commit_id,
            base_commit_id: range.base_commit_id,
            changes,
            next_page_token: self.continuation,
        })
    }
}

impl PreparedChangeFeed {
    /// Whether any selected image needs further storage reads.
    pub fn has_deferred_images(&self) -> bool {
        self.blocks.iter().any(|b| !b.pins.is_empty())
    }

    /// Deliver blocks in order. The continuation follows the last success.
    pub async fn write_to(
        self,
        sink: &mut impl ChangeBlockSink<ChangeCause>,
    ) -> Result<ChangeFeedContinuation> {
        for block in self.blocks {
            sink.write_block(&block).await?;
        }
        Ok(self.continuation)
    }
    /// Collect all blocks of this poll together only if the sum of
    /// serialized [GraphEntityChange] sizes fits `max_change_bytes`, inclusive.
    /// This counts both images, excluding envelopes and continuations.
    /// Unlike page packing, a single oversized change is refused before
    /// reading deferred images. Retry with [Self::write_to] from the prior position.
    pub async fn collect_with_limit(self, max_change_bytes: u64) -> Result<ChangeFeedPage> {
        check_collection(
            self.blocks.iter().flat_map(|block| &block.changes),
            max_change_bytes,
        )?;
        self.collect().await
    }

    /// Collect complete images in memory without a byte ceiling. See
    /// [Self::collect_with_limit] for a limit or [Self::write_to] to stream.
    pub async fn collect(self) -> Result<ChangeFeedPage> {
        let mut blocks = Vec::with_capacity(self.blocks.len());
        for block in self.blocks {
            blocks.push(block.into_block().await?);
        }
        Ok(ChangeFeedPage {
            blocks,
            continuation: self.continuation,
        })
    }
}

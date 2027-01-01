//! The writer epoch a process holds per branch, and the check every
//! publication makes against the epoch its load read.
//!
//! A branch's epoch is the `writer_epoch` row of its own `__manifest`
//! ([`crate::state::WriterEpochRow`]). A process holds an epoch for a branch
//! only after a claim it published landed there: no reload raises what it
//! holds, a refusal clears it, its own delete of the branch drops it, and
//! otherwise it ends with the process. The registry lives here and not beside
//! the engine's write queues because the check runs in the publisher, a crate
//! below the engine.
//!
//! A held version can replace a freshness probe only when every local put
//! has answered and the head is known. A put may be visible to a reader
//! before the store answers it. See `docs/dev/writes.md` for the fence's scope.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use crate::error::Result;
use crate::state::WriterEpochRow;

/// One branch of one root in the registry: the root identity the engine's
/// write queues are shared by, and the branch's logical name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct HolderKey {
    root: String,
    branch: String,
}

impl HolderKey {
    pub(crate) fn resolve(root_uri: &str, branch: Option<&str>) -> Result<Self> {
        Ok(Self {
            root: crate::storage::write_queue_root_identity(root_uri)?,
            branch: branch.unwrap_or("main").to_string(),
        })
    }
}

/// The highest confirmed version only advances within a claim. A withdrawal
/// removes permission to use it without erasing that high-water mark.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HeldEpoch {
    epoch: u64,
    admission: Option<u64>,
    native: Option<String>,
    claim_order: u64,
    landed: u64,
    pending: usize,
    withdrawn: bool,
}

impl HeldEpoch {
    fn matches(&self, native: Option<&str>, admission: Option<u64>) -> bool {
        self.admission == admission && self.native.as_deref() == native
    }
}

/// One put on a captured claim. Dropping the future before a definite
/// answer leaves the head unknown, even when another put answers later.
#[must_use]
pub(crate) struct PendingPublication<'a> {
    holders: &'a WriterEpochHolders,
    key: &'a HolderKey,
    order: u64,
    landed: Option<u64>,
}

impl PendingPublication<'_> {
    pub(crate) fn confirm(mut self, version: u64) {
        self.landed = Some(version);
    }
}

impl Drop for PendingPublication<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self.holders.lock().get_mut(self.key)
            && entry.claim_order == self.order
        {
            entry.pending -= 1;
            match self.landed {
                Some(version) => entry.landed = entry.landed.max(version),
                None => entry.withdrawn = true,
            }
        }
    }
}

/// The writer epochs one process holds. Every publisher of the process shares
/// [`Self::of_process`]; a test builds its own to stand for a second process.
#[derive(Debug, Default)]
pub(crate) struct WriterEpochHolders {
    held: Mutex<HashMap<HolderKey, HeldEpoch>>,
    claim_order: AtomicU64,
}

impl WriterEpochHolders {
    pub(crate) fn of_process() -> Arc<Self> {
        static PROCESS: OnceLock<Arc<WriterEpochHolders>> = OnceLock::new();
        Arc::clone(PROCESS.get_or_init(Arc::default))
    }

    /// Whether this process holds no branch at all, so a publish skips the
    /// lookup and its key.
    pub(crate) fn holds_nothing(&self) -> bool {
        self.lock().is_empty()
    }

    /// Order outstanding local claims across a branch name's distinct native
    /// incarnations, whose durable epochs cannot be compared. This number
    /// only protects the in-memory holder from a late acknowledgement.
    pub(crate) fn next_claim_order(&self) -> u64 {
        self.claim_order.fetch_add(1, Ordering::Relaxed)
    }

    /// A claim belongs to one captured admission and native branch incarnation.
    pub(crate) fn held(
        &self,
        key: &HolderKey,
        native: Option<&str>,
        admission: Option<u64>,
    ) -> Option<u64> {
        self.lock()
            .get(key)
            .filter(|entry| entry.matches(native, admission))
            .map(|entry| entry.epoch)
    }

    /// Capture the exact local claim before a publish awaits storage. An
    /// attempt that loaded an epoch may only settle its matching claim.
    pub(crate) fn claim_order_for(
        &self,
        key: &HolderKey,
        native: Option<&str>,
        admission: Option<u64>,
        epoch: Option<u64>,
    ) -> Option<u64> {
        self.lock()
            .get(key)
            .filter(|entry| {
                entry.matches(native, admission) && epoch.is_none_or(|epoch| entry.epoch == epoch)
            })
            .map(|entry| entry.claim_order)
    }

    /// Only a put started after all earlier puts answered can restore
    /// confidence after a withdrawal. Overlapping answers can arrive in
    /// either order, and one failure invalidates the entire group.
    pub(crate) fn begin_publication<'a>(
        &'a self,
        key: &'a HolderKey,
        order: u64,
    ) -> Option<PendingPublication<'a>> {
        let mut held = self.lock();
        let entry = held
            .get_mut(key)
            .filter(|entry| entry.claim_order == order)?;
        if entry.pending == 0 {
            entry.withdrawn = false;
        }
        entry.pending += 1;
        Some(PendingPublication {
            holders: self,
            key,
            order,
            landed: None,
        })
    }

    /// Reclaiming the same native branch in the same admission also issues
    /// a new claim order. A dropped publish may withdraw only its own.
    pub(crate) fn withdraw_claim_version(&self, key: &HolderKey, order: u64) {
        if let Some(entry) = self
            .lock()
            .get_mut(key)
            .filter(|entry| entry.claim_order == order)
        {
            entry.withdrawn = true;
        }
    }

    /// Record the claim of `epoch` that landed on `native` as `version`. An
    /// entry recorded while the claim ran stands when it is the newer one: a
    /// later claim on this chain, or a claim on a later incarnation of the
    /// name. `held_before` is the entry this process held when the claim's
    /// attempt began its load. The claim's put landed on the rows that load
    /// read, so the claim follows that entry whatever the two epochs are: on
    /// one chain the epoch only rises, and a root created again or restored
    /// starts below what `main`, which has no native name, held before.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_claim(
        &self,
        key: &HolderKey,
        native: Option<&str>,
        admission: Option<u64>,
        epoch: u64,
        version: u64,
        claim_order: u64,
        held_before: Option<u64>,
    ) {
        let mut held = self.lock();
        if held.get(key).is_some_and(|entry| {
            if Some(entry.claim_order) == held_before {
                false
            } else if entry.native.as_deref() == native {
                (entry.admission, entry.epoch) >= (admission, epoch)
            } else {
                entry.claim_order > claim_order
            }
        }) {
            return;
        }
        held.insert(
            key.clone(),
            HeldEpoch {
                epoch,
                admission,
                native: native.map(str::to_owned),
                claim_order,
                landed: version,
                pending: 0,
                withdrawn: false,
            },
        );
    }

    pub(crate) fn withdraw_version(
        &self,
        key: &HolderKey,
        native: Option<&str>,
        admission: Option<u64>,
    ) {
        if let Some(entry) = self
            .lock()
            .get_mut(key)
            .filter(|entry| entry.matches(native, admission))
        {
            entry.withdrawn = true;
        }
    }

    pub(crate) fn landed_version(
        &self,
        key: &HolderKey,
        native: Option<&str>,
        admission: Option<u64>,
    ) -> Option<u64> {
        self.lock()
            .get(key)
            .filter(|entry| {
                entry.matches(native, admission) && entry.pending == 0 && !entry.withdrawn
            })
            .map(|entry| entry.landed)
    }

    /// Withdraw only the matching incarnation and admission. A fencing
    /// refusal additionally names the epoch it observed in the registry.
    pub(crate) fn release(
        &self,
        key: &HolderKey,
        native: Option<&str>,
        admission: Option<u64>,
        epoch: Option<u64>,
    ) {
        let mut held = self.lock();
        if held.get(key).is_some_and(|entry| {
            entry.matches(native, admission) && epoch.is_none_or(|epoch| epoch == entry.epoch)
        }) {
            held.remove(key);
        }
    }

    /// A lower epoch read from storage can mean the root was recreated, or
    /// the storage read preceded a new local claim. Clear only a holder the
    /// read proved older or the exact one already held before that read.
    pub(crate) fn release_fenced(
        &self,
        key: &HolderKey,
        native: Option<&str>,
        admission: Option<u64>,
        fenced: Fenced,
        before_load: Option<u64>,
    ) {
        let mut held = self.lock();
        if held.get(key).is_some_and(|entry| {
            entry.matches(native, admission)
                && Some(entry.epoch) == fenced.held
                && (entry.epoch < fenced.current || Some(entry.claim_order) == before_load)
        }) {
            held.remove(key);
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<HolderKey, HeldEpoch>> {
        self.held
            .lock()
            .expect("writer epoch holders lock poisoned")
    }
}

/// What a publication asserts about the writer epoch its load read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EpochAssertion {
    /// An ordinary publication: the rows stand at the epoch the process
    /// holds, 0 when it holds none.
    Publish,
    /// A claim whose first load read `read`: the rows still stand there.
    Claim { read: u64 },
    /// The tombstone that ends a tree's chain: nothing is checked and nothing
    /// is cleared, so a delete proceeds past another process's claim and the
    /// chain keeps its last epoch.
    None,
}

/// What a publication that passed the check does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EpochVerdict {
    /// Write: an ordinary publication its rows, a claim the row at `read + 1`.
    Proceed,
    /// A claim by the process that holds the rows' epoch: nothing to write.
    AlreadyHeld,
}

/// A refused check, the fields of `ManifestConflictDetails::WriterFenced`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Fenced {
    pub(crate) held: Option<u64>,
    pub(crate) read: Option<u64>,
    pub(crate) current: u64,
}

/// The check of one attempt: `held` is what the process holds on the chain
/// the attempt loaded, `current` the epoch of the rows it loaded.
pub(crate) fn check_writer_epoch(
    held: Option<u64>,
    current: u64,
    assertion: EpochAssertion,
) -> std::result::Result<EpochVerdict, Fenced> {
    match assertion {
        EpochAssertion::None => Ok(EpochVerdict::Proceed),
        EpochAssertion::Publish if held.unwrap_or(0) == current => Ok(EpochVerdict::Proceed),
        EpochAssertion::Publish => Err(Fenced {
            held,
            read: None,
            current,
        }),
        EpochAssertion::Claim { .. } if held == Some(current) => Ok(EpochVerdict::AlreadyHeld),
        EpochAssertion::Claim { read } if read == current => Ok(EpochVerdict::Proceed),
        EpochAssertion::Claim { read } => Err(Fenced {
            held,
            read: Some(read),
            current,
        }),
    }
}

/// How a control-fact publication whose put returned no answer settles, by
/// the version it attempted: a claim by its `writer_epoch` row, a branch row
/// by its config entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnansweredPublication {
    /// The version holds this publication's fact.
    Landed,
    /// Another publication holds the version: no request of this one lands.
    Lost,
    /// The store acknowledged the version and it holds something else.
    InDoubt,
}

/// `landed` is whether the attempted version holds the publication's fact.
pub(crate) fn settle_unanswered(landed: bool, after_ack: bool) -> UnansweredPublication {
    match (landed, after_ack) {
        (true, _) => UnansweredPublication::Landed,
        (false, true) => UnansweredPublication::InDoubt,
        (false, false) => UnansweredPublication::Lost,
    }
}

pub(crate) fn settle_unanswered_claim(
    attempted: Option<&WriterEpochRow>,
    attempt_id: &str,
    after_ack: bool,
) -> UnansweredPublication {
    settle_unanswered(
        attempted.is_some_and(|row| row.attempt_id == attempt_id),
        after_ack,
    )
}

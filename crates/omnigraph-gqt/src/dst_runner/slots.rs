//! Worker slots: how many worker processes one runner process keeps in
//! flight. A case in flight holds one slot for the executions the planned
//! order runs one at a time, so its own worker never waits. A seed's second
//! execution starts beside the first only on a spare slot, granted while
//! fewer than the limit are held.

use std::num::NonZeroUsize;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) struct WorkerSlots {
    limit: usize,
    held: AtomicUsize,
}

/// A held slot, released when dropped.
pub(super) struct Slot<'a>(&'a WorkerSlots);

static PROCESS: OnceLock<WorkerSlots> = OnceLock::new();

/// This process's slots. Until `set_limit` the limit is the machine's
/// available parallelism, which the corpus test's threads already fill.
pub(super) fn process() -> &'static WorkerSlots {
    PROCESS.get_or_init(|| {
        WorkerSlots::new(std::thread::available_parallelism().map_or(1, NonZeroUsize::get))
    })
}

/// The limit of this process, set before its first case. False once the
/// slots exist, which leaves them as they are.
pub(super) fn set_limit(limit: usize) -> bool {
    PROCESS.set(WorkerSlots::new(limit)).is_ok()
}

impl WorkerSlots {
    pub(super) const fn new(limit: usize) -> Self {
        Self {
            limit,
            held: AtomicUsize::new(0),
        }
    }

    /// The slot of a case in flight. It is never refused: the planned order's
    /// own worker starts whatever else runs.
    pub(super) fn hold(&self) -> Slot<'_> {
        self.held.fetch_add(1, Ordering::SeqCst);
        Slot(self)
    }

    /// A spare slot, while fewer than the limit are held.
    pub(super) fn spare(&self) -> Option<Slot<'_>> {
        self.held
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |held| {
                (held < self.limit).then_some(held + 1)
            })
            .ok()
            .map(|_| Slot(self))
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.held.fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_case_holds_one_slot_and_a_spare_is_granted_only_below_the_limit() {
        let slots = WorkerSlots::new(2);
        let case = slots.hold();
        let spare = slots.spare().expect("one case of two slots leaves a spare");
        assert!(slots.spare().is_none(), "both slots are held");
        drop(spare);
        assert!(slots.spare().is_some(), "a released spare is granted again");
        drop(case);
        let (first, second) = (slots.hold(), slots.hold());
        assert!(
            slots.spare().is_none(),
            "two cases in flight leave no spare"
        );
        let third = slots.hold();
        assert_eq!(
            slots.held.load(Ordering::SeqCst),
            3,
            "a case is never refused"
        );
        drop((first, second, third));
        assert_eq!(slots.held.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn at_limit_one_no_spare_is_ever_granted() {
        let slots = WorkerSlots::new(1);
        let _case = slots.hold();
        assert!(slots.spare().is_none());
    }

    #[test]
    fn spares_never_exceed_the_limit_under_contention() {
        let slots = WorkerSlots::new(4);
        let most = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| {
                    for _ in 0..2_000 {
                        if let Some(_spare) = slots.spare() {
                            most.fetch_max(slots.held.load(Ordering::SeqCst), Ordering::SeqCst);
                        }
                    }
                });
            }
        });
        assert!(most.load(Ordering::SeqCst) <= 4, "{most:?}");
        assert_eq!(slots.held.load(Ordering::SeqCst), 0);
    }
}

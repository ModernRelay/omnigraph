//! The index-state figure `/readyz` reports: how many declared indexes of the
//! served graphs' `main` are in each state. A derived view, never a second
//! authority: each figure is the sum of the engine's read-only status
//! ([`omnigraph::db::IndexStatusReport::counts`]), the readiness route answers
//! the last figure without waiting, and a refresh runs in the background once
//! the last attempt is older than the refresh interval. Names stay behind the
//! authenticated route; `/readyz` carries counts only.
//!
//! `/readyz` is unauthenticated, so the refresh is bounded by construction:
//! at most one runs, a new attempt never starts within the interval of the
//! previous one *whatever its outcome* (a persistent failure is throttled
//! exactly like a success), and a [`RefreshTicket`] gives the claim back when
//! it is dropped, so a panic, a cancelled task or a runtime shutdown cannot
//! leave the view refreshing forever.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use omnigraph::db::{IndexStateCounts, Omnigraph};
use omnigraph_api_types::IndexStateCountsOutput;

/// The least time between two refresh attempts, successful or not.
pub(crate) const REFRESH_AFTER: Duration = Duration::from_secs(60);

/// The longest a refresh may run before it counts as a failed attempt: a
/// stalled store read must not hold the claim, or the figure, forever.
pub(crate) const REFRESH_DEADLINE: Duration = Duration::from_secs(30);

/// The oldest figure `/readyz` serves: three intervals. Past it the figure is
/// dropped, not served stale, so the readiness answer's "within a bounded age"
/// holds even while a refresh hangs or keeps failing.
pub(crate) const MAX_FIGURE_AGE: Duration = Duration::from_secs(180);

#[derive(Default)]
struct State {
    /// The last complete figure and when it was computed; `None` until a
    /// refresh completes, and after an attempt that could not read every graph
    /// (unknown, never low).
    figure: Option<(Instant, IndexStateCountsOutput)>,
    /// When the last attempt finished, however it ended.
    last_attempt: Option<Instant>,
    refreshing: bool,
}

pub(crate) struct IndexCoverageView {
    state: Mutex<State>,
    interval: Duration,
    deadline: Duration,
    max_age: Duration,
}

impl Default for IndexCoverageView {
    fn default() -> Self {
        Self::with_bounds(REFRESH_AFTER, REFRESH_DEADLINE, MAX_FIGURE_AGE)
    }
}

/// The right to run one refresh. Finishing it records the figure; dropping it
/// without finishing (a panic, a cancelled future, a task never polled) records
/// a failed attempt, which the interval then throttles like any other.
pub(crate) struct RefreshTicket {
    view: Arc<IndexCoverageView>,
    finished: bool,
}

impl RefreshTicket {
    /// Run the refresh over `engines` and record its figure.
    pub(crate) async fn run(self, engines: Vec<Arc<Omnigraph>>) {
        self.run_probe(probe(engines)).await;
    }

    /// Record what `probe` returns; `None` is a failed attempt.
    async fn run_probe(mut self, probe: impl Future<Output = Option<IndexStateCounts>>) {
        // A refresh that outlives its deadline is a failed attempt.
        let figure = tokio::time::timeout(self.view.deadline, probe)
            .await
            .unwrap_or_else(|_| {
                tracing::warn!("readyz: the index status refresh timed out");
                None
            });
        self.view.finish(figure);
        self.finished = true;
    }
}

impl Drop for RefreshTicket {
    fn drop(&mut self) {
        if !self.finished {
            self.view.finish(None);
        }
    }
}

impl IndexCoverageView {
    fn with_bounds(interval: Duration, deadline: Duration, max_age: Duration) -> Self {
        Self {
            state: Mutex::default(),
            interval,
            deadline,
            max_age,
        }
    }

    #[cfg(test)]
    fn with_interval(interval: Duration) -> Self {
        Self::with_bounds(interval, REFRESH_DEADLINE, MAX_FIGURE_AGE)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// The last figure, and a ticket when the caller should start a refresh:
    /// none is running and the last attempt is absent or older than the
    /// interval. At most one caller gets a ticket.
    pub(crate) fn observe(
        self: &Arc<Self>,
    ) -> (Option<IndexStateCountsOutput>, Option<RefreshTicket>) {
        let mut state = self.lock();
        let figure = state
            .figure
            .filter(|(computed, _)| computed.elapsed() < self.max_age)
            .map(|(_, figure)| figure);
        let due = state
            .last_attempt
            .is_none_or(|attempt| attempt.elapsed() >= self.interval);
        if !due || state.refreshing {
            return (figure, None);
        }
        state.refreshing = true;
        (
            figure,
            Some(RefreshTicket {
                view: Arc::clone(self),
                finished: false,
            }),
        )
    }

    fn finish(&self, figure: Option<IndexStateCounts>) {
        let mut state = self.lock();
        let now = Instant::now();
        state.figure = figure.map(|figure| (now, IndexStateCountsOutput::from(figure)));
        state.last_attempt = Some(now);
        state.refreshing = false;
    }
}

/// Read every engine's `main` and sum the counts. A graph that could not be
/// read makes the figure unknown rather than low.
async fn probe(engines: Vec<Arc<Omnigraph>>) -> Option<IndexStateCounts> {
    let mut counts = IndexStateCounts::default();
    let mut complete = true;
    for engine in &engines {
        // Unprobed: a metadata read, outside compute admission.
        match engine.index_status_unprobed("main", None).await {
            Ok(report) => counts.add(report.counts()),
            Err(error) => {
                complete = false;
                tracing::warn!(error = %error, "readyz: the index status read failed");
            }
        }
    }
    complete.then_some(counts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counts(current: u64) -> IndexStateCounts {
        IndexStateCounts {
            current,
            ..IndexStateCounts::default()
        }
    }

    // A persistent failure is throttled like a success: one attempt per
    // interval, not one per probe of an unauthenticated endpoint.
    // contract: E5
    #[tokio::test]
    async fn a_failing_refresh_is_throttled_by_the_interval() {
        let view = Arc::new(IndexCoverageView::with_interval(Duration::from_secs(3600)));
        let (figure, ticket) = view.observe();
        assert!(figure.is_none());
        ticket
            .expect("the first caller refreshes")
            .run_probe(async { None })
            .await;
        for _ in 0..5 {
            let (figure, ticket) = view.observe();
            assert!(
                figure.is_none() && ticket.is_none(),
                "no retry inside the interval"
            );
        }
        // The same view, once the interval has passed, may try again.
        let view = Arc::new(IndexCoverageView::with_interval(Duration::ZERO));
        view.observe().1.unwrap().run_probe(async { None }).await;
        assert!(view.observe().1.is_some());
    }

    #[tokio::test]
    async fn a_figure_is_served_until_the_next_attempt_replaces_it() {
        let view = Arc::new(IndexCoverageView::with_interval(Duration::ZERO));
        view.observe()
            .1
            .unwrap()
            .run_probe(async { Some(counts(3)) })
            .await;
        let (figure, ticket) = view.observe();
        assert_eq!(figure.map(|figure| figure.current), Some(3));
        // A later failed attempt makes the figure unknown, never stale-low.
        ticket.unwrap().run_probe(async { None }).await;
        assert_eq!(view.observe().0, None);
    }

    // A refresh that hangs is bounded by its deadline: its claim comes back.
    #[tokio::test]
    async fn a_hung_refresh_times_out_and_releases_the_view() {
        let view = Arc::new(IndexCoverageView::with_bounds(
            Duration::ZERO,
            Duration::from_millis(20),
            MAX_FIGURE_AGE,
        ));
        let ticket = view.observe().1.unwrap();
        ticket.run_probe(std::future::pending()).await;
        assert!(
            view.observe().1.is_some(),
            "the hung refresh gave the claim back"
        );
    }

    // A figure older than the bound is not served, whatever happened since.
    #[tokio::test]
    async fn a_figure_older_than_the_bound_is_not_served() {
        let view = Arc::new(IndexCoverageView::with_bounds(
            Duration::from_secs(3600),
            REFRESH_DEADLINE,
            Duration::ZERO,
        ));
        view.observe()
            .1
            .unwrap()
            .run_probe(async { Some(counts(1)) })
            .await;
        assert_eq!(
            view.observe().0,
            None,
            "past its age bound the figure is dropped"
        );
        let view = Arc::new(IndexCoverageView::with_bounds(
            Duration::from_secs(3600),
            REFRESH_DEADLINE,
            Duration::from_secs(3600),
        ));
        view.observe()
            .1
            .unwrap()
            .run_probe(async { Some(counts(1)) })
            .await;
        assert_eq!(view.observe().0.map(|figure| figure.current), Some(1));
    }

    // A ticket dropped unfinished (cancelled, never polled) gives the claim
    // back and counts as a failed attempt.
    #[tokio::test]
    async fn a_dropped_ticket_does_not_leave_the_view_refreshing() {
        let view = Arc::new(IndexCoverageView::with_interval(Duration::ZERO));
        let ticket = view.observe().1.unwrap();
        assert!(view.observe().1.is_none(), "one refresh at a time");
        drop(ticket);
        assert!(view.observe().1.is_some(), "the claim came back");
    }

    #[tokio::test]
    async fn a_panicking_refresh_does_not_leave_the_view_refreshing() {
        let view = Arc::new(IndexCoverageView::with_interval(Duration::ZERO));
        let ticket = view.observe().1.unwrap();
        let task = tokio::spawn(async move {
            ticket
                .run_probe(async { panic!("the probe panicked") })
                .await;
        });
        assert!(task.await.unwrap_err().is_panic());
        assert!(view.observe().1.is_some(), "the panic released the claim");
    }

    // The interval applies to a dropped ticket too.
    #[tokio::test]
    async fn a_dropped_ticket_is_throttled_by_the_interval() {
        let view = Arc::new(IndexCoverageView::with_interval(Duration::from_secs(3600)));
        drop(view.observe().1.unwrap());
        assert!(view.observe().1.is_none());
    }
}

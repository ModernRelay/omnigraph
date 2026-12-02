//! The index-coverage figure `/readyz` reports: how many declared indexes of
//! the served graphs' `main` have no index built. A derived view, never a
//! second authority: each figure is recomputed from the engine's read-only
//! probe ([`omnigraph::Omnigraph::unindexed_indexes_on`]), the readiness
//! route answers the last figure without waiting, and a refresh runs in the
//! background once the figure is older than [`REFRESH_AFTER`]. Names stay behind
//! the authenticated routes (a load's receipt); `/readyz` carries counts only.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use omnigraph::db::Omnigraph;

/// A figure older than this is recomputed on the next readiness request.
pub(crate) const REFRESH_AFTER: Duration = Duration::from_secs(60);

/// Declared indexes of `main` with no index built, over the graphs probed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexCoverage {
    /// Indexes with no index built.
    pub(crate) unindexed_indexes: u64,
    /// Graphs with at least one such index.
    pub(crate) unindexed_graphs: usize,
}

#[derive(Default)]
struct State {
    /// The last figure and when it was computed; `None` until the first
    /// refresh completes or when the last refresh could not probe every graph.
    figure: Option<(Instant, IndexCoverage)>,
    refreshing: bool,
}

#[derive(Default)]
pub(crate) struct IndexCoverageView {
    state: Mutex<State>,
}

impl IndexCoverageView {
    /// The last figure, and whether the caller should start a refresh (none
    /// is running and the figure is absent or stale). At most one caller is
    /// told to refresh.
    pub(crate) fn observe(&self) -> (Option<IndexCoverage>, bool) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let figure = state.figure.map(|(_, figure)| figure);
        let stale = state
            .figure
            .is_none_or(|(computed, _)| computed.elapsed() >= REFRESH_AFTER);
        let start = stale && !state.refreshing;
        if start {
            state.refreshing = true;
        }
        (figure, start)
    }

    /// Probe every engine's `main` and record the figure. A graph the probe
    /// could not read makes the figure unknown rather than low.
    pub(crate) async fn refresh(self: Arc<Self>, engines: Vec<Arc<Omnigraph>>) {
        let mut figure = IndexCoverage {
            unindexed_indexes: 0,
            unindexed_graphs: 0,
        };
        let mut complete = true;
        for engine in &engines {
            match engine.unindexed_indexes_on("main", None).await {
                Ok(unindexed) => {
                    figure.unindexed_indexes += unindexed.len() as u64;
                    figure.unindexed_graphs += usize::from(!unindexed.is_empty());
                }
                Err(error) => {
                    complete = false;
                    tracing::warn!(error = %error, "readyz: the index coverage probe failed");
                }
            }
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.figure = complete.then(|| (Instant::now(), figure));
        state.refreshing = false;
    }
}

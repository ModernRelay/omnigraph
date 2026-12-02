//! The index-state figure `/readyz` reports: how many declared indexes of the
//! served graphs' `main` are in each state. A derived view, never a second
//! authority: each figure is recomputed from the engine's read-only status
//! ([`omnigraph::db::Omnigraph::index_status`]), the readiness route answers the
//! last figure without waiting, and a refresh runs in the background once the
//! figure is older than [`REFRESH_AFTER`]. Names stay behind the authenticated
//! route; `/readyz` carries counts only.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use omnigraph::db::{IndexState, Omnigraph};
use omnigraph_api_types::IndexStateCountsOutput;

/// A figure older than this is recomputed on the next readiness request.
pub(crate) const REFRESH_AFTER: Duration = Duration::from_secs(60);

#[derive(Default)]
struct State {
    /// The last figure and when it was computed; `None` until the first
    /// refresh completes or when the last refresh could not probe every graph.
    figure: Option<(Instant, IndexStateCountsOutput)>,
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
    pub(crate) fn observe(&self) -> (Option<IndexStateCountsOutput>, bool) {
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

    /// Read every engine's `main` and record the counts. A graph that could
    /// not be read makes the figure unknown rather than low.
    pub(crate) async fn refresh(self: Arc<Self>, engines: Vec<Arc<Omnigraph>>) {
        let mut counts = IndexStateCountsOutput::default();
        let mut complete = true;
        for engine in &engines {
            match engine.index_status("main", None).await {
                Ok(report) => {
                    for index in &report.indexes {
                        let slot = match index.state {
                            IndexState::Current => &mut counts.current,
                            IndexState::Missing => &mut counts.missing,
                            IndexState::Lagging => &mut counts.lagging,
                            IndexState::Incompatible => &mut counts.incompatible,
                            IndexState::Unbuildable => &mut counts.unbuildable,
                        };
                        *slot += 1;
                    }
                }
                Err(error) => {
                    complete = false;
                    tracing::warn!(error = %error, "readyz: the index status read failed");
                }
            }
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.figure = complete.then(|| (Instant::now(), counts));
        state.refreshing = false;
    }
}

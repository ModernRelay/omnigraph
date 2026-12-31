//! The graph log: the second implementation of the catalog, proposed by the
//! RFC "Graph writes through one log: WAL, group commit, memtable" and built
//! beside the first catalog writer under the RFC "Infrastructure for
//! specialized storage formats: the catalog writer". A graph of a process told
//! the log ([`crate::catalog_format`]) commits every publication as one entry
//! of its branch's log, under `__log/entries/<branch>/` below the graph root,
//! through the first writer's own loop: [`publisher::GraphLogCommit`] is the
//! commit point the loop hands the publication to where it would write the
//! next `__manifest` version, so the anchor's version stands still and the
//! branch's number is a position. The
//! reads of such a graph are [`reader::LogReader`]'s, selected at the reader
//! seam by the same configuration. The graph is born under the log and stays
//! there: its `__manifest` carries the one catalog stamp, and nothing in the
//! store tells the two apart, so the log is for the roots a harness creates.
//! The module is compiled only in a harness build, one with the crate's `dst`
//! feature, and in this crate's own tests; no release build holds it.
//! Branch identity, candidates and tags stay refs and versions of the anchor.
//!
//! The entry is the log RFC's, written through the store of [`log`]: one
//! object per publication named by its zero-padded position, created only if
//! absent (the one put-if-absent that arbitrates the position), carrying the
//! branch's rows as the storage batch of the publication (the whole set every
//! `SNAPSHOT_EVERY` entries of the branch, the changed rows and removed ids
//! between), the anchor version those rows stand on and the head commit; it
//! names no other branch, each branch counting its own positions. A chain
//! version written beside the log (a branch row on main, a cold fragment) is
//! folded over the entry by the reader. A candidate's detached version stays a
//! detached version of the anchor.

pub(crate) mod log;
pub(crate) mod publisher;
pub(crate) mod reader;

use std::sync::Arc;

use lance::Dataset;

use crate::error::Result;
use crate::state;

/// The log's first entry of a graph born under the log: the genesis
/// `rows` as a snapshot standing on `anchor`, main's one `__manifest` version.
/// A create is these two writes; a crash between them leaves a graph the
/// chain opens and a log-configured open refuses, as it refuses a chain graph.
pub(crate) async fn genesis(
    root_uri: &str,
    session: &Arc<lance::session::Session>,
    anchor: &Dataset,
    rows: &state::ManifestRows,
) -> Result<()> {
    let commit = publisher::GraphLogCommit::of_native(root_uri, session, None);
    Box::pin(commit.record_version(anchor, rows, None))
        .await
        .map(|_| ())
}

/// The entries this process appended to any graph's log: what a harness that
/// told the process the log reads as the proof its publications went through
/// it, the genesis entry of every graph it created among them.
pub fn entries_appended() -> u64 {
    publisher::entries_appended()
}

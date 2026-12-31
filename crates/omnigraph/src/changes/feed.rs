//! The durable first-parent change feed.
//!
//! A poll walks one captured branch incarnation's first-parent chain from the
//! caller's position toward the captured head (the cut), emitting one
//! [`super::GraphChangeBlock`] per commit through the shared per-commit enumerator.
//! The durable cursor advances only over complete commits: a response that
//! ends inside a block carries a page token and no cursor, so a caller can
//! never checkpoint a partial block. The server persists no consumer state —
//! every position lives in the caller-owned opaque cursor.

use std::collections::{HashMap, HashSet};

use omnigraph_compiler::settings::ChangeLineage;

use super::enumerate::{
    self, ChangeDiscovery, CommitEnumeration, ContinuationKey, PageBudget, PendingChange,
    enumerate_commit_changes,
};
use super::model::{
    CHANGE_FEED_DEFAULT_COMMITS_PER_POLL, CHANGE_FEED_MAX_COMMITS_PER_POLL,
    COMMIT_CHANGES_DEFAULT_BYTES, COMMIT_CHANGES_DEFAULT_CHANGES, ChangeCause,
    ChangeFeedContinuation, ChangeFeedPosition, ChangeFeedRequest, ChangeFeedStart,
};
use super::token::{
    self, BranchScopeV1, FEED_PURPOSE, FeedCursorV1, FeedPageTokenV1, KIND_FEED_CURSOR,
    KIND_FEED_PAGE, cursor_rejected,
};
use super::{PreparedBlock, PreparedChangeFeed};
use crate::db::commit_graph::Lineage;
use crate::db::manifest::{CommitBuffer, HistoryRecord, history};
use crate::db::{ReadCheck, Snapshot, write_queue::ReadCapture};
use crate::error::{OmniError, Result};
use crate::table_store::TableStore;

/// One coherent capture of a branch for feed derivation: the head with its
/// snapshot, the buffer beside it, the incarnation witness, the genesis, and
/// the lineage of the head.
pub(crate) struct ChangeFeedCut {
    pub(crate) branch: Option<String>,
    pub(crate) head: String,
    /// The record of `head` and the graph as of it, from the `__manifest`
    /// version that held it.
    pub(crate) head_record: HistoryRecord,
    pub(crate) head_snapshot: Snapshot,
    /// The buffer of that `__manifest` version: the state of a commit it holds
    /// is read from it with no request.
    pub(crate) buffer: CommitBuffer,
    pub(crate) control_session: std::sync::Arc<lance::session::Session>,
    pub(crate) witness: String,
    pub(crate) genesis: String,
    pub(crate) lineage: Lineage,
    /// Forward first-parent child index over this cut's head→genesis chain:
    /// chain member → its unique child ON the chain (head has none). Built
    /// during cut construction by the same walk that finds genesis, it makes
    /// on-chain membership O(1) and lets a poll walk FORWARD from its cursor
    /// bounded by `max_commits`, instead of cloning the whole unread backlog
    /// into a `Vec` before the ceiling is consulted.
    pub(crate) first_parent_children: HashMap<String, String>,
}

impl ChangeFeedCut {
    /// Up to `limit + 1` commits of the first-parent chain strictly after
    /// `after` and at most up to `from` (inclusive), walking FORWARD via the
    /// child index, oldest-first. The one element past `limit` is a sentinel
    /// proving more commits remain, so the caller can distinguish a ceiling
    /// stop from a caught-up walk without materializing the backlog. `None`
    /// when either endpoint is off this cut's chain or `from` is behind
    /// `after` (both endpoints originate from checksummed continuations, whose
    /// mint order guarantees `after` is an ancestor of its `from`; a stale or
    /// cross-cut pairing surfaces as the walk running past `from`'s position
    /// into the head without meeting it).
    fn chain_after(&self, from: &str, after: &str, limit: usize) -> Option<Vec<String>> {
        if !self.is_on_chain(from) || !self.is_on_chain(after) {
            return None;
        }
        if after == from {
            return Some(Vec::new());
        }
        let mut chain = Vec::new();
        let mut cursor = after;
        while chain.len() <= limit {
            // Running past the head without meeting `from` means `from` is not
            // ahead of `after` on this chain.
            let child = self.first_parent_children.get(cursor)?;
            chain.push(child.clone());
            if child == from {
                return Some(chain);
            }
            cursor = child;
        }
        // Ceiling reached with `from` still ahead: `chain[..limit]` is a valid
        // oldest-first prefix of `(after, from]`, plus one sentinel element.
        Some(chain)
    }

    /// O(1): every chain member except the head is a key of the child index;
    /// the head is on the chain by definition.
    fn is_on_chain(&self, commit_id: &str) -> bool {
        commit_id == self.head || self.first_parent_children.contains_key(commit_id)
    }
}

struct FeedScope {
    graph_identity: String,
    genesis: String,
    branch: BranchScopeV1,
    witness: String,
    filter_digest: String,
}

impl FeedScope {
    fn mint_cursor(&self, after_commit_id: &str) -> Result<String> {
        token::encode_token(&FeedCursorV1 {
            version: token::output_version(KIND_FEED_CURSOR)?,
            kind: KIND_FEED_CURSOR.to_string(),
            graph_identity: self.graph_identity.clone(),
            genesis_commit_id: self.genesis.clone(),
            purpose: FEED_PURPOSE.to_string(),
            branch: self.branch.clone(),
            branch_witness: self.witness.clone(),
            filter_digest: self.filter_digest.clone(),
            after_commit_id: after_commit_id.to_string(),
        })
    }

    fn mint_page_token(
        &self,
        cut_commit_id: &str,
        after_commit_id: &str,
        current_commit_id: &str,
        key: &ContinuationKey,
    ) -> Result<String> {
        token::encode_token(&FeedPageTokenV1 {
            version: token::output_version(KIND_FEED_PAGE)?,
            kind: KIND_FEED_PAGE.to_string(),
            graph_identity: self.graph_identity.clone(),
            genesis_commit_id: self.genesis.clone(),
            purpose: FEED_PURPOSE.to_string(),
            branch: self.branch.clone(),
            branch_witness: self.witness.clone(),
            filter_digest: self.filter_digest.clone(),
            cut_commit_id: cut_commit_id.to_string(),
            after_commit_id: after_commit_id.to_string(),
            current_commit_id: current_commit_id.to_string(),
            type_id: key.type_id.clone(),
            position: key.position.clone(),
            operation_rank: key.operation_rank,
            change_index: key.change_index,
        })
    }

    /// Validate the shared scope fields every feed continuation binds.
    fn validate(
        &self,
        graph_identity: &str,
        genesis: &str,
        branch: &BranchScopeV1,
        witness: &str,
        filter_digest: &str,
    ) -> Result<()> {
        if graph_identity != self.graph_identity {
            return Err(cursor_rejected(
                "change feed continuation does not belong to this graph",
            ));
        }
        if genesis != self.genesis {
            return Err(cursor_rejected(
                "change feed continuation was minted for a different graph history",
            ));
        }
        if branch != &self.branch {
            return Err(cursor_rejected(
                "change feed continuation was minted for a different branch",
            ));
        }
        if witness != self.witness {
            return Err(cursor_rejected(
                "change feed continuation was minted for a different branch incarnation",
            ));
        }
        if filter_digest != self.filter_digest {
            return Err(cursor_rejected(
                "change feed continuation was minted for a different filter scope",
            ));
        }
        Ok(())
    }
}

/// Mint a durable cursor positioned after `after_commit_id` in this cut and
/// scope — the baseline handshake's `AfterCommit(H)` equivalent.
pub(crate) fn mint_cursor_after(
    graph_identity: &str,
    cut: &ChangeFeedCut,
    scope: &super::model::ChangeFeedScope,
    after_commit_id: &str,
) -> Result<String> {
    FeedScope {
        graph_identity: token::hashed_identity(graph_identity),
        genesis: cut.genesis.clone(),
        branch: BranchScopeV1::for_branch(cut.branch.as_deref()),
        witness: cut.witness.clone(),
        filter_digest: token::filter_digest(scope),
    }
    .mint_cursor(after_commit_id)
}

/// Where this poll starts, after position validation.
struct ResolvedPosition {
    /// Head of this poll's cut (commits after it stay outside the page).
    cut_commit_id: String,
    /// Last complete commit already consumed.
    after_commit_id: String,
    /// In-commit resume for an interrupted poll.
    resume: Option<(String, ContinuationKey)>,
    /// The original durable cursor, echoed into a typed gap when the very
    /// first commit of the poll is unreadable.
    durable_cursor: Option<String>,
}

/// One poll of the change feed against one captured cut.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn poll(
    root_uri: &str,
    store: &TableStore,
    graph_identity: &str,
    cut: &ChangeFeedCut,
    request: &ChangeFeedRequest,
    can_read: &mut ReadCheck<'_>,
    lineage: ChangeLineage,
    capture: ReadCapture,
) -> Result<PreparedChangeFeed> {
    let max_changes = request
        .max_changes
        .unwrap_or(COMMIT_CHANGES_DEFAULT_CHANGES);
    let max_bytes = request.max_bytes.unwrap_or(COMMIT_CHANGES_DEFAULT_BYTES);
    enumerate::validate_change_page_limits(max_changes, max_bytes)?;
    let max_commits = request
        .max_commits
        .unwrap_or(CHANGE_FEED_DEFAULT_COMMITS_PER_POLL);
    if max_commits == 0 {
        return Err(OmniError::manifest(
            "change feed commit ceiling must be greater than zero",
        ));
    }
    if max_commits > CHANGE_FEED_MAX_COMMITS_PER_POLL {
        return Err(OmniError::resource_limit(
            "change_feed_commits_per_poll",
            CHANGE_FEED_MAX_COMMITS_PER_POLL as u64,
            max_commits as u64,
        ));
    }

    let scope = FeedScope {
        graph_identity: token::hashed_identity(graph_identity),
        genesis: cut.genesis.clone(),
        branch: BranchScopeV1::for_branch(cut.branch.as_deref()),
        witness: cut.witness.clone(),
        filter_digest: token::filter_digest(&request.scope),
    };

    let position = resolve_position(&scope, cut, &request.position)?;
    let Some(chain) = cut.chain_after(
        &position.cut_commit_id,
        &position.after_commit_id,
        max_commits,
    ) else {
        return Err(cursor_rejected(
            "change feed continuation names a commit outside this branch's first-parent chain",
        ));
    };
    // Commits actually walked into this poll's forward chain: bounded by
    // `max_commits + 1` (the sentinel), NOT the backlog — the forward-child
    // index replaced the head→cursor clone that visited the whole unread
    // backlog before the ceiling was consulted. On-chain validation is O(1)
    // membership, so this counter is the poll's complete chain-walk CPU term.
    crate::instrumentation::record_feed_commits_visited(chain.len());
    if chain.is_empty() {
        return Ok(PreparedChangeFeed {
            blocks: Vec::new(),
            continuation: ChangeFeedContinuation::AtBlockBoundary {
                cursor: scope.mint_cursor(&position.after_commit_id)?,
                caught_up: position.cut_commit_id == cut.head,
            },
        });
    }
    if let Some((current_commit_id, _)) = &position.resume {
        if chain.first() != Some(current_commit_id) {
            return Err(cursor_rejected(
                "change feed page token no longer names the next commit of its cut",
            ));
        }
    }

    let mut budget = PageBudget::new(max_changes, max_bytes);
    let mut blocks: Vec<PreparedBlock<ChangeCause>> = Vec::new();
    let mut after_completed = position.after_commit_id.clone();
    let mut opened = None;
    let manager = capture.manager();
    let mut initial = Some(capture);

    for (index, commit_id) in chain.iter().enumerate() {
        let boundary_stop =
            |blocks: Vec<PreparedBlock<ChangeCause>>, after: &str| -> Result<PreparedChangeFeed> {
                Ok(PreparedChangeFeed {
                    blocks,
                    continuation: ChangeFeedContinuation::AtBlockBoundary {
                        cursor: scope.mint_cursor(after)?,
                        caught_up: false,
                    },
                })
            };
        // Also stop when the BYTE budget is exhausted. The budget remembers
        // page-wide emission state, so even a positive remainder cannot grant
        // the next commit another solo-oversized exception; zero can stop here
        // without opening that commit. The next poll's fresh budget resumes
        // forward progress from this block boundary.
        if index == max_commits || budget.remaining_rows == 0 || budget.remaining_bytes == 0 {
            return boundary_stop(blocks, &after_completed);
        }

        // The requested branch can inherit history from several other
        // branches. Authorize before opening the first parent or deriving a
        // diff, which can itself reveal a schema boundary or a history gap.
        let commit = cut.lineage.get_commit(commit_id).ok_or_else(|| {
            OmniError::manifest_internal(format!("lineage is missing commit '{commit_id}'"))
        })?;
        let authored = commit.graph_branch.as_deref().unwrap_or("main");
        if !can_read(authored) {
            if blocks.is_empty() {
                return Err(OmniError::Policy(format!(
                    "reading this change feed requires read on branch '{authored}'"
                )));
            }
            return boundary_stop(blocks, &after_completed);
        }

        // Only this pair is in use. The previous child remains pinned
        // while we admit the next one on the original cut. If cleanup
        // reached a later commit first, report the usual gap or stop
        // at the last complete block.
        let capture = match initial.take() {
            Some(guard) => guard,
            None => manager.capture_read().await?,
        };
        let (snapshots, parent_snapshot) = match &mut opened {
            Some(pair) => pair,
            None => {
                let mut snapshots =
                    PollSnapshots::read(root_uri, cut, &after_completed, &chain).await?;
                let mut parent = snapshots.of(&after_completed).await?;
                parent.protect(&capture);
                opened.insert((snapshots, parent))
            }
        };
        let mut child_snapshot = match snapshots.of(commit_id).await {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return first_or_boundary(
                    error,
                    commit_id,
                    blocks,
                    &position,
                    &scope,
                    &after_completed,
                );
            }
        };
        child_snapshot.protect(&capture);
        drop(capture);
        let resume = position
            .resume
            .as_ref()
            .filter(|(current, _)| index == 0 && current == commit_id)
            .map(|(_, key)| key.clone());
        let mut changes: Vec<PendingChange> = Vec::new();
        let outcome = enumerate_commit_changes(
            store,
            parent_snapshot,
            &child_snapshot,
            graph_identity,
            commit_id,
            ChangeDiscovery::for_commit(lineage, commit),
            &request.scope,
            resume.as_ref(),
            &mut budget,
            &mut changes,
        )
        .await;
        let cause = ChangeCause::from(commit);
        match outcome {
            Ok(CommitEnumeration::Complete) => {
                blocks.push(PreparedBlock::selected(
                    cause,
                    changes,
                    parent_snapshot,
                    &child_snapshot,
                )?);
                after_completed = commit_id.clone();
                *parent_snapshot = child_snapshot;
            }
            Ok(CommitEnumeration::Truncated(key)) => {
                let page_token = scope.mint_page_token(
                    &position.cut_commit_id,
                    &after_completed,
                    commit_id,
                    &key,
                )?;
                blocks.push(PreparedBlock::selected(
                    cause,
                    changes,
                    parent_snapshot,
                    &child_snapshot,
                )?);
                return Ok(PreparedChangeFeed {
                    blocks,
                    continuation: ChangeFeedContinuation::MidBlock { page_token },
                });
            }
            Ok(CommitEnumeration::Exhausted { required_bytes }) => {
                // Nothing was emitted for this commit. With no blocks on the
                // page the budget is untouched — whether this is a fresh poll
                // or a page-token resume, the single change exceeds the
                // poll's own byte ceiling, so surface the typed limit now
                // instead of deferring it behind an empty boundary page.
                if blocks.is_empty() {
                    return Err(OmniError::resource_limit(
                        "commit_changes_page_bytes",
                        max_bytes,
                        required_bytes,
                    ));
                }
                return boundary_stop(blocks, &after_completed);
            }
            Err(error) => {
                return first_or_boundary(
                    error,
                    commit_id,
                    blocks,
                    &position,
                    &scope,
                    &after_completed,
                );
            }
        }
    }

    Ok(PreparedChangeFeed {
        blocks,
        continuation: ChangeFeedContinuation::AtBlockBoundary {
            cursor: scope.mint_cursor(&after_completed)?,
            caught_up: position.cut_commit_id == cut.head,
        },
    })
}

/// A commit that cannot be derived (reclaimed history or a schema boundary)
/// surfaces as its typed error only when it is the FIRST commit of the poll;
/// otherwise the page ends atomically at the previous block boundary and the
/// next poll surfaces the typed error deterministically.
fn first_or_boundary(
    error: OmniError,
    commit_id: &str,
    blocks: Vec<PreparedBlock<ChangeCause>>,
    position: &ResolvedPosition,
    scope: &FeedScope,
    after_completed: &str,
) -> Result<PreparedChangeFeed> {
    let typed = match error {
        OmniError::HistoricalVersionReclaimed { .. } => OmniError::ChangeFeedGap {
            cursor: position.durable_cursor.clone(),
            first_unreadable_commit_id: commit_id.to_string(),
        },
        error => error,
    };
    if blocks.is_empty() {
        return Err(typed);
    }
    match typed {
        OmniError::ChangeFeedGap { .. } | OmniError::ChangeSchemaBoundary { .. } => {
            Ok(PreparedChangeFeed {
                blocks,
                continuation: ChangeFeedContinuation::AtBlockBoundary {
                    cursor: scope.mint_cursor(after_completed)?,
                    caught_up: false,
                },
            })
        }
        // Anything else (I/O, internal) fails the whole page: a partial page
        // is never published on an unclassified error.
        other => Err(other),
    }
}

/// The snapshots of the commits one poll examines.
struct PollSnapshots<'a> {
    root_uri: &'a str,
    cut: &'a ChangeFeedCut,
    /// The records of the commits among them that the cut holds neither as
    /// its head nor in its buffer, from one scan of `__history`; no scan when
    /// the cut holds them all.
    settled: HashMap<String, HistoryRecord>,
    /// The native refs this poll has proven live.
    live: HashSet<String>,
    /// The retired native refs this poll opened by exact commit.
    retired: HashSet<String>,
}

impl<'a> PollSnapshots<'a> {
    async fn read(
        root_uri: &'a str,
        cut: &'a ChangeFeedCut,
        position: &str,
        chain: &[String],
    ) -> Result<Self> {
        let ids: Vec<&str> = std::iter::once(position)
            .chain(chain.iter().map(String::as_str))
            .filter(|id| *id != cut.head && cut.buffer.get(id).is_none())
            .collect();
        let settled = history::read_records_of(root_uri, &cut.control_session, &ids).await?;
        Ok(Self {
            root_uri,
            cut,
            settled,
            live: HashSet::new(),
            retired: HashSet::new(),
        })
    }

    /// The graph as of `commit_id`: the cut's snapshot for its head, else the
    /// `table` rows of the commit's record, from the cut's buffer or from
    /// `__history`. A retired incarnation opens by its exact commit.
    async fn of(&mut self, commit_id: &str) -> Result<Snapshot> {
        let (commit, snapshot) = if commit_id == self.cut.head {
            (
                self.cut.head_record.commit.clone(),
                self.cut.head_snapshot.clone(),
            )
        } else if let Some(buffered) = self.cut.buffer.get(commit_id) {
            let record = self
                .cut
                .buffer
                .record_of(buffered, &self.cut.head_record.tables);
            let snapshot =
                Snapshot::wrap(record.snapshot(self.root_uri, &self.cut.control_session)?);
            (record.commit, snapshot)
        } else {
            let record = self.settled.remove(commit_id).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "graph commit '{commit_id}' is an ancestor of the head of this branch and \
                     `__history` does not hold its record"
                ))
            })?;
            let snapshot =
                Snapshot::wrap(record.snapshot(self.root_uri, &self.cut.control_session)?);
            (record.commit, snapshot)
        };
        if let Some(native) = &commit.native_branch
            && !self.live.contains(native)
            && !self.retired.contains(native)
        {
            // One door: a retired incarnation opens by its exact commit while
            // the polled branch, still the incarnation this cut captured,
            // reaches it.
            let retired = Box::pin(crate::db::graph_coordinator::admit_commit(
                self.root_uri,
                &self.cut.control_session,
                &commit,
                crate::db::graph_coordinator::Retention::PolledBranch {
                    branch: self.cut.branch.as_deref(),
                    witness: &self.cut.witness,
                },
                commit_id,
            ))
            .await?;
            if retired {
                self.retired.insert(native.clone());
            } else {
                self.live.insert(native.clone());
            }
        }
        if commit
            .native_branch
            .as_ref()
            .is_some_and(|native| self.retired.contains(native))
        {
            return Ok(snapshot.retired_incarnation());
        }
        Ok(snapshot)
    }
}

fn resolve_position(
    scope: &FeedScope,
    cut: &ChangeFeedCut,
    position: &ChangeFeedPosition,
) -> Result<ResolvedPosition> {
    match position {
        ChangeFeedPosition::Start(start) => {
            let after = match start {
                ChangeFeedStart::Now => cut.head.clone(),
                ChangeFeedStart::Beginning => cut.genesis.clone(),
                ChangeFeedStart::AfterCommit(commit_id) => {
                    if !cut.is_on_chain(commit_id) {
                        return Err(cursor_rejected(
                            "start commit is not on this branch's first-parent chain",
                        ));
                    }
                    commit_id.clone()
                }
            };
            Ok(ResolvedPosition {
                cut_commit_id: cut.head.clone(),
                after_commit_id: after,
                resume: None,
                durable_cursor: None,
            })
        }
        ChangeFeedPosition::Cursor(encoded) => {
            let cursor = token::decode_feed_cursor(encoded)?;
            scope.validate(
                &cursor.graph_identity,
                &cursor.genesis_commit_id,
                &cursor.branch,
                &cursor.branch_witness,
                &cursor.filter_digest,
            )?;
            if !cut.is_on_chain(&cursor.after_commit_id) {
                return Err(cursor_rejected(
                    "change feed cursor names a commit outside this branch's first-parent chain",
                ));
            }
            Ok(ResolvedPosition {
                cut_commit_id: cut.head.clone(),
                after_commit_id: cursor.after_commit_id,
                resume: None,
                durable_cursor: Some(encoded.clone()),
            })
        }
        ChangeFeedPosition::PageToken(encoded) => {
            let page = token::decode_feed_page_token(encoded)?;
            scope.validate(
                &page.graph_identity,
                &page.genesis_commit_id,
                &page.branch,
                &page.branch_witness,
                &page.filter_digest,
            )?;
            if !cut.is_on_chain(&page.cut_commit_id) {
                return Err(cursor_rejected(
                    "change feed page token names a cut outside this branch's first-parent chain",
                ));
            }
            let key = ContinuationKey {
                type_id: page.type_id.clone(),
                position: page.position.clone(),
                operation_rank: page.operation_rank,
                change_index: page.change_index,
            };
            Ok(ResolvedPosition {
                // The token's captured cut, NOT the fresh head: commits that
                // arrived after the poll began stay outside its pages.
                cut_commit_id: page.cut_commit_id.clone(),
                after_commit_id: page.after_commit_id.clone(),
                resume: Some((page.current_commit_id.clone(), key)),
                durable_cursor: None,
            })
        }
    }
}

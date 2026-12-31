//! Exact per-commit entity-change enumeration.
//!
//! For one first-parent edge `P -> C` this module derives the logical entity
//! changes by an ordered-by-`id` merge of every changed table lifetime's two
//! pinned endpoints. Logical operation is defined only by the two
//! graph-visible states: absent/present classifies inserts and deletes, and a
//! typed structural image comparison classifies updates while suppressing
//! physical no-ops. Blob descriptors can decide equality directly. Different
//! placements of an equal positive length require an exact byte comparison.
//!
//! Emission order within a block is frozen as
//! `(entity kind: nodes first, opaque type identity, id, operation rank)`;
//! the continuation key inside a page token names a position in that order.

use lance::Dataset;
use omnigraph_compiler::SYSTEM_COLUMNS_V3;
use omnigraph_compiler::settings::ChangeLineage;

use super::candidate_scan::{CandidatePlan, EmitSource};
use super::model::{
    COMMIT_CHANGES_MAX_BYTES, ChangeEntityKind, ChangeFeedScope, ChangeOpKind, EntityEndpoints,
    EntityImage, GraphEntityChange, GraphTypeRef,
};
use super::row_compare::{OrderedRows, RawRow, ScanTargets, rows_equal, user_schema_fingerprint};
use super::token::{cursor_rejected, opaque_type_id};
use super::{changed_table_intervals, parse_table_key};
use crate::db::Snapshot;
use crate::db::commit_graph::GraphCommit;
use crate::db::manifest::system_columns_at_image;
use crate::db::{ImageBlobs, prepare_row_image};
use crate::error::{OmniError, Result};
use crate::seams::{decide_seam, fail};
use crate::table_store::TableStore;

/// Validate caller-supplied page limits against the server-owned ceilings.
/// Zero is a malformed request; above-ceiling values are typed resource
/// limits so transports map them distinctly.
pub(crate) fn validate_change_page_limits(max_changes: usize, max_bytes: u64) -> Result<()> {
    if max_changes == 0 {
        return Err(OmniError::manifest(
            "change page limit must be greater than zero",
        ));
    }
    if max_changes > super::model::COMMIT_CHANGES_MAX_CHANGES {
        return Err(OmniError::resource_limit(
            "commit_changes_page_changes",
            super::model::COMMIT_CHANGES_MAX_CHANGES as u64,
            max_changes as u64,
        ));
    }
    if max_bytes == 0 {
        return Err(OmniError::manifest(
            "change page max_bytes must be greater than zero",
        ));
    }
    if max_bytes > COMMIT_CHANGES_MAX_BYTES {
        return Err(OmniError::resource_limit(
            "commit_changes_page_bytes",
            COMMIT_CHANGES_MAX_BYTES,
            max_bytes,
        ));
    }
    Ok(())
}

/// Shared row/byte budget for one bounded page. The feed threads one budget
/// through every commit of a poll; the finite commit diff uses a fresh one.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PageBudget {
    pub(crate) remaining_rows: usize,
    pub(crate) remaining_bytes: u64,
    /// Page-wide, not commit-local. A feed threads one budget through multiple
    /// commit enumerations, and the solo-oversized forward-progress exception
    /// is legal only for the first change of the whole page.
    emitted_changes: usize,
}

impl PageBudget {
    pub(crate) fn new(max_changes: usize, max_bytes: u64) -> Self {
        Self {
            remaining_rows: max_changes,
            remaining_bytes: max_bytes,
            emitted_changes: 0,
        }
    }

    fn has_emitted(&self) -> bool {
        self.emitted_changes != 0
    }

    fn record_emitted(&mut self) {
        self.emitted_changes = self.emitted_changes.saturating_add(1);
    }
}

/// Continuation position of the last emitted change, carried opaquely inside
/// page tokens. The type is named by its PUBLISHED opaque identity — the same
/// key the emission order uses — so token payloads never carry numeric table
/// or incarnation components. `change_index` is internal bookkeeping that
/// keeps a resumed enumeration's positions monotonic across pages; it is
/// never a public field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContinuationKey {
    pub(crate) type_id: String,
    pub(crate) position: super::token::IdPositionV1,
    pub(crate) operation_rank: u8,
    pub(crate) change_index: usize,
}

/// How one `enumerate_commit_changes` call ended.
pub(crate) enum CommitEnumeration {
    /// Every change of this commit (within scope) was emitted.
    Complete,
    /// The budget closed the page after at least one change emitted by this
    /// call; resume from the key.
    Truncated(ContinuationKey),
    /// The budget could not admit this call's first change. The caller ends
    /// the page at the previous block boundary, or reports the typed
    /// resource-limit error when the page is empty.
    Exhausted { required_bytes: u64 },
}

/// The SDK's Serialize implementation owns the byte budget. Count the
/// ordinary fields with that exact encoder, then add the known lengths of
/// the base64 suffixes. Neither operation allocates a serialized change.
#[derive(Default)]
struct EncodedSize(u64);
impl std::io::Write for EncodedSize {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| std::io::Error::other("change image size exceeds u64"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct PendingImage {
    image: EntityImage,
    blobs: ImageBlobs,
}

pub(crate) struct PendingChange {
    change: GraphEntityChange,
    // The exact charge used for packing. This includes both placeholders
    // and their padded base64 suffixes, even for a solo oversized change.
    pub(super) encoded_bytes: u64,
    before: ImageBlobs,
    after: ImageBlobs,
}

/// One entity change borrowed from a protected block. The image
/// properties are available only through the complete JSON writer.
pub struct ChangeView<'a> {
    pub kind: ChangeEntityKind,
    pub entity_type: &'a GraphTypeRef,
    pub id: &'a str,
    pub op: ChangeOpKind,
    pub before: Option<ImageView<'a>>,
    pub after: Option<ImageView<'a>>,
}

/// A block keeps its source versions alive while this view is borrowed.
pub struct ImageView<'a> {
    pub endpoints: Option<&'a EntityEndpoints>,
    properties: &'a serde_json::Map<String, serde_json::Value>,
    blobs: &'a ImageBlobs,
}

impl ImageView<'_> {
    /// Emit a complete JSON object in bounded chunks. On error discard
    /// the unfinished output and retry from the last complete page.
    pub async fn write_properties<F, Fut>(
        &self,
        emit: &mut crate::db::JsonChunks<'_, F>,
    ) -> Result<()>
    where
        F: FnMut(Vec<u8>) -> Fut + Send,
        Fut: std::future::Future<Output = Result<()>> + Send,
    {
        self.blobs.write_properties(self.properties, emit).await
    }
}

impl PendingChange {
    pub(super) fn view(&self) -> ChangeView<'_> {
        fn image<'a>(image: &'a EntityImage, blobs: &'a ImageBlobs) -> ImageView<'a> {
            ImageView {
                endpoints: image.endpoints.as_ref(),
                properties: &image.properties,
                blobs,
            }
        }
        ChangeView {
            kind: self.change.kind,
            entity_type: &self.change.entity_type,
            id: &self.change.id,
            op: self.change.op,
            before: self
                .change
                .before
                .as_ref()
                .map(|side| image(side, &self.before)),
            after: self
                .change
                .after
                .as_ref()
                .map(|side| image(side, &self.after)),
        }
    }

    fn new(
        kind: ChangeEntityKind,
        entity_type: GraphTypeRef,
        id: String,
        op: ChangeOpKind,
        before: Option<PendingImage>,
        after: Option<PendingImage>,
    ) -> Result<Self> {
        let split = |value: Option<PendingImage>| match value {
            Some(pending) => (Some(pending.image), pending.blobs),
            None => (None, ImageBlobs::default()),
        };
        let (before, old) = split(before);
        let (after, new) = split(after);
        let change = GraphEntityChange {
            kind,
            entity_type,
            id,
            op,
            before,
            after,
        };
        let mut count = EncodedSize::default();
        serde_json::to_writer(&mut count, &change)
            .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
        let before_bytes = old.encoded_bytes()?;
        let after_bytes = new.encoded_bytes()?;
        let encoded_bytes = count
            .0
            .checked_add(before_bytes)
            .and_then(|n| n.checked_add(after_bytes))
            .ok_or_else(|| OmniError::manifest_internal("change image size exceeds u64"))?;
        Ok(Self {
            change,
            encoded_bytes,
            before: old,
            after: new,
        })
    }

    pub(crate) fn deferred_sides(&self) -> (bool, bool) {
        (!self.before.is_empty(), !self.after.is_empty())
    }

    pub(super) async fn materialize(mut self) -> Result<GraphEntityChange> {
        if let Some(image) = &mut self.change.before {
            self.before.finish(&mut image.properties).await?;
        }
        if let Some(image) = &mut self.change.after {
            self.after.finish(&mut image.properties).await?;
        }
        Ok(self.change)
    }
}

/// Hoist the endpoint roles from this commit's schema. Keep large
/// managed values lazy until the page admits the complete change.
async fn emitted_image(
    dataset: &Dataset,
    raw: &RawRow,
    kind: ChangeEntityKind,
) -> Result<PendingImage> {
    crate::instrumentation::record_change_image_materialized();
    let (mut properties, blobs) =
        prepare_row_image(dataset, &raw.slice, 0, SYSTEM_COLUMNS_V3.id).await?;
    properties.remove(SYSTEM_COLUMNS_V3.id);
    let endpoints = if kind == ChangeEntityKind::Edge {
        let from = properties
            .remove(SYSTEM_COLUMNS_V3.src)
            .and_then(|value| value.as_str().map(str::to_string))
            .ok_or_else(|| OmniError::manifest_internal("edge image is missing src"))?;
        let to = properties
            .remove(SYSTEM_COLUMNS_V3.dst)
            .and_then(|value| value.as_str().map(str::to_string))
            .ok_or_else(|| OmniError::manifest_internal("edge image is missing dst"))?;
        Some(EntityEndpoints { from, to })
    } else {
        None
    };
    Ok(PendingImage {
        image: EntityImage {
            properties,
            endpoints,
        },
        blobs,
    })
}

pub(crate) enum Emit {
    Delete(RawRow),
    Insert(RawRow),
    Update { before: RawRow, after: RawRow },
}

impl Emit {
    /// Two rows with a common id can only emit an update. Apply the
    /// operation filter before a comparison that may read both Blobs.
    pub(crate) async fn matches(
        &self,
        scope: &ChangeFeedScope,
        parent: &Dataset,
        child: &Dataset,
    ) -> Result<bool> {
        if !scope.wants_op(self.op()) {
            return Ok(false);
        }
        match self {
            Self::Update { before, after } => Ok(!rows_equal(parent, before, child, after).await?),
            Self::Insert(_) | Self::Delete(_) => Ok(true),
        }
    }

    pub(crate) fn op(&self) -> ChangeOpKind {
        match self {
            Self::Insert(_) => ChangeOpKind::Insert,
            Self::Update { .. } => ChangeOpKind::Update,
            Self::Delete(_) => ChangeOpKind::Delete,
        }
    }
}

/// The next in-scope logical change in the ordered id merge, or `None` when
/// both sides are exhausted. Excluded operations need no image or
/// payload work. An in-scope update can require a byte comparison.
pub(crate) async fn next_emit(
    from: &mut OrderedRows,
    to: &mut OrderedRows,
    scope: &ChangeFeedScope,
) -> Result<Option<Emit>> {
    loop {
        let left_id = from.peek().await?.map(|row| row.id.clone());
        let right_id = to.peek().await?.map(|row| row.id.clone());
        let emit = match (left_id, right_id) {
            (None, None) => return Ok(None),
            (Some(_), None) => Emit::Delete(from.pop().await?.expect("peeked row present")),
            (None, Some(_)) => Emit::Insert(to.pop().await?.expect("peeked row present")),
            (Some(left), Some(right)) if left < right => {
                Emit::Delete(from.pop().await?.expect("peeked row present"))
            }
            (Some(left), Some(right)) if left > right => {
                Emit::Insert(to.pop().await?.expect("peeked row present"))
            }
            (Some(_), Some(_)) => {
                let left = from.pop().await?.expect("peeked row present");
                let right = to.pop().await?.expect("peeked row present");
                Emit::Update {
                    before: left,
                    after: right,
                }
            }
        };
        if !emit.matches(scope, from.dataset(), to.dataset()).await? {
            continue;
        }
        return Ok(Some(emit));
    }
}

/// One paired table lifetime that survived the schema gate, with both pinned
/// datasets already open (the same handles the scans consume, so a changed
/// interval costs at most two opens per page).
struct IntervalPlan {
    /// The published opaque type identity: the block ordering key, the
    /// continuation key, and `GraphTypeRef.id`, all one value.
    opaque_id: String,
    kind: ChangeEntityKind,
    type_name: String,
    type_key: String,
    from_dataset: Dataset,
    to_dataset: Dataset,
    /// The candidate-pruning decision, computed by `plan_intervals` BEFORE the
    /// final post-open head witness. The adjacent transaction is referenced by
    /// the already-pinned child manifest, and `Some` stores the complete
    /// transaction-touched parent/child fragment plan so emission performs no
    /// later history lookup. `None` means the exact ordered merge.
    candidate_plan: Option<CandidatePlan>,
}

/// Resolve the exceptional bounded digest position to its exact logical ID.
///
/// Normal (<=256-byte) IDs still use one `id > exact` scan. A longer ID begins
/// at its fixed-size prefix and scans only the equal-prefix change range. We do
/// this proof before constructing any response change so a missing or
/// ambiguous digest fails the whole page rather than publishing a guessed
/// continuation. Once the unique row is known, the ordinary ordered merge is
/// reopened after that exact ID.
async fn resolve_digest_position(
    plan: &IntervalPlan,
    scope: &ChangeFeedScope,
    key: &ContinuationKey,
) -> Result<String> {
    debug_assert!(key.position.is_digest());
    let after = Some(key.position.scan_after());
    let mut left = OrderedRows::open(plan.from_dataset.clone(), after).await?;
    let mut right = OrderedRows::open(plan.to_dataset.clone(), after).await?;
    let mut resolved: Option<String> = None;
    while let Some(emit) = next_emit(&mut left, &mut right, scope).await? {
        let (id, operation_rank) = match &emit {
            Emit::Insert(row) | Emit::Delete(row) => (row.id.as_str(), emit.op().rank()),
            Emit::Update { after, .. } => (after.id.as_str(), emit.op().rank()),
        };
        if !key.position.prefix_contains(id) {
            break;
        }
        if !key.position.matches_digest(id) {
            continue;
        }
        if operation_rank != key.operation_rank {
            return Err(cursor_rejected(
                "change continuation digest names the wrong operation",
            ));
        }
        if resolved.is_some() {
            return Err(cursor_rejected(
                "change continuation digest is ambiguous within its prefix range",
            ));
        }
        resolved = Some(id.to_string());
    }
    resolved.ok_or_else(|| {
        cursor_rejected("change continuation digest no longer names a change in this commit")
    })
}

fn schema_boundary(graph_commit_id: &str, table_key: &str) -> OmniError {
    let (_, type_name) = parse_table_key(table_key);
    OmniError::ChangeSchemaBoundary {
        graph_commit_id: graph_commit_id.to_string(),
        type_name: type_name.to_string(),
    }
}

decide_seam! {
    /// A change-feed poll has passed the final post-open logical head witness
    /// for one commit, and is about to plan each interval's emitter. Tests
    /// delete and recreate a named branch here: any live read of the branch's
    /// numeric-path history after this point (the replaceable read — version
    /// manifests sit at numeric paths, unlike UUID-named data and transaction
    /// files) would classify the interval from the REPLACEMENT branch's
    /// transactions and can silently omit the original commit's deletes.
    pub static CHANGE_FEED_POST_HEAD_WITNESS = ("change_feed.post_head_witness", Unreachable, [Fail]);
}

decide_seam! {
    /// A change-feed poll has reopened and re-proven a commit's manifest
    /// snapshot, but has not yet opened the per-table datasets it names. Tests
    /// delete and recreate a named branch here to prove the physical table open
    /// re-proves the branch incarnation (via the manifest e_tag) rather than
    /// reading the replacement branch's rows at the same path and version.
    pub static CHANGE_FEED_PRE_TABLE_OPEN = ("change_feed.pre_table_open", Unreachable, [Fail]);
}

/// Prove the P→C pair compatible for entity diff and open every surviving
/// paired lifetime, in the frozen `(kind rank, published type id)` order —
/// the same opaque identity the emitted changes and continuation keys carry,
/// so a caller can reproduce the order from the response alone.
///
/// The gate runs over ALL changed intervals before anything is emitted, so a
/// schema boundary refuses the whole commit deterministically on every page.
/// Non-empty added or removed lifetimes are schema evolution with data
/// present — refused, never synthesized into entity inserts/deletes; empty
/// ones emit nothing. The gate deliberately ignores the request scope: a
/// boundary is a property of the commit pair, not of one filtered view.
async fn plan_intervals(
    store: &TableStore,
    parent: &Snapshot,
    child: &Snapshot,
    schema_identity_domain: &str,
    graph_commit_id: &str,
    pair_rows_by_identity: bool,
    scope: &ChangeFeedScope,
) -> Result<Vec<IntervalPlan>> {
    let intervals = changed_table_intervals(parent, child);

    // The manifest snapshots are captured and re-proven, but the per-table
    // datasets are opened next by (branch path, numeric version). A branch
    // delete/recreate in this window would retarget those opens. Two witnesses
    // close it: `open_at_entry_verified`'s per-table e_tag comparison
    // (defense-in-depth; unavailable on an e_tag-less store) and the logical
    // post-open `reprove_named_branch_heads` below (load-bearing on every
    // store). Tests park here to exercise the window.
    fail(&CHANGE_FEED_PRE_TABLE_OPEN)?;

    let mut plans = Vec::with_capacity(intervals.len());
    for interval in intervals {
        let table_key = interval.type_key();
        match (interval.from, interval.to) {
            (None, Some(added)) => {
                if added.entity_count > 0 {
                    return Err(schema_boundary(graph_commit_id, table_key));
                }
            }
            (Some(removed), None) => {
                if removed.entity_count > 0 {
                    return Err(schema_boundary(graph_commit_id, table_key));
                }
            }
            (Some(from), Some(to)) => {
                let from_dataset = store
                    .open_at_entry_verified(from)
                    .await?
                    .into_pin()
                    .into_dataset();
                let child_pin = store.open_at_entry_verified(to).await?;
                let to_dataset = child_pin.pin().dataset();
                system_columns_at_image(from_dataset.schema(), table_key)?;
                system_columns_at_image(to_dataset.schema(), table_key)?;
                if user_schema_fingerprint(&from_dataset) != user_schema_fingerprint(to_dataset) {
                    return Err(schema_boundary(graph_commit_id, table_key));
                }
                let (kind, type_name) = parse_table_key(table_key);
                let kind: ChangeEntityKind = kind.into();
                // Classify the interval HERE — before the head witness below —
                // and retain the complete physical plan. The one transaction is
                // referenced by the already-pinned child manifest; no history
                // lookup is permitted later during emission. Scope-filtered
                // intervals are never emitted, so their stored decision is
                // irrelevant.
                let candidate_plan = if scope.wants_kind(kind) && scope.wants_type_name(type_name) {
                    super::candidate_scan::interval_candidate_plan(
                        from,
                        to,
                        &from_dataset,
                        &child_pin,
                        pair_rows_by_identity,
                    )
                    .await?
                } else {
                    None
                };
                plans.push(IntervalPlan {
                    opaque_id: opaque_type_id(schema_identity_domain, interval.identity),
                    kind,
                    type_name: type_name.to_string(),
                    type_key: from.type_key.clone(),
                    from_dataset,
                    to_dataset: child_pin.into_pin().into_dataset(),
                    candidate_plan,
                });
            }
            (None, None) => unreachable!("changed intervals have at least one endpoint"),
        }
    }
    reprove_named_branch_heads(store, parent).await?;
    reprove_named_branch_heads(store, child).await?;
    // Nothing after this witness may read the branch's numeric-path history
    // live: version manifests sit at replaceable numeric paths (unlike
    // UUID-named data and transaction files), so a later live read would see a
    // recreated branch's history under this commit's label. Tests park here
    // and recreate the branch to pin that contract.
    fail(&CHANGE_FEED_POST_HEAD_WITNESS)?;
    // The opaque ids are domain-scoped SHA-256 projections of distinct
    // immutable identities, so this order is total and deterministic.
    plans.sort_by(|left, right| {
        left.kind
            .rank()
            .cmp(&right.kind.rank())
            .then_with(|| left.opaque_id.cmp(&right.opaque_id))
    });
    Ok(plans)
}

/// Reprove the captured graph branch after table opens, including on stores
/// without table ETags. Table-fork ownership does not identify this graph branch.
async fn reprove_named_branch_heads(store: &TableStore, snapshot: &Snapshot) -> Result<()> {
    let Some(branch) = snapshot.graph_branch() else {
        return Ok(());
    };
    // A snapshot opened through an already retired incarnation (its branch
    // deleted while a live branch retained the commit) is an immutable native
    // ref under a unique name: there is no live name to reprove, and a
    // recreated branch cannot reuse it. A collector reclaim surfaces as a loud
    // table-read gap.
    if snapshot.is_retired_incarnation() {
        return Ok(());
    }
    // Reprove authority with fresh metadata while retaining the captured
    // provider registry; the data session may contain an earlier page's view.
    let control_session =
        crate::lance_access::statement_session(store.session().store_registry(), 0, 0);
    let fresh = crate::db::manifest::ManifestCoordinator::snapshot_at_with_session(
        store.root_uri(),
        Some(branch),
        snapshot.graph_manifest_version(),
        &control_session,
    )
    .await?;
    if fresh.graph_head(Some(branch)) != snapshot.graph_head(Some(branch)) {
        return Err(OmniError::manifest(format!(
            "change feed branch '{branch}' has no persisted native-branch \
             incarnation witness after the per-table opens; the branch was \
             deleted and recreated during the poll"
        )));
    }
    Ok(())
}

/// How an interval with no adjacent-transaction proof is discovered: the
/// session's `change_lineage`, and whether `to` descends from `from` through
/// first parents with no merge commit after `from`, without which stamp
/// equality proves nothing across the two sides: a merge can take the merged
/// branch's table pins, whose history never read `from`'s.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ChangeDiscovery {
    pub(crate) lineage: ChangeLineage,
    pub(crate) linear_descent: bool,
}

impl ChangeDiscovery {
    /// The interval from `commit`'s first parent to `commit`, the feed's and
    /// the commit page's shape: linear unless `commit` is a merge commit.
    pub(crate) fn for_commit(lineage: ChangeLineage, commit: &GraphCommit) -> Self {
        Self {
            lineage,
            linear_descent: commit.merged_parent_commit_id.is_none(),
        }
    }

    fn pair_rows_by_identity(self) -> bool {
        self.linear_descent && self.lineage != ChangeLineage::Off
    }
}

/// Enumerate one commit's entity changes into `out`, charging `budget` per
/// emitted change (serialized size of the complete change, both images
/// included). Resumes deterministically from a continuation key over the same
/// two immutable snapshots.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn enumerate_commit_changes(
    store: &TableStore,
    parent: &Snapshot,
    child: &Snapshot,
    schema_identity_domain: &str,
    graph_commit_id: &str,
    discovery: ChangeDiscovery,
    scope: &ChangeFeedScope,
    resume: Option<&ContinuationKey>,
    budget: &mut PageBudget,
    out: &mut Vec<PendingChange>,
) -> Result<CommitEnumeration> {
    let plans = plan_intervals(
        store,
        parent,
        child,
        schema_identity_domain,
        graph_commit_id,
        discovery.pair_rows_by_identity(),
        scope,
    )
    .await?;

    let mut resume_seen = resume.is_none();
    // `change_index` is client-controlled (it round-trips through the page
    // token, whose checksum is integrity not authenticity) and is pure
    // monotonic bookkeeping — the authoritative resume position is `(type_id,
    // id)`. Saturate so a crafted `usize::MAX` cannot panic under overflow
    // checks or wrap in release; a bounded wrong counter has no observable effect.
    let mut next_change_index = resume.map_or(0, |key| key.change_index.saturating_add(1));
    let mut last_emitted: Option<ContinuationKey> = None;
    let mut emitted_this_call = false;

    for plan in plans {
        // Skip lifetimes wholly outside the scope; the schema gate above
        // already covered them.
        if !scope.wants_kind(plan.kind) || !scope.wants_type_name(&plan.type_name) {
            continue;
        }
        let after_id = match resume {
            Some(key) if !resume_seen => {
                if plan.opaque_id == key.type_id {
                    let exact = if key.position.is_digest() {
                        resolve_digest_position(&plan, scope, key).await?
                    } else {
                        key.position.scan_after().to_string()
                    };
                    resume_seen = true;
                    Some(exact)
                } else {
                    // Sorted before the continuation position: consumed by an
                    // earlier page.
                    continue;
                }
            }
            _ => None,
        };

        let type_ref = GraphTypeRef {
            id: plan.opaque_id.clone(),
            name: plan.type_name.clone(),
        };
        // Per-interval emitter: the touched-fragment candidate path when the
        // commit's effect is a proven adjacent row-set-preserving shape, else
        // the exact full ordered merge. Both yield the same id-ordered `Emit`
        // stream, so the budgeting/continuation loop below is identical.
        // Before-images come from the parent handle, after-images from the
        // child handle. The pruning decision itself was made by
        // `plan_intervals` before, and covered by, the final head witness — no
        // live history read happens here.
        let scan_targets = ScanTargets::for_page(budget.remaining_rows, budget.remaining_bytes);
        let row_identity = matches!(plan.candidate_plan, Some(CandidatePlan::RowIdentity { .. }));
        if row_identity {
            crate::instrumentation::record_change_interval_row_identity();
        } else if plan.candidate_plan.is_none() {
            crate::instrumentation::record_change_interval_exact_merge();
        }
        let verify = row_identity && discovery.lineage == ChangeLineage::Verify;
        let oracle = if verify {
            Some(
                EmitSource::plan(
                    plan.from_dataset.clone(),
                    plan.to_dataset.clone(),
                    None,
                    after_id.as_deref(),
                    scope,
                    scan_targets,
                )
                .await?,
            )
        } else {
            None
        };
        let mut source = EmitSource::plan(
            plan.from_dataset,
            plan.to_dataset,
            plan.candidate_plan,
            after_id.as_deref(),
            scope,
            scan_targets,
        )
        .await?;
        if let Some(oracle) = oracle {
            source = EmitSource::verified(source, oracle, &plan.type_key);
        }

        while let Some(emit) = source.next().await? {
            // A token promises another logical change. Finding one can
            // require comparing relocated Blobs of the same length. Once
            // the budget runs out, never build that change's output images.
            if budget.remaining_rows == 0 || (budget.remaining_bytes == 0 && budget.has_emitted()) {
                return Ok(match last_emitted {
                    Some(key) if emitted_this_call => CommitEnumeration::Truncated(key),
                    // A feed can carry an exhausted page-wide budget into the
                    // next commit. Its caller ends at the previous block
                    // boundary; no image-size value is needed in that case.
                    _ => CommitEnumeration::Exhausted { required_bytes: 0 },
                });
            }
            let op = emit.op();
            let (id, before, after) = match emit {
                Emit::Insert(raw) => {
                    let image = emitted_image(source.child_dataset(), &raw, plan.kind).await?;
                    (raw.id, None, Some(image))
                }
                Emit::Delete(raw) => {
                    let image = emitted_image(source.parent_dataset(), &raw, plan.kind).await?;
                    (raw.id, Some(image), None)
                }
                Emit::Update { before, after } => {
                    let before_image =
                        emitted_image(source.parent_dataset(), &before, plan.kind).await?;
                    let after_image =
                        emitted_image(source.child_dataset(), &after, plan.kind).await?;
                    (after.id, Some(before_image), Some(after_image))
                }
            };
            let pending = PendingChange::new(plan.kind, type_ref.clone(), id, op, before, after)?;
            let encoded_bytes = pending.encoded_bytes;

            // Forward progress: the byte budget is a packing target, never a
            // wall. A change that exceeds the remaining bytes ends the page at
            // the previous boundary ONLY if the page already carries a change;
            // if it is the FIRST change of the page it is emitted SOLO (even
            // over budget), so a legal committed change — whose two images can
            // exceed the write-path-derived ceiling once managed Blobs inline as
            // base64 — is always deliverable, one per page if needed. The row
            // budget still bounds packing. `Exhausted` is retained for a feed
            // carrying a page-wide budget already consumed by a prior block;
            // a standalone request's validated budget starts nonzero.
            let over_bytes = encoded_bytes > budget.remaining_bytes;
            if over_bytes && budget.has_emitted() {
                return Ok(match last_emitted {
                    Some(key) if emitted_this_call => CommitEnumeration::Truncated(key),
                    _ => CommitEnumeration::Exhausted {
                        required_bytes: encoded_bytes,
                    },
                });
            }
            let position = super::token::IdPositionV1::for_id(&pending.change.id);
            out.push(pending);
            budget.remaining_rows -= 1;
            // Saturating: a solo over-budget change drives remaining_bytes to 0,
            // so the next change (if any) ends the page here rather than
            // overflowing it further.
            budget.remaining_bytes = budget.remaining_bytes.saturating_sub(encoded_bytes);
            budget.record_emitted();
            last_emitted = Some(ContinuationKey {
                type_id: plan.opaque_id.clone(),
                position,
                operation_rank: op.rank(),
                change_index: next_change_index,
            });
            emitted_this_call = true;
            next_change_index = next_change_index.saturating_add(1);
        }
    }

    if !resume_seen {
        return Err(cursor_rejected(
            "change continuation no longer names a changed graph type in this commit",
        ));
    }
    Ok(CommitEnumeration::Complete)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Omnigraph, ReadTarget};
    use crate::loader::LoadMode;

    /// The named-branch re-prove reads `__manifest` on a zero-cache session
    /// over the store's registry and never through the store's data session.
    /// Lance keys a cached manifest by dataset URI and version alone where a
    /// store reports no ETag, so a data session warmed by an earlier page
    /// must not be the one that answers whether the branch head is unchanged.
    #[tokio::test]
    async fn reproving_a_branch_head_reads_nothing_through_the_data_session() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::Session::from_defaults(
            std::sync::Arc::new(
                Omnigraph::init(uri, "node Person {\n    name: String @key\n}\n")
                    .await
                    .unwrap(),
            ),
            omnigraph_compiler::settings::SessionSettings::default(),
        );
        db.load(
            "main",
            r#"{"type":"Person","data":{"name":"a"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
        db.branch_create("feature").await.unwrap();
        db.load(
            "feature",
            r#"{"type":"Person","data":{"name":"b"}}"#,
            LoadMode::Append,
        )
        .await
        .unwrap();
        let snapshot = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
        let store = TableStore::new(
            db.root_uri(),
            crate::lance_access::LanceAccessContext::new().data_session(),
        );
        // Warm the data session with the branch's own `__manifest` first.
        crate::db::manifest::ManifestCoordinator::snapshot_at_with_session(
            store.root_uri(),
            Some("feature"),
            snapshot.graph_manifest_version(),
            &store.session(),
        )
        .await
        .unwrap();
        let warm = store.session().metadata_cache_stats().await;
        assert!(warm.num_entries > 0, "the data session was not warmed");

        reprove_named_branch_heads(&store, &snapshot).await.unwrap();
        let after = store.session().metadata_cache_stats().await;
        assert_eq!(
            (after.hits, after.misses, after.num_entries),
            (warm.hits, warm.misses, warm.num_entries),
            "the branch-head re-prove consulted the data session's metadata cache"
        );
    }
}

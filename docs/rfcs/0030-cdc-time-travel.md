---
rfc: "0030"
title: "Graph diffs, change feeds and retained history"
track: maintainer
status: accepted
implementation: partial
authors:
  - OmniGraph maintainers
created: 2026-08-05
updated: 2026-10-13
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC 0030: Graph diffs, change feeds and retained history

> **Detached-only tables disposition:**
> [RFC: Detached-only tables](2026-09-21-detached-only-tables.md) changed the
> feed for detached pins: the change set comes from the commit itself, with
> deletes read from its `omnigraph.deleted_ids` record. Linear intervals only:
> the row-lineage stamp classification in §4.2, the §4.3 rules that a removing
> commit always falls back to the exact ID comparison and that no delete record
> is persisted for the reader, and the adjacent-version admission and
> `_row_last_updated_at_version` filter of the §14 candidate pruning. Current:
> the feed contract, which is entity changes, the exact ordered comparison as
> authority and fallback, cursors, and retention gaps.

C0–C3 and the graph diff phases D1–D3 (§8) are implemented. The §4.4
ordering, client-pagination, and continuation-size gates are closed as
recorded in §14. C4–C6 remain design-stage.

**Depends on:** ADR 0013 Phase 7 graph lineage, ADR 0022 snapshot capture and
publication, ADR 0023 exact-`id` table fencing, and ADR 0028 immutable table
identity.

**Surveyed:** OmniGraph `main` at commit
`d0b4502dfe463138524ed9b53cfa5c0ab83a5deb` (internal schema v6); the Lance
surface was revalidated against the pinned 10.0.0 release.

**Audience:** engine, server, CLI, and documentation maintainers.

---

## 0. Decision

OmniGraph will expose entity-data changes in graph vocabulary: node or edge,
graph type identity and name, logical entity ID, edge endpoints, operation, and
exact logical before/after values. Public results do not expose tables,
datasets, fragments, physical versions, row addresses, or storage ordering
keys.

Three public surfaces share one private enumerator of the entity changes
between two pinned graph snapshots:

1. A **finite commit entity diff** compares one exact graph commit with its
   first parent. It is an inspection result. A `next_page_token` may continue a
   bounded response, but there is no durable feed cursor.
2. A **durable entity change feed** returns those graph commit blocks in
   first-parent order. Its cursor means the caller has consumed every complete
   commit through one position; it advances only after the final page of that
   commit.
3. A **graph diff** (§8) compares any two graph read targets, or
   a branch with its merge base, and returns the net entity changes between
   them in the same entity shape, without a cause.

A page token and feed cursor are deliberately separate. The token means
"continue this response." The cursor means "resume the durable feed after this
complete commit." The CLI consumes page tokens automatically without retaining
earlier pages; raw HTTP and page-level engine clients continue explicitly.

The implementation reuses the coordinator we already have:

1. `__manifest` graph lineage selects the branch path and supplies commit,
   parent, merge-parent, actor, and graph-snapshot authority.
2. The two exact manifest snapshots select each table lifetime's exact Lance
   begin/end versions.
3. Lance's native row-version tracking supplies inserts and updates from the
   dataset checked out at the **exact end version**.
4. Deletes come from an exact, bounded comparison of live logical IDs at the
   begin and end snapshots. Lance 10 has no complete deleted-row feed.
5. Opaque page tokens bound one response; a separate caller-owned cursor
   resumes the graph feed. OmniGraph stores no per-consumer state.

This is a derived read model. It adds no WAL, transaction manager, change-log
table, server-side cursor registry, delete tombstone, or second coordinator.
It does not expose Lance paths, branches, fragment IDs, row addresses, or
per-table versions as public CDC concepts.

The first contract is a **cause-carrying entity-data diff**. Inserts carry the
exact child after-image, updates carry exact parent before- and child
after-images, and deletes carry the exact parent before-image. Edge images
carry their endpoints as graph references.

Entity-data diff and graph-schema diff are separate contracts. A schema change
is not translated into synthetic row inserts, updates, or deletes. Historical
schema selection used to decode a retained row is private correctness
machinery, not a user-facing schema-history feature. Every commit written at
storage format 14 or later names the schema content it was written under, so
the authority historical decoding needs now exists (§2, §10.1). The shipped
entity surfaces still fail with a typed error at a schema boundary; crossing
one is phase C6.

## 1. What Lance gives us—and what it does not

The design is based on the pinned Lance 10.0.0 implementation as well as the
published format documentation.

| Lance surface | Safe use in this RFC | Boundary |
|---|---|---|
| Immutable dataset versions and exact checkout | Read the exact table state selected by each graph manifest snapshot | Cleanup may remove an old version permanently |
| Stable row IDs and `_row_created_at_version` / `_row_last_updated_at_version` | Classify live rows inserted or updated in a table-version interval | Available only when stable row IDs were enabled at dataset creation |
| Public `Dataset::delta()` with streaming inserted/updated/upserted rows | Preferred insert/update substrate after the bounded-batch guard in §9 | It scans the `Dataset` handle's snapshot; asking a current-HEAD handle about an old interval can omit a row changed again later |
| Transaction files | Optional, fail-closed proof that an interval cannot contain logical deletes | They describe physical operations, are reclaimable, and do not persist deleted logical keys |
| `include_deleted_rows()` | Debugging and physical alignment only | It omits compacted tombstones and whole-fragment deletes and returns null `_rowid` for deleted rows |
| Manifest version timestamp | Optional derived publication-time evidence | Writer-clock based, not guaranteed monotonic; enumerating all timestamps reads all retained manifests |
| Tags, branches, and cleanup | Retain exact versions and reclaim old history | Retention can contain holes; it is not one scalar floor shared by all graph tables |

Primary references:

- [Lance row ID and lineage specification](https://lance.org/format/table/row_id_lineage/)
- [Lance transaction specification](https://lance.org/format/table/transaction/)
- [Lance versioning guide](https://lance.org/quickstart/versioning/)
- [Lance read/write and cleanup guide](https://lance.org/guide/read_and_write/)
- [Lance 10.0.0 `DatasetDelta` source](https://github.com/lance-format/lance/blob/v10.0.0/rust/lance/src/dataset/delta.rs)

The v10.0.0 `DatasetDelta` source is byte-identical to the v9.0.0 file
originally surveyed here. There is no merged deleted-row API. Draft
[Lance PR #5002](https://github.com/lance-format/lance/pull/5002) explores
`_row_deleted_at_version`; its continuation
[PR #6671](https://github.com/lance-format/lance/pull/6671) closed without
merging. RFC 0030 keeps an adoption seam for a future complete upstream delete
surface but does not depend on either proposal.

Two details are load-bearing:

- A delta range is exact only when its base `Dataset` is checked out at the
  requested end version. The numeric end version is a row predicate, not a
  snapshot pin. A later update or delete on the handle can otherwise change or
  remove the result for an older interval.
- There is no native complete delete stream. Persisted `Delete` transactions
  carry updated fragments, deleted fragment IDs, and a predicate—not the
  logical keys. Merge-delete is represented as `Update` and likewise does not
  retain those keys.

These facts rule out both a custom tombstone interpretation and the claim that
Lance makes the entire graph feed free. Lance owns the table history; OmniGraph
still owns the small amount of graph-level coordination needed to compose it.

## 2. Existing truth

The required durable authority already exists:

- Each successful graph publish atomically writes its `graph_commit` and
  `graph_head` rows with the table-version changes they describe.
- A `GraphCommit` records `graph_commit_id`, first parent, optional merge
  parent, actor, branch, manifest version, and `created_at`.
- A historical manifest snapshot maps immutable table identity
  `(stable_table_id, table_incarnation_id)` to the exact table branch and Lance
  version visible at that graph commit.
- Persisted accepted SchemaIR v2 owns graph-scoped type/property identity.
  Supported renames preserve it; drop/re-add creates a new declaration
  identity. Public `type.id` is an opaque projection of that graph authority,
  not a second registry or a table identifier.
- Every current v6 graph table is created with stable row IDs and exact
  non-null logical `id` as its unenforced primary key.
- `Omnigraph::diff_page` compares any two graph snapshots, including renamed
  and cross-lineage type lifetimes, through the commit diff's enumerator
  (§8). It replaced the embedded-only, table-shaped `diff_between` and
  `diff_commits`.
- Every graph commit record written at storage format 14 or later carries the
  accepted schema identity it was written under and names its schema content
  (`schema_content_hash`), an immutable `__history/schemas/` object holding
  the contract head, the `.pg` source and the IR. A graph upgraded from an
  older stamp shares one contract across its pre-upgrade commits
  ([schema contract in the manifest](2026-09-30-schema-contract-in-manifest.md)).
- `CommitGraph::merge_base` computes the merge base branch merge classifies
  against; `branch merge-base` reports it (§8.4).

Two version names require precise scope:

- `GraphCommit.created_at` is minted before table effects and remains fixed
  across retries and recovery. Public CDC calls it **`authored_at`**, not
  `committed_at` or `published_at`. Renaming the persisted column is unnecessary
  and would create a format change.
- Before v0.10, `EntityChange.manifest_version` mixed dataset-local row-version
  stamps with a graph-manifest-sounding name. The low-level snapshot diff now
  calls this `published_dataset_version`; a graph feed does not carry the field
  forward. Commit cause belongs on the block, while physical dataset versions
  remain implementation details of feed delivery.

## 3. Public semantic model

### 3.1 Graph-vocabulary entity changes

Conceptually, the engine returns:

```text
GraphChangeBlock {
  cause: {
    graph_commit_id,
    parent_commit_id?,
    merged_parent_commit_id?,
    authored_branch,
    actor_id?,
    authored_at
  },
  changes: [
    {
      kind,
      type: { id, name },
      id,
      op,
      before?: { properties, endpoints?: { from: entity_id, to: entity_id } },
      after?:  { properties, endpoints?: { from: entity_id, to: entity_id } }
    }
  ]
}
```

The exact Rust and wire DTOs land with the implementation. The semantics above
are fixed:

- `kind` is node or edge.
- `type.id` is an opaque graph-scoped type identity. It survives a supported
  rename and changes after drop/re-add. It is not a serialized table,
  incarnation, Lance field, dataset, or path identifier.
- `type.name` is the graph-schema name useful to humans.
- `id` is the graph's exact logical `id`.
- `op` is `INSERT`, `UPDATE`, or `DELETE`.
- Edge endpoints use the same public `from` / `to` graph-reference vocabulary
  as mutation and load. They belong to each image, so an endpoint-moving update
  has distinct before and after endpoints.
- An insert has only the exact child `after` image. An update has the exact
  parent `before` and child `after` images. A delete has only the exact parent
  `before` image.
- Images use the same canonical logical value conversion as graph export.
  Exact reserved Lance virtual columns and other storage-only columns are never
  exposed; a legal user property is not hidden merely because its name starts
  with `_row`.
- Cause is stated once on the block, not copied onto every entity.
- `authored_branch` is the branch on which the commit originally landed. The
  selected feed branch is page/request context; inherited commits on a named
  branch do not have their cause rewritten.

`GraphChangeBlock` is the logical product. Bounded HTTP/SDK transport may split
it into pages that repeat the cause and carry `next_page_token`; `part`,
`commit_complete`, internal change indexes, and byte limits are not entity
fields. A feed returns its durable cursor only on the terminal page.

A physical-only graph commit such as compaction produces an empty block. The
feed cursor still advances over it. Schema operations produce no synthetic
entity changes; crossing an unprovable schema boundary fails as described in
§10 rather than guessing from physical tables.

### 3.2 Branch and merge order

The feed order is the **first-parent chain of one captured graph branch
incarnation**. It is not a global sort of every commit in the DAG.

For a merge commit, changes are computed against the first parent: this is the
state transition observed by a consumer tailing the target branch. The merged
parent ID remains on the cause so a DAG-aware caller can inspect it separately.
No `both sides` mode is part of v1.

The existing `GraphCommit::lineage_key()` remains useful for deterministic
listing and head selection inside one lineage projection. It is not encoded as
the CDC order and is not a cross-branch cursor.

### 3.3 Graph-level filtering

Filters may select graph concepts—node/edge kind, type name, and operation.
Type filtering is **by name only**: the opaque graph type identity carried on
every emitted change is a stable, rename-safe display and join key, not a filter
dimension. A supplied opaque type ID therefore matches nothing rather than
filtering by identity; select the current type name instead. Filters may not
select a Lance dataset, table alias/path, native branch, fragment, or physical
version.

Name-only filtering is a **deliberate v1 scope decision**, not a drafting
correction: it narrows the earlier ID-or-name draft, so an identity-scoped
subscription does not follow a supported type rename — a consumer that must
survive renames filters by nothing (full feed) and joins on the emitted opaque
identity client-side. If rename-stable server-side filtering becomes a
requirement, the sanctioned extension is an explicit ID filter dimension
carried through engine scope, cursor digest, HTTP, CLI, and baseline together;
partial support is not.

Page tokens and feed cursors bind the canonical filter and image contract.
Reusing either with a different scope fails with its corresponding typed scope
error; it never silently skips data.

### 3.4 Finite commit diff versus feed

The finite commit diff asks which entity-data changes one exact commit made
relative to its first parent. It returns one logical block, may paginate with a
`next_page_token`, and never returns or accepts a feed cursor.
The parentless root has no entity diff; callers bootstrap from the exact
baseline instead of receiving invented inserts.

The feed asks for those blocks in first-parent order. It returns a durable
cursor only after a complete block. This keeps bounded transport mechanics out
of the user-facing entity model and avoids freezing the later feed protocol in
an inspection command.

## 4. Exact per-commit derivation

For each first-parent edge `P -> C`:

1. Load the exact graph snapshots named by `P` and `C`.
2. Prove that their logical graph schemas are compatible for entity-data diff.
3. Pair graph type lifetimes by stable graph identity, resolving physical table
   entries privately rather than exposing them.
4. Skip identical physical branch/version pairs internally.
5. Derive changes for each remaining type lifetime.

Logical operation is defined only by the two graph-visible states:

- absent in `P`, present in `C` → insert;
- present in both with different canonical logical images → update;
- present in `P`, absent in `C` → delete;
- present in both with equal images, or absent in both → no entity change.

Lance row-version columns are candidate pruning. They do not override this
definition. In particular, overwrite or restore can make a row look physically
new while reusing a logical graph `id` that was already present.

Equality is typed and structural. It preserves null versus valid empty values,
does not join display strings with a delimiter, and includes the complete
logical Blob reference `(uri, offset, length)` where applicable.

### 4.1 Schema and type-lifetime boundaries

Adding, dropping, renaming, or recreating a type is schema evolution, not proof
that every affected row was inserted or deleted as entity data. The entity
diff therefore does not synthesize row events from table presence alone.

The initial surface accepts only a pair whose compatible logical schema can be
proven. A schema boundary returns a typed refusal and directs the caller to the
separate schema/baseline contract. Drop/re-add remains two graph type lifetimes
even when the name is reused; no page token or cursor may conflate their opaque
graph identities.

### 4.2 Inserts and updates on one lifetime

Open the table at the exact end version selected by `C`. For the table-version
interval `(begin, end]`, stream rows matching Lance's documented row-version
predicates and partition the physical candidates as:

- insert when `_row_created_at_version > begin`;
- update otherwise when `_row_last_updated_at_version > begin`.

The adapter treats these rows as candidates. For **every** candidate it performs
a bounded parent membership/image probe: parent absence means insert; parent
presence plus a different logical image means update and retains both exact
images; equal user-visible images mean no logical change. This suppresses
physical no-ops and storage-metadata-only movement as well as closing overwrite
and delete/reinsert cases without turning physical row lineage into graph
identity.

Membership/image checks are coalesced into bounded structured exact-ID batches;
the design does not authorize one object-store round trip per candidate or an
ad-hoc string `IN (...)` filter.

The adapter prefers `DatasetDelta::get_upserted_rows()` if its runtime surface
passes the projection, blob, and batch-memory gates in §9. Lance 10's convenience
builder hardcodes wildcard projection and does not expose row/byte batch limits.
If that cannot satisfy OmniGraph's bounds, the adapter uses one thin
`DatasetScanner` over the same public version columns and predicates, with the
required projection and batch ceilings. It must not create a second lineage
algorithm.

Every invocation asserts:

- the handle is pinned to `end`, not current HEAD;
- stable row IDs and both version columns are genuinely active;
- every storage-only/system column is excluded from the public projection;
- every emitted insert/update after-image is taken from this exact end handle;
- every emitted update before-image is taken from the exact parent handle.

If table branch lineage changes, the end version does not advance from the
begin version, or the exact transaction interval contains an operation whose
row-version behavior is not proven, the optimization is unavailable. The
correct fallback is a bounded ordered comparison of complete logical rows at
the exact parent and child snapshots. `Restore`, unknown operations, and a lazy
branch fork therefore cannot disappear from CDC merely because their row
version stamps predate the graph commit.

### 4.3 Deletes

Correctness is an ordered, bounded merge of live logical IDs from the exact
begin and end snapshots. IDs present only at the begin snapshot are deletes;
their edge endpoints and logical before-images are read from that same begin
snapshot.

An optimization may skip this comparison only after inspecting every exact
table transaction in the interval and proving that every operation is a mature,
row-set-preserving shape used by OmniGraph. A `RewriteRows` `Update` proves this
only by carrying a durable OmniGraph provenance marker (`omnigraph.no_by_source_delete`,
stamped on every keyed write, or the `insert_absence` certificate) — the op
shape alone is insufficient because `repair --force` can adopt an external Lance
merge that persists a delete-capable `Update{RewriteRows}`. Missing transaction
files, cleaned version holes, `Overwrite`, `Restore`, an unmarked or
delete-capable `Update`, unknown/new operation variants, and experimental Lance
operations all mean **unknown** and fall back to the exact ID comparison. The
optimization is never authority.

Forbidden delete shortcuts:

- treating Lance's deletion-vector scan as complete;
- parsing a transaction predicate to rediscover keys;
- inferring keys from fragment IDs or row addresses;
- persisting OmniGraph tombstones only to make this reader cheaper.

### 4.4 Bounds and deterministic continuation

The engine implementation is streaming. It does not build a delta-wide
`Vec<EntityChange>` or a delta-wide set of row images before applying page
limits.

Each request has three independent ceilings:

- graph commits examined;
- entity changes returned;
- retained/serialized bytes.

This prevents a sparse filter from scanning unbounded history merely to fill a
row limit. A commit block is kept whole when it fits. A larger commit is split
at a deterministic graph-semantic key composed from entity kind, opaque graph
type identity, logical ID, and operation rank. The continuation is carried only
inside an opaque page token; it is not an entity field. Replaying the same page
token against the same retained cut returns the same ordered events.

The total event order inside a block is
`(entity_kind, graph_type_id, id, operation_rank)`. Operation rank is frozen as
`INSERT = 0`, `UPDATE = 1`, `DELETE = 2` for page-token v1. Physical table or
incarnation identity may locate data internally but is not part of the public
ordering contract or continuation payload.

Raw HTTP may return `next_page_token`; the CLI consumes it automatically and
renders each page before fetching the next one. It retains at most one bounded
page plus one open split-block cause (and one indivisible change while encoding),
not the complete result. Page-level engine/HTTP consumers continue explicitly.
In a feed, intermediate pages carry no advanced durable cursor. The terminal
page returns the cursor after that complete commit, so a caller never
checkpoints a partial block by mistake.

The per-page byte ceiling is a PACKING target — how many small changes share a
page — never a wall a single legal change must fit under. An `Update` serializes
two row images and managed Blobs inline as base64, so one legal committed change
can exceed the ceiling. Such a change is delivered on its own page (forward
progress: it is emitted solo even when it exceeds the remaining budget, and the
cursor advances past it), so no legal committed change is ever un-crossable. The
enumerator never truncates an image or switches to keys-only output. *(Amended
from the original "fails with a typed resource-limit error": that made a legal
managed-Blob update a permanent poison commit no page token or feed cursor could
cross. The resource-limit error is retained only for a zero-capacity request,
which validation already rejects.)*

The implementation must prove the ordering path is bounded. It may use Lance's
ordered scan or a bounded merge, but it may not sort an unbounded graph commit
in memory or depend on unspecified concurrent scan order.

OmniGraph obtains Lance's public scanner plan and executes every ordered scan
with spilling enabled, an explicit 150 MiB memory pool and an explicit 100 GiB
scratch quota in that Lance execution context. OmniGraph creates a fresh
context for each ordered execution instead of using Lance's session cache, so
a quota breach cannot poison a later scan; concurrent scans each own the
envelope. This is deliberately a per-execution bound rather than a
process-global admission controller. The disk manager accounts completed spill
writes, so concurrent in-flight writes can overshoot the quota. If
`LANCE_BYPASS_SPILLING` disables that guarantee, the scan refuses before plan
execution. This bounds resident sort state and gives scratch a fixed quota; it does not make
the operation cheap. The sort remains O(N log N), reads the full projected
table (including embeddings), may consume substantial local scratch, and has
full-input time to first row. Each sorter input is hard-capped at 37.5 MiB so an
approximate scanner batch cannot exceed the pool before it can spill. One row
and one logical change remain indivisible allocations; a row above the cap, or
pool/quota exhaustion, returns a typed error without a partial page. This is
not a general process-OOM guarantee.

## 5. Continuation contracts

### 5.1 Page token

A page token is opaque, versioned transport state for one bounded result. It
binds the exact commit/block, captured cut, graph/branch incarnation, canonical
filter and image contract, ordering version, enforced bounds, and logical
continuation key. It contains no durable consumer position and is not accepted
as a feed cursor.

The token does not expose table aliases/IDs, dataset paths, Lance versions, or
row addresses. Private placement is re-derived after validation. Its encoded
form is capped at 4 KiB. Logical IDs up to 256 UTF-8 bytes are carried exactly,
preserving the ordinary `id > last_id` seek. A longer legal ID is represented
by a canonical at-most-64-byte UTF-8 prefix plus SHA-256. On that exceptional
resume path the immutable commit is rescanned from the prefix until exactly one
matching digest and operation is proven, then enumeration resumes after the
resolved full ID; zero or multiple matches are a typed rejection. This retains
support for already-legal long IDs without an unbounded query parameter or a
new write-time ID limit.

A page token is useful to raw HTTP and page-level engine clients that resume
bounded work explicitly; the CLI auto-fetches it while streaming output.

### 5.2 Durable feed cursor

The wire cursor is opaque and versioned. Its encoding is deliberately not
documented as colon-separated fields. Semantically it binds:

- graph identity (derived from the persisted schema identity domain);
- graph-history incarnation (the first-parent root/genesis commit);
- cursor purpose and traversal direction (`changes/forward` for cursor v1);
- normalized graph branch name and graph branch incarnation;
- canonical filter and logical-image contract digest;
- last completed graph commit;
- cursor format version and corruption checksum.

The cursor is not an authorization token. Every request is authorized normally,
then the cursor scope is validated. Cursors from different graphs, branch
incarnations, filters, or cursor versions fail loudly and are not comparable.

On each poll, the engine captures the branch head as the upper cut. Page tokens
keep that cut even if new commits arrive. Once the cut is reached, the returned
cursor is caught up; the next poll captures a new head and begins after the
last completed commit. A durable cursor never points inside a commit.

The server persists no cursor or consumer offset. Durability belongs to the
caller. Delivery is at least once: retrying the prior cursor may replay the
complete next commit, so consumers apply by `graph_commit_id` idempotently and
persist the terminal cursor with the block. A cursor is not a retention lease:
cleanup may reclaim versions after it is issued.

### 5.3 Starting a feed

The first request chooses one explicit start mode:

- `Now` (default): capture the current head and return a cursor positioned
  after it; no accidental replay of the graph's entire history.
- `AfterCommit(id)`: begin after an exact commit that must lie on the captured
  branch incarnation's first-parent chain.
- `Beginning`: begin before that chain's root, including inherited history for
  a named branch, and fail with a typed gap if the required data is no longer
  retained.

After validating the start, the same coherent branch snapshot supplies the
upper cut. A missing cursor is not an ambiguous alias for `Beginning`.

### 5.4 Exact bootstrap and reset

C3 ships one baseline handshake with the public feed:

```text
capture_change_baseline(branch, feed_scope) -> {
  snapshot_commit_id,
  exact_entity_snapshot,
  resume_cursor
}
```

The coordinator validates the filter/image scope, captures one branch
incarnation and head `H`, exports the data-only entity snapshot pinned to `H`,
and creates a cursor equivalent to `AfterCommit(H)` in that same feed scope.
The payload carries no schema authority; the compatible graph schema is
established separately as required by §10. Concurrent commits after `H` are
picked up on the next poll. The caller durably installs the entity snapshot
before it durably installs the resume cursor. If exact snapshot construction
fails or cleanup removes a participant, the handshake returns no usable
cursor.

This is not today's current-HEAD-only export with a commit ID added afterward;
the export itself is opened at the captured graph commit. The same primitive is
the only supported reset after a retention gap, closing the head-capture/export
race.

## 6. Retention and failure semantics

There is no scalar `oldest_readable_manifest_version()` in this RFC.

Lance cleanup acts independently on physical datasets, may retain tagged or
branched versions, may leave version holes, and OmniGraph cleanup records
per-table failures while allowing other tables to converge. A graph commit is
readable only when every exact table endpoint needed for its transition can be
opened. That is a property of a concrete first-parent edge, not a comparison
against one numeric floor.

Before deriving an edge, the feed verifies the exact required begin/end table
versions. Failures are translated into graph-level typed outcomes:

- `HistoricalDataReclaimed { graph_commit_id, type: { id, name } }` for direct
  time travel to a graph snapshot whose required type lifetime is gone;
- `ChangeFeedGap { cursor, first_unreadable_commit_id }` when
  a feed cannot continue contiguously.

The public error names graph concepts. Exact physical paths and table versions
may appear in operator diagnostics/logs, not in the public CDC contract.

The recovery action is §5.4's exact baseline handshake, not a suggested commit
ID that can race before export. Computing the oldest contiguous resumable suffix
requires walking and validating real participant pins; if a later
implementation exposes that answer, it must cache and cost-test the derivation
rather than guessing from HEAD arithmetic or table minima.

A page is atomic. If an endpoint becomes unreadable while constructing it, the
request returns the typed gap and no page token or cursor advancement; the
caller retries from its previously durable cursor or deliberately resets from
a snapshot. The engine streams scans into one bounded page buffer, but a
transport does not publish that page or either continuation until construction
succeeds.

`commit list` continues to list durable lineage even when old table data is no
longer readable. This RFC does not add `--mark-readable`: determining that for
every historical commit is a history walk, not a cheap annotation.

## 7. Time semantics

Exact time travel by graph commit ID or graph snapshot target remains the
authoritative contract. Physical manifest/table versions stay private.

This RFC does **not** add `--at-time` in its core phases. The former proposal
used `GraphCommit.created_at`, called the result committed time, and promised a
binary search. All three parts were wrong:

- `created_at` is intent/authorship time, minted before effects and recovery;
- Lance's `__manifest` version timestamp is a better publication-time witness
  and can be read with `read_version_transaction(version)`;
- neither timestamp is guaranteed monotonic, and `Dataset::versions()` reads
  every retained manifest. Lance's own date-range delta resolver performs a
  full scan.

A later publication-time slice may expose `published_at` as derived metadata
and define a deterministic wall-clock selection rule. It must first measure the
cold history cost and state explicitly that writer-clock timestamps are not a
linearizable real-time oracle. It may not introduce a binary search without a
proven monotonic index.

## 8. Graph diff and the existing net diff

### 8.1 What the commit diff and the feed left open

The commit diff and the feed answer what one commit changed and what a branch's
first-parent history changed, commit by commit. Before D1–D3, two questions had
no public answer:

- **Reviewing a branch.** Branches exist so that a change can be inspected
  before it merges, but no surface reports what a branch changed since it left
  its target. A caller can find the fork commit by comparing two `commit list`
  outputs and poll the branch's feed after it. That result is per commit, not
  net, and once the target has been merged into the branch, the merge commit's
  block carries the target's changes. The merge base that branch merge
  computes is not exposed.
- **Comparing two points.** "What changed on main this week" or "how does this
  snapshot differ from that one" needs a net comparison of two endpoints.
  `diff_between` and `diff_commits` compute one, but only for embedded Rust
  callers and in the table-shaped `ChangeSet`. Their same-lineage path
  classifies every row whose `_row_last_updated_at_version` falls in the
  interval as an update without comparing images, so a rewrite with equal
  values is reported as an update. That path runs only on linear table
  intervals, which a graph holds only in history written before detached-only
  tables.

`branch merge --as-commit` followed by `commit changes <proposal>` reports the
exact changes a merge would publish, because commit resolution resolves a
proposal before the first-parent diff. It is a write, though: it needs merge
rights on the target and records a durable proposal. It is also short-lived by
design: once any commit moves the target's head, the proposal expires, and
reads of it, `commit changes` included, refuse until it is dropped.

### 8.2 Contract

A graph diff compares two **read targets**. A read target is a branch name,
meaning its head at capture, or a graph commit id: a published commit, an
unpublished proposal, or an unattached snapshot. Both endpoints are resolved to
exact graph commits once, at the first request. The response names them and
continuation reuses them, so a branch that moves between pages does not change
the result. A string that names both a live branch and a resolvable commit is
refused with a typed ambiguity error, never resolved by precedence. Most commit
ids have the form `hb1.<block>.<slot>.<nonce>`, but the genesis commit and
commits from before history blocks have bare ULID ids, and a bare ULID is a
legal branch name.

There are two forms:

- **Two-point:** `from` and `to` are read targets, and the diff is the net
  transition from `from`'s state to `to`'s state.
- **Branch:** a source branch and a target branch, `main` by default. `from` is
  their merge base, computed by the rule branch merge uses, and `to` is the
  source head; both are captured from one coherent view. The result is what the
  source changed since it left the target, and changes the target made after
  the base do not appear. A source with no commits past the base yields an
  empty result.

Semantics are §4's definition applied to the two endpoints: absent or present
decides insert and delete, a typed image comparison decides update, and equal
images are no change. Intermediate history is never folded. An update that was
later reverted produces nothing, and a delete followed by a reinsert is an
update when the images differ and nothing when they are equal. Type lifetimes
pair by stable identity (§4.1), and the same schema gate applies: a paired
lifetime whose user schema differs, or a non-empty lifetime present on one side
only, refuses with `schema_boundary` until C6 defines how to cross it.

Changes use the §3.1 entity shape and §4.4 order, with no cause: a range
collapsed across commits has no single honest actor or commit. The response
carries the resolved `from` and `to` commit ids and, for the branch form,
`base`. A page token of a new `diff-page` kind binds the graph identity, a
digest of the request's sides (their form and spelled names, never a raw
branch name), both resolved endpoints, the filter digest and the position; it
is never accepted as a feed cursor or a commit page token. Filters are the §3.3 kind, type and operation filters. An
unreadable endpoint maps to the §6 typed outcomes.

Authorization of the two-point form is `read` on the branch each endpoint
resolves to. A commit endpoint authorizes against its authored branch, or
against the recorded target of a proposal or snapshot. The two-point route
classifies a side before it authorizes it, so a forbidden side is reported
exactly as a side that names nothing (`404`), as the commit diff does. The
engine authorizes the sides in order, each as soon as it is classified and
before the next side is looked at or a snapshot opens, so what the other side
names cannot reveal whether a forbidden side exists. A commit whose writing
branch is gone is no longer readable and is reported the same way. The
branch form and the merge base require `read` on both named branches, source
and target, on every request, a continuation included, before they read
lineage. Their endpoints are the base and the source head, which can both be
readable while the target is not, and the base and the result would then
reveal whether the target has incorporated the source. They name their
branches outright, so a denial is a `403`.

Cost: a type lifetime whose `to` pin is one proving transaction past its `from`
pin may use the §14 candidate pruning. Every other changed lifetime takes the
exact ordered comparison, whose cost grows with the size of that type's table
rather than with the number of changes. Lifetimes whose pins are equal at both
endpoints are skipped, so a branch diff compares only the types the branch
wrote. The user documentation states this cost before the surface ships.

### 8.3 Relationship to the commit diff and the feed

The commit diff stays. It is the cause-carrying block for one commit and the
unit the feed delivers. A graph diff from a commit's first parent to that
commit returns the same changes without the cause; that equality is a
conformance test, not a second definition.

The graph diff does not derive a range by folding feed blocks. It compares
endpoint membership and images directly, which stays correct when intermediate
history has been reclaimed while both endpoints remain readable, and it is
often the cheaper reconciliation path. The commit diff, the feed and the graph
diff share type-lifetime interval construction, canonical image comparison and
one conformance suite; they do not grow separate definitions of insert, update
or delete.

### 8.4 Merge base and merge preview

`branch merge-base` reports the commit a merge of the source into the target
would classify against, by the rule the
[merge guide](../user/branching/merge.md) documents. It reads lineage only, and
like the branch diff it requires `read` on both branches (§8.2).

When the base lies on the source's first-parent chain, as it does for a source
that has never merged the target in, a caller can replay the source's commits
since the base through the feed with `--start after:<base>`. A merge commit in
that range still carries the changes it imported in its block (§3.2), so the
replay is the source's history, not only its own edits. A base off that chain
is refused as a start (§5.3). For example, after the target is merged into a
source that had diverged from it, the base is the target commit that merge
imported, which the source's first-parent chain does not hold; a later merge
of the source into the target and back can bring the base onto the chain
again. The feed does not walk second parents, because that would change its
replay contract; `branch diff` reports the net change from any base.

`branch merge --dry-run` runs the merge's base resolution, three-way
classification and constraint validation and stops. It reports the outcome
(`already_up_to_date`, `fast_forward` or `merged`), or fails with the merge's
own structured conflict list. It reports no change counts: a merge that adopts
a table's pointer computes no row delta for it, so counts would need a second
diff, and `branch diff` already answers what changes. It is a read:

- it requires `read` on both branches, not merge rights;
- it captures its inputs as an ordinary read snapshot, without merge-input
  tags, so a cleanup that reclaims an input mid-run yields the typed gap;
- it stages only to process-local scratch and commits and publishes nothing.

Its outcome and conflict list must equal a real merge's on the same captured
inputs. A real merge already validates before its first detached commit, so
the dry run is that prefix without the input tags. The exact result a merge
would publish remains `--as-commit` followed by `commit changes`; the dry run
answers whether the merge would succeed, without a write.

### 8.5 Surfaces

Each surface is a GQ branch statement, a control read in the sense of
[ADR 0055](../adr/0055-gq-branch-statements.md): it enters through `POST /query` and
`omnigraph query`, standing alone in its file, and `POST /mutate` refuses it
as a read. The CLI verbs and HTTP routes wrap the same engine call, under the
same authorization and errors.

| GQ statement | CLI | HTTP | Answers |
|---|---|---|---|
| `branch diff <from> to <to>` | `diff --from <REV> --to <REV>` | `GET /graphs/{id}/diff?from=&to=` | Net changes between two read targets |
| `branch diff <source> [into <target>]` | `branch diff <SOURCE> [--into <TARGET>]` | `GET /graphs/{id}/branches/diff?source=&target=` | What the source changed since its merge base with the target |
| `branch merge-base <source> [into <target>]` | `branch merge-base <SOURCE> [--into <TARGET>]` | `GET /graphs/{id}/branches/merge-base?source=&target=` | The merge base commit |
| `branch merge <source> [into <target>] dry run` | `branch merge <SOURCE> --dry-run` | `POST /graphs/{id}/branches/merge` with `dry_run: true` | Merge outcome or conflicts, without a write |
| none | `commit changes <ID>`, unchanged | `GET /graphs/{id}/commits/{commit_id}/changes`, unchanged | One commit's changes with its cause |

A side is a branch name or a quoted commit id. A `branch diff` statement takes
`after page "<token>"` and `limit <n>`, in that order. `dry run` is a clause
like `as commit`: a bare `dry run` after the names is the clause, so a branch
named `dry` is quoted. The CLI and HTTP diff surfaces also take the `--kind`,
`--type` and `--op` filters; the statements take none yet.

A statement answers a `ReadOutput` with no target and no graph commit:

- `branch diff`: one row per change in the §4.4 order, columns `kind`, `type`,
  `id`, `op`, `before` and `after`, the HTTP change shape with the type named
  by its name. The opaque type id, unique per graph, stays on the HTTP routes,
  where it lets a consumer follow a type across a rename. The compared commits
  (`from_commit_id`, `to_commit_id`, `base_commit_id` for the branch form) and
  the continuation token (`next_page_token`) travel in an optional `page`
  object on `ReadOutput`, the shape RFC 0056
  ([#670](https://github.com/ModernRelay/omnigraph/pull/670)) proposes for
  paged change reads.
- `branch merge-base`: one row, `source`, `target`, `source_commit_id`,
  `target_commit_id` and `merge_base_commit_id`.
- `branch merge … dry run`: one row, `source`, `target` and `outcome`; a
  conflict is the 409 a merge answers.

### 8.6 Retiring the table-shaped diff

`diff_between` and `diff_commits` became one engine call,
`Omnigraph::diff_page`, which returns pages of the §3.1 entity shape and which
the CLI and server use. The table-shaped `ChangeSet`, `EntityChange`,
`ChangeStats`, `ChangeFilter` and `ChangeOp`, the stamp path with its update
rule, and the adjacency classifier only `diff_commits` read are removed; the
DST harness and the engine tests moved to the graph diff. The planner's `SnapshotDiff` operation already models this pair;
its registry routes no diff until an integration lands with differential
evidence, so routing D1 through it is an implementation choice that needs that
evidence.

## 9. Evidence gates

Implementation cannot move a phase to accepted without the matching evidence.
Extend existing owners before adding a new test silo: `changes.rs`,
`point_in_time.rs`, `lineage_projection.rs`, `maintenance.rs`, and
`lance_surface_guards.rs`.

### L0 — pinned Lance surface

- Exact-end regression: a row updated in v2 and again in v3 is present with its
  v2 value when the delta is run on a v2 handle, and is not trusted when run on
  a v3 handle for `(v1, v2]`.
- Stable-row-ID/version-column guard on every OmniGraph-created table.
- `DatasetDelta` batch-row, batch-byte, blob, and system/storage-only-column
  observations. If bounds cannot be enforced, select the bounded scanner
  adapter before C1.
- Exact insert after-images, update before/after images, and delete
  before-images, including nested values, blobs, edge endpoints, null versus
  valid empty, and exclusion of exact reserved system fields without hiding a
  legal `_row*` user property.
- Overwrite with an existing logical `id`, delete/reinsert, restore, and a
  later update prove graph membership/image comparison—not physical
  `_row_created_at_version` alone—selects the logical operation.
- Delete guards covering deletion vectors, whole-fragment delete, update,
  merge-delete, compaction, and missing transaction files.
- A source-walk or exhaustive match makes new Lance `Operation` variants fall
  back to exact ID comparison until reviewed.
- A `RewriteRows` `Update` prunes only with a durable OmniGraph provenance proof
  (`omnigraph.no_by_source_delete` marker or `insert_absence`); a marker-less
  `Update` (an external delete-capable merge adopted via `repair --force`) falls
  back. The write path stamps the marker at the one keyed merge chokepoint and it
  survives commit → `list_transactions`.

### G0 — graph semantics

- Interleaved main/named-branch history follows one branch incarnation's
  first-parent chain.
- Merge output is exactly first-parent-relative and carries the merged parent.
- Type/property rename and drop/re-add are schema operations, not synthetic
  entity updates/deletes/inserts. An unprovable schema boundary is a typed
  refusal and cannot collide graph type identities.
- Physical-only commits emit empty blocks and still advance the cursor.
- Bounded graph NDJSON, ordinary mutation/load, branch merge, physical
  maintenance, and recovery-completed publication share the block model within
  a proven compatible schema.

### P0 — cursor and pagination

- Page-token/cursor cross-use and scope mismatches are typed refusals. A finite
  commit diff never returns or accepts a feed cursor.
- Cursor graph/branch-incarnation/filter/version mismatches are typed refusals.
- Cursor lineage/genesis mismatch is refused even when a rebuilt graph reuses a
  schema identity domain or main branch name.
- `Now`, `AfterCommit`, and `Beginning` have exact named-branch inheritance and
  reclaimed-history behavior.
- Baseline capture concurrent with a new commit exports exactly captured `H`
  and the returned cursor later yields `H + 1`; a failed export yields no usable
  cursor.
- New commits arriving between pages do not enter the captured cut.
- Oversized single commits split and replay exactly under row, byte, and
  commits-scanned ceilings.
- CLI auto-pagination emits each bounded page before fetching the next; raw
  HTTP and page-level engine clients continue explicitly. The feed exposes no
  advanced durable cursor before the terminal page.
- Sparse filters stop at the commits-scanned bound.
- Reopen and another process can resume from the caller's cursor with no server
  state.
- DTO/OpenAPI tests reject `table_key`, table/incarnation IDs, physical
  versions, row addresses, `part`, `commit_complete`, and caller byte limits in
  the graph entity contract.

### R0 — retention

- Cleanup one participant past a required version while retaining others:
  exact `ChangeFeedGap`, no partial page, and successful reset only through the
  exact snapshot+cursor baseline handshake.
- Tagged/branched holes and per-table cleanup failure do not produce a false
  global watermark.
- Direct snapshot access maps reclaimed participant versions to
  `HistoricalDataReclaimed` rather than leaking a raw Lance error.

### D0 — graph diff

Owners: engine `integration/changes.rs` and `integration/merge_truth_table.rs`;
server `integration/data_routes.rs` and `integration/openapi.rs`; CLI
`integration/parity_matrix.rs`.

- Conformance: for every commit in the G0 fixtures, the graph diff from its
  first parent equals `commit changes` for it, without the cause.
- Net semantics: an update later reverted yields nothing; a delete and
  reinsert yields one update when the images differ and nothing when they are
  equal; a range whose intermediate history was reclaimed succeeds while both
  endpoints are readable.
- A same-value rewrite across a linear interval of pre-detached history
  reports no change, proving the stamp path's update rule is gone.
- Branch form: the result excludes target commits after the base; the
  reported base is the one branch merge classifies against, because one
  function computes both; after the target was merged into the source, only
  the source's own net changes since the newest base appear.
- Merge base and the feed: when the target was merged into a diverged source,
  the base is off the source's first-parent chain and the source's feed
  refuses `after:<base>` with `ChangeCursorRejected`, while the branch diff
  still reports the source's net change. Owner: the existing merge-and-feed
  test in `integration/changes.rs`.
- Endpoints: a branch, a published commit, a proposal and an unattached
  snapshot all resolve; a string naming both a branch and a commit is refused;
  pages after a concurrent commit on either branch still answer for the pinned
  endpoints.
- `commit changes` on a proposal returns the changes its merge would publish,
  and refuses once the target's head has moved. Both were checked by hand on
  2026-10-12 (§15); no test covers them yet.
- Dry run: outcome and conflict list equal the real merge's on the merge
  truth-table rows; no `__manifest` version, merge-input tag or table version
  is written; an actor with `read` alone can run it and still cannot merge.
- Authorization and not-found parity with the commit diff; the vocabulary
  gates cover the new DTOs; the parity matrix covers local and remote runs.
- Branch-form authorization: an actor who can read the base and the source but
  not the target is refused the branch diff, on its first page and on a
  continuation, and the merge base.

### Cost evidence

C0 pins adjacent first-parent classification as a pure comparison against the
already-loaded child's persisted parent pointer. Its direct/reversed/arbitrary/
merge matrix is the structural proof: the classifier performs no I/O, history
walk, or allocation proportional to lineage depth, so the storage I/O harness
has no meaningful curve to record for it.

Before C3 exposes a public feed, use `helpers::cost` and realistic history depth
to record separate curves for:

- an unchanged warm caught-up poll through the existing freshness probe;
- refresh after one new commit, including the known current
  `__manifest` full-fold/history term rather than mislabeling it flat;
- page navigation at increasing backlog depth;
- exact-end insert/update enumeration against increasing table size and
  changed-row count;
- parent membership/image probes;
- the no-delete proof for explicitly allowed complete transaction intervals;
- the delete/full-row fallback against increasing table size.

These are measurements, not pre-declared flatness results. Any flat claim lands
only for the dimensions the instrument proves. The acceptance constraint is
that this RFC adds no O(history log history) binary-lifting state to normal
open, refresh, or existing adjacent `diff_commits`, and that every non-flat
term is documented before its public surface ships.

## 10. Explicit exclusions and future work

### 10.1 Graph-schema replay

Entity-data diff and graph-schema diff are separate public contracts. The
entity surface emits no type/property/constraint/annotation operations and does
not turn table add/drop/rewrite into synthetic entity changes. It therefore
cannot recreate an empty graph by itself.

Historical decoding is a different concern. To return an old entity image
honestly, the engine must interpret that snapshot with its matching logical and
physical schema rather than today's catalog. That is internal correctness
machinery: the result contains the graph entity image, not a schema object,
schema version, table field ID, or user-selectable decoder mode.

Since storage format 14, lineage retains the schema each commit was written
under (§2). The commit diff, the feed and the graph diff nevertheless cross only
snapshot pairs whose paired lifetimes share one user schema; a schema boundary
returns a typed refusal. It is not guessed from table layout and does not
silently fall back to the current schema. The cost is real: adding one nullable
property to a populated type refuses that commit's diff and stops every feed
at it, so each such schema apply forces every consumer to take a new baseline.

C6 crosses a boundary by decoding each endpoint under its own archived schema.
Its first step covers additive changes. An added nullable property compares as
null on the side that lacks it, so the apply itself emits no entity changes; an
added type is an empty lifetime, which already passes. The block then carries
one schema record naming the commit's schema identity and content hash. C6 must
still decide:

- the schema record's encoding, and how a consumer opts in through its cursor
  and page-token scope, so that an older consumer never skips one silently;
- image rules for property and type renames and drops and for enum or
  nullability changes, each of which keeps refusing until it has one;
- bootstrap for a consumer starting from an empty store, including whether a
  baseline carries the schema content;
- retention of archived schema content relative to `cleanup`.

It must not infer graph identity from Lance field IDs or physical column names.
Until C6 lands, the entity feed is replayable only within one graph schema
established out of band.

### 10.2 Other exclusions

- **Delete tombstones:** not needed for retained-history entity CDC; adding
  them changes every write path and the storage format.
- **Push delivery:** poll + cursor is the contract. SSE or another transport
  may wrap it later without changing semantics.
- **Branch lifecycle events:** branch create/delete are control-plane events,
  not graph content commits.
- **Retention pins/checkpoints:** RFC 0025's domain.
- **Cross-rebuild history:** export/import rebuild preserves logical graph data,
  not the old storage strand's commit feed.
- **History-flat arbitrary catch-up:** requires measured substrate support; no
  speculative index or shadow log is authorized here.

## 11. Format and compatibility audit

The C0–C4, C6 and D1–D3 read surfaces persist nothing and therefore require no
internal-schema or recovery-schema bump:

- lineage and table pins already exist;
- graph type identity already exists in accepted SchemaIR and is projected
  opaquely rather than persisted again;
- runtime path/cursor indexes are derived and rebuildable;
- page tokens and cursors are caller-owned wire values;
- typed errors and new read APIs are additive.

One write-path addition accompanies the candidate-pruning optimization and is
audited here as §11 requires for any persisted operation summary: every
**general keyed MergeInsert update** stamps the advisory
`omnigraph.no_by_source_delete=v1` Lance transaction property (proven strict
inserts carry the `insert_absence` certificate instead — a separate,
pre-existing property). The conclusion stands — **no format bump** — because
the marker is read-advisory in every direction: a missing marker only forces
the exact-merge fallback, never a correctness change, so pre-marker history and
foreign transactions degrade to the authority path; older binaries ignore
unknown transaction properties; and neither recovery nor publication consults
it. It is an optimization-eligibility proof carried inside Lance's existing
transaction-property surface, not a stored watermark, feed offset, or
tombstone.

Opaque page tokens and cursors have separate wire versions and decoders. An
unsupported version or cross-use is a typed error, not best-effort decoding.

C6 reads the per-commit schema content that the
[schema contract in the manifest](2026-09-30-schema-contract-in-manifest.md)
already persists; the graph diff's page token is a caller-owned wire value, and
the merge dry run writes nothing. Any implementation that proposes a stored
watermark, feed offset, a NON-advisory operation summary, delete tombstone, or
schema-history authority beyond that archived content changes this conclusion
and must return to this RFC's format audit before landing.

## 12. Phasing

| Phase | Ships | Safe stop |
|---|---|---|
| C0 — foundation correction | Graph type-lifetime pairing with deterministic graph-semantic ordering; O(1) adjacent first-parent validation; Lance surface guards; remove speculative binary lifting | No new public API or persisted state; physical placement remains private |
| C1 — private enumerator | Internal graph commit blocks with exact logical images, exact-end insert/update adapter, complete delete fallback, bounded page positions, typed gaps, and schema-compatibility refusal | Engine-only correctness before wire commitment |
| C2 — finite commit entity diff | Graph-vocabulary DTO, exact commit-vs-first-parent diff, bounded next-page token, page-level engine/HTTP APIs, bounded streaming CLI auto-pagination, HTTP/OpenAPI, authorization, docs, and parity tests | Useful audit/inspection surface without a durable feed protocol |
| C3 — public entity feed | First-parent feed cursor plus exact snapshot/cursor baseline and at-least-once consumer contract | Useful caller-owned feed within a proven compatible schema |
| C4 — entity history | Newest-first history derived from the same per-commit enumerator, with separate backward continuation domains | Investigation surface; no new storage authority |
| C5 — publication time, optional | Derived `published_at` and possibly a measured as-of-time selector | Lands only after its semantics and cold-history cost pass §7 |
| C6 — schema boundary crossing | Decode each endpoint under its archived schema; cross additive changes with one schema record per block and no synthetic entity changes; other schema changes keep refusing until §10.1's decisions are made | No new persisted authority; consumers opt in through cursor and page-token scope |
| D1 — two-point graph diff | `diff --from --to` and `GET /diff` over one engine call in the §3.1 shape; ambiguity refusal; `diff-page` token; retirement of the table-shaped `ChangeSet` | Net comparison of any two read targets |
| D2 — branch review | `branch merge-base` and `branch diff`, with base and source head captured together | Branches reviewable without a write |
| D3 — merge dry run | Read-only base resolution, classification and validation reporting the outcome or the conflicts | Merge feasibility without merge rights |

C0 deliberately does **not** add a second coordinator or an O(history log
history) ancestry index. `CommitGraph` already holds the warm lineage
projection; the feed may add at most the minimal first-parent navigation view
whose cost is justified by C1.

## 13. Resolved decisions

1. Public vocabulary: graph commit, node/edge type, opaque graph type identity,
   logical entity ID, endpoints, and logical values—not table/dataset machinery.
2. Merge default: first parent only.
3. Cause placement: once per block.
4. Commit time field in v1: `authored_at`; no false `committed_at` label.
5. Continuation: a page token continues one bounded result; a separate opaque
   caller-owned cursor resumes only the durable feed after a complete commit.
6. Delete authority: exact begin/end logical-ID comparison; transaction history
   may only prove that comparison unnecessary.
7. Retention: validate concrete participant versions; no scalar watermark.
8. Net diff: a public graph diff over two read targets in the §3.1 shape,
   without a cause; the table-shaped `ChangeSet` retires (§8).
9. Row images: insert after, update before and after, delete before; edge
   endpoints follow each image.
10. Entity-data and graph-schema diffs are separate. Historical schema decoding
    is private correctness machinery, not a public schema-history mode.
11. Reset: one exact entity-data snapshot and its `AfterCommit` cursor are
    captured together; a bare head ID is not a safe bootstrap.
12. Format: no bump for the entity feed; revisit before persisting any new
    history authority.
13. Branch review compares the merge base with the source head; changes the
    target made after the base are excluded.
14. A read target string that names both a branch and a commit is refused,
    never resolved by precedence.
15. The commit diff remains the cause-carrying unit; the graph diff never
    carries a cause.
16. Merge preview without a write is a dry run that persists nothing; the
    exact publishable result remains a `--as-commit` proposal.

---

## 14. Implementation amendment (2026-08-15)

C0 through C3 shipped on the surveyed contract. Details frozen by the
implementation, recorded here so later phases inherit them:

- **Candidate pruning shipped (§4.2/§4.3).** The exact ordered merge remains the
  authority path. The optimized contract is deliberately narrower: only one
  **adjacent** Lance version (`end == begin + 1`) can prune. Classification reads
  the already-open child's one transaction, requires its `read_version` to name
  the pinned parent exactly, and accepts only `Append` or a `RewriteRows` merge
  `Update` (an exhaustive, wildcard-free `Operation` match, so a new Lance
  variant compile-errors into review). A wider graph-visible interval falls back
  **before any transaction read**; stateless page-size-one resumes therefore
  never replay a 1,024-version history walk.

  The accepted plan is derived from the transaction footprint, not a full
  manifest diff and not a secondary index. Lance manifests store fragments in
  id order, fragment ids never recycle, and Append/Update assigns new fragments
  consecutively above the parent high-water mark. The implementation
  binary-searches the child for that suffix, verifies its count, consecutive ids,
  and resulting high-water mark against the transaction, then binary-searches
  the parent for the Update's `removed_fragment_ids` and `updated_fragments`.
  Candidate rows are the new child fragments filtered by
  `_row_last_updated_at_version ∈ (begin, end]`; before-images come from an
  id-ordered scan of only those transaction-touched parent fragments. The two
  streams merge one row at a time through the same typed
  `rows_equal`/`emitted_image` machinery. There is no `id IN` probe and no BTREE
  coverage precondition, so absent and partially covered indexes have the same
  execution shape. Metadata planning costs
  `O(log F + T log F)` for `F` manifest fragments and `T` touched parent/new
  fragments; data work is bounded by the new fragments plus rows in touched
  parent fragments, not total dataset extent. This is the precise shipped claim
  (not unconditional `O(delta)` for an arbitrarily large touched fragment).

  A `RewriteRows` `Update` is trusted as delete-free only with a **durable
  per-transaction provenance proof** — the `omnigraph.no_by_source_delete`
  marker every general keyed MergeInsert update stamps
  (`table_store::stamp_no_by_source_delete` at the one keyed merge chokepoint),
  or the ADR 0023 `insert_absence` certificate carried by proven strict inserts.
  The op shape plus D2 and the retained `forbidden_apis.rs` source guard
  (`no_delete_capable_merge_arm_in_engine_source`, now defense-in-depth) prove
  only that current engine code builds no by-source-delete arm; they cannot
  authenticate a persisted `Update` adopted through `repair --force --confirm`.
  An Update carrying neither proof therefore falls back, as does any removing,
  unknown, non-adjacent, missing-transaction, identity, or branch mismatch.
  Pruning additionally requires every new child fragment's
  `_row_last_updated_at_version` sequence to be inline, decodable, and exactly
  `physical_rows` long; pinned Lance 10 otherwise silently supplies version 1,
  which could hide a real update for `begin > 1`.

  Candidate scans derive their row target from the remaining page rows plus one
  continuation sentinel and their byte target from the remaining page bytes.
  `OrderedRows` retains one scanner batch and prepares only the current row; the
  former 8,192-`RawRow` queue, cloned id vector, parent HashMap, and queued Emits
  are gone. An exhausted page consumes one sentinel to prove continuation but
  does not materialize its JSON or Blob payload. `changes_cost.rs` pins all of
  these terms: absent and stale-index extent curves remain flat in data reads;
  fragment-metadata steps stay logarithmic; adjacent intervals read exactly one
  transaction; a forced-repair graph commit adopting two raw logical updates
  resumes across two size-one pages with zero candidate transaction reads on
  both; and each of two stateless size-one pages over a 2,048-row Blob delta
  examines exactly two candidates with row target 2 and the caller's byte target
  while materializing only the emitted image (the sentinel performs no JSON or
  Blob payload work).
  The exact-merge fallback retains a companion growing extent tripwire.
- **Typed structural equality** uses Arrow logical equality on one-row
  slices for non-Blob user columns and physical descriptor identity with an
  exact payload tie-break for Blob columns. Float comparison is bitwise.
  Managed Blob descriptor fields (`position`/`size`/`blob_id`) are resolved by
  Lance RELATIVE to the owning data file, so the identity is qualified with that
  data file's **immutable path** — the globally-unique v4 UUID Lance mints for
  every data file, resolved I/O-free from the row's fragment via the Blob
  column's field id. A fragment id is NOT a sufficient qualifier: it resets to 0
  on Overwrite and is branch-local, so a same-length Blob-only update after
  compaction, an Overwrite, or on a different branch could reuse a colliding
  fragment id plus local descriptor coordinates and be misread as unchanged —
  silently dropped from the diff and feed. A data-file path never repeats
  (compaction, Overwrite, and per-branch writes each mint a new UUID), so one
  comparator is correct for same-lineage, cross-branch, and post-Overwrite pairs
  with no scope hint. External references resolve by URI independently of
  placement, so their identity stays source-independent. The same comparator is
  the merge classifier's row equality, so the CDC diff/feed and three-way merge
  cannot drift (a display-string signature was not injective for nested Arrow
  values — `["a, b"]` and `["a","b"]` rendered identically and a real change was
  dropped).
- **Strict schema gate:** paired lifetimes must share one user-schema
  fingerprint (name-keyed Arrow type + nullability + stable property marker +
  Blob marker; the five reserved Lance virtual columns excluded); a non-empty
  added or removed lifetime refuses the commit; empty ones emit nothing. The
  gate ignores the request filter — a boundary is a property of the commit
  pair. The gate runs over ALL changed intervals before any emission, on
  every page.
- **Continuations:** three payload kinds (commit page token, feed cursor,
  feed page token) share one checksummed opaque envelope with kind and
  version tags; every cross-use, corruption, scope, witness, or digest
  mismatch is one typed rejection surfaced as a stable-prefix 400. The commit
  page token also binds the filter digest. The feed cursor binds the hashed
  graph identity domain, the first-parent genesis, `changes/forward`, the
  fixed-size digest of the normalized branch scope plus its Lance-native
  incarnation witness (main uses a fixed witness), the filter digest, and the
  last complete commit. In-commit
  continuation positions are keyed by the PUBLISHED opaque type identity —
  the same key that orders emission — so a token's decodable payload carries
  no numeric table or incarnation component (the appended SHA-256 is
  integrity, not encryption), honoring §4.4's payload exclusion literally.
- **Continuations bind position, not page bounds.** §5.1 lists "enforced
  bounds" among a page token's bindings; v1 deliberately deviates: tokens
  bind identity, scope, and position, while row limits stay per-request
  (server-clamped) and byte ceilings stay server-owned. Replaying one token
  is therefore position-stable — the continuation resumes at exactly the same
  event — but not page-size-stable. Binding bounds would reject legitimate
  client reconfiguration (a smaller limit on retry after a timeout, an SDK
  default change) without any correctness gain, since resume position is
  limit-independent.
- **Feed stop rules:** a mid-block page carries only a page token and its
  block rides partially with its cause; a boundary page carries the cursor
  plus a `caught_up` flag; an unreadable or boundary-refused commit surfaces
  its typed error only as the FIRST commit of a poll, otherwise the page ends
  atomically at the previous boundary and the next poll surfaces it. Commits
  examined per poll are bounded (128 default / 512 ceiling, server-owned).
- **Baseline framing:** the served handshake streams over the bounded export
  transport and appends exactly one terminal `{"baseline": …}` NDJSON record,
  sent only after every snapshot record succeeded. The snapshot honors kind
  and type-name scope; `op` binds only the cursor. Baselines require the
  `export` policy action; the diff and feed require `read`, with the commit
  diff authorizing against the commit's authored branch because it returns
  row images.
- **Strict wire hygiene:** the change routes reject unknown query parameters
  outright, and two vocabulary gates (response-walk and OpenAPI-walk) keep
  physical storage vocabulary structurally absent from the contract.
- **Known dependency for retention semantics:** historical snapshots resolve
  by checking out `__manifest` at the commit's manifest version, so retained
  manifest version history is a readability participant alongside table
  versions. Bringing internal tables into `cleanup` must account for this
  before reclaiming manifest versions.
- **Review-round hardening (shipped).** A conformance review surfaced further
  correctness, security, and cost issues, now fixed on the change surfaces: a
  cross-branch net diff byte-compares managed-Blob columns (branch-local
  fragment ids no longer alias different bytes as equal); the feed re-proves each
  reopened commit's branch incarnation (a delete/recreate mid-poll can no longer
  emit a replacement branch's rows under the captured commit's label); a legal
  committed change is delivered on its own page rather than poisoning the feed
  (the §4.4 amendment above); a direct commit diff returns 404 for a
  known-but-forbidden commit (no commit-existence oracle); change-route errors
  are projected to graph vocabulary (no physical path / table-key leak); a bare
  object miss is no longer misclassified as reclaimed history; a caught-up
  same-branch poll reuses the warm coordinator (no per-poll O(history) manifest
  fold); the finite commit-diff gap carries no feed cursor; and `--as` is
  rejected on the read commands. A cross-branch schema-fingerprint gate is added
  as defense-in-depth for a future branch-scoped-schema-evolution capability
  (unreachable today, since schema apply requires a graph with only main).
  **Owned acceptance gates closed:** ordered scans now use Lance's public plan
  executor with explicit spill memory/scratch ceilings and a forced-spill
  regression; CLI auto-pagination renders each bounded page before fetching the
  next; and page tokens use a fixed ceiling plus the exact-or-prefix/digest
  logical position described in §5.1. The remaining O(N log N) full-scan cost,
  local spill I/O, and approximate decoded-batch size are explicit operational
  costs, not unbounded resident-state gaps.
- **§4.4 boundedness obligation discharged.** The enumerator streams the merge
  and applies page limits before building any delta-wide `Vec`. Its two
  `order_by` inputs still plan as single-partition `SortExec`s on pinned Lance
  10.0.0, but OmniGraph does not call the default unbounded scanner executor:
  it executes the public plan with spilling enabled, a 150 MiB `FairSpillPool`
  and a 100 GiB `DiskManager` quota in a fresh Lance execution context.
  Concurrent scans each own the envelope, and in-flight spill writes can
  overshoot the quota; neither value is claimed as a process-global ceiling. An ambient
  `LANCE_BYPASS_SPILLING` causes a refusal instead of silently weakening the
  contract. This one chokepoint also bounds branch merge, finite diff, and
  export, which share the ordered scan. See
  [the merge implementation guide](../dev/merge.md) for the current source-level
  design and retained caveats.
- **Second review round (shipped).** A second independent review found three
  correctness gaps and four polish items, now fixed:
  - **Managed-Blob identity is the immutable data-file path, not the fragment
    id** (see the corrected "Typed structural equality" bullet above). The
    fragment-id qualifier closed same-lineage collisions but still aliased a
    same-length Blob update across an Overwrite (fragment id resets to 0) — a
    reachable silent data-loss gap. The data-file-path qualifier closes it and
    subsumes the earlier cross-branch scope hint, so the enum that carried it is
    gone.
  - **Merge classification uses the shared typed comparator.** The three-way
    branch-merge classifier compared rows by `array_value_to_string`, which is
    not injective for nested Arrow values, so a genuine list change was
    classified as a no-op and silently dropped. It now routes through the same
    `rows_equal` the CDC diff/feed uses.
  - **The feed re-proves branch incarnation at the per-table open (second
    window).** `commit_snapshot` re-proves the manifest head, but `plan_intervals`
    then opens each per-table dataset separately by (branch path, version); a
    delete/recreate between the head proof and the table open could retarget the
    open to the replacement branch. The per-table open now bypasses the warm
    cache and requires the reopened dataset's manifest e_tag to match the
    entry's recorded incarnation, failing closed otherwise.
  - **Backlog CPU term made observable (F4).** A poll clones the whole backlog
    into its first-parent chain (`chain_after`), which grows with the backlog
    independently of the manifest/data IO counters. A `feed_commits_visited`
    probe now surfaces it through `changes_cost.rs`, so the bounded-visit fix
    (a warm forward-child projection — the B1 follow-up) is measurable rather
    than a silent regression surface.
  - **Baseline durability, filter scope, and human output (F5–F7).** The
    baseline install now propagates a parent-directory fsync failure instead of
    swallowing it (no cursor prints for a rename that is not durable); §3.3 is
    amended to name-only type filtering (the opaque id is a display/join key,
    not a filter dimension); and human change output distinguishes an
    endpoint-moving update (`old -> old => new -> new`), a JSON null (`<null>`),
    the literal string `null`, an empty string, and an absent key.
- **Final acceptance hardening (shipped).** The last RFC-owned review gates are
  closed in the implementation that advances this record to `implemented`:
  - a warm coordinator now captures the named Lance `BranchIdentifier` with its
    manifest projection and includes it in freshness matching, so a same-source
    delete/recreate cannot pair old lineage with a replacement witness;
  - the solo-oversized forward-progress exception is page-wide, not reset at
    each commit, so a positive byte remainder cannot make a later commit exceed
    the packing target again;
  - change-route errors use a graph-vocabulary allowlist, unknown resource
    names and physical/integrity failures collapse to a fixed 500, and an exact
    branch-ref miss has its own safe 404 variant;
  - continuation keys and encoded tokens are bounded as specified in §5.1; and
  - CLI auto-pagination incrementally renders the historical aggregate output
    shape, retaining only the current page/open split block and withholding the
    durable cursor until the terminal page.
- **Key-only ordered walks (2026-10-02).** The change feed's ordered scans
  sorted complete rows. A row wider than the 37.5 MiB sorter cap, or an
  ordinary row that Lance 11's byte-targeted scan handed to the sort as a
  one-row slice measured at its parent buffer's size, failed the commit diff,
  the feed and the baseline with `ordered_scan_input_batch_bytes`, which the
  change routes report as an internal error (ModernRelay/omnigraph#705). Every
  change-surface walk now uses the branch merge's two-phase cursor: only `id`,
  `_rowid` and `_rowaddr` enter the sort, and complete rows hydrate in bounded,
  compacted chunks. The `O(N log N)` sort and full-table key read on the exact
  fallback remain.

## 15. Decision log

Amendments before 2026-10-12 are recorded in §14 and in the dispositions above.

- **2026-10-12: graph diff.** Adds the graph diff (§8), its evidence gates
  (§9 D0) and phases D1–D3 (§12), and reshapes C6 around the per-commit schema
  content that storage format 14 retains (§10.1). The RFC now covers more than
  the feed, so it is retitled from "Graph change feed and retained-history
  contract" to "Graph diffs, change feeds and retained history"; the filename
  is unchanged. This entry supersedes these sentences, which the body no
  longer contains:
  - status line: "C4+ remain design-stage."
  - §0: "Two public surfaces share one private adjacent-commit enumerator:"
  - §0: "Because current lineage does not retain accepted SchemaIR for every
    historical commit, the initial entity surfaces fail with a typed error at
    an unproven schema boundary. A separate schema contract is deferred to
    §10."
  - §2: "`diff_between` and `diff_commits` already know how to compare two
    graph snapshots, including table creation, removal, rename, and
    cross-lineage ID comparison."
  - §8, all of "Relationship to existing diff", including "`diff_between`
    remains the direct net-current comparison API while the feed is built."
    and "Its current table-shaped `ChangeSet` / `EntityChange` fields are
    transitional." Its rules on cause, endpoint comparison and shared
    definitions carry into §8.2 and §8.3.
  - §10.1: "Today's lineage does not retain accepted SchemaIR for every
    commit." and the list of decisions a schema-feed extension must make.
  - §11: "The C0–C4 read surfaces below persist nothing" and "…delete
    tombstone, or historical SchemaIR changes this conclusion…"
  - §12: the row "C6 — schema replay, separate decision".
  - §13 item 8: "Existing `diff`: distinct net-current API with shared
    primitives, no optional multi-commit attribution."

  The facts the amendment rests on were checked against `main` at `47dfe7b4`.
  - By reading the code: no CLI, HTTP, MCP or GQ surface calls `diff_between`
    or `diff_commits` or reports a merge base; each commit record carries
    `schema_content_hash`; commit resolution resolves proposals and unattached
    snapshots before the first-parent diff; branch merge validates before its
    first detached commit but pins its inputs with merge-input tags first; the
    planner registry routes no diff; `export` and `snapshot` accept only a
    branch; commit ids are `hb1.<block>.<slot>.<nonce>` or bare ULIDs; a merge
    `as commit` is the `branch_merge` action.
  - With a CLI built from `47dfe7b4` on a scratch graph, repeated with the
    0.13.0 release for every step that release supports, with the same
    results:
    - the feed of a branch after its fork commit returns only the branch's
      commits;
    - a commit off the branch's first-parent chain is refused as a start;
    - merging the target into the branch puts the target's changes in that
      merge commit's block;
    - a conflicting merge returns its conflict list, publishes nothing and
      leaves no merge-input tag;
    - adding a nullable property to a populated type refuses that commit's
      diff and stops the feed at it, while the feed after the apply works;
    - `commit changes` on a `branch merge --as-commit` proposal returns exactly
      the changes the merge would publish and none the target made;
    - once a commit moves the target's head, `commit changes` and
      `query --snapshot` on the proposal refuse with "expired and awaits
      cleanup", `commit publish` fails its head precondition, and
      `commit drop` succeeds.
- **2026-10-12: review of the graph diff amendment.** Three corrections from
  the review of ModernRelay/omnigraph#964:
  - The merge base is not always a valid feed start: a base off the source's
    first-parent chain is refused. One way it gets there is a merge of the
    target into a diverged source, which makes the base the target commit
    that merge imported.
    The review reproduced the refusal with `CommitGraph::merge_base` and the
    feed in the existing merge-and-feed test. §8.4 now limits the recipe to a
    base on that chain and points at `branch diff` for the net change, and D0
    gains the shape.
  - The branch form's endpoints are the base and the source head, so
    authorizing them alone lets an actor who cannot read the target learn
    whether it has incorporated the source. §8.2 now requires `read` on both
    named branches, continuations included, and D0 gains the gate.
  - GQ exposure of the diff surfaces is deferred to RFC 0056
    (ModernRelay/omnigraph#670), not rejected (§8.5).

  This entry supersedes these sentences:
  - §8.2: "Authorization is `read` on the branch each endpoint resolves to."
    It now covers the two-point form only.
  - §8.4: "It also lets a caller replay a branch's own commits through the
    feed with `--start after:<base>`."
  - §8.5: "These commands are not GQ statements, because their results are
    paged change records rather than query rows."
- **2026-10-12: D1–D3 implemented.** `Omnigraph::diff_page` (two-point and
  branch forms, the `diff-page` token, typed `AmbiguousReadTarget` and
  `ReadTargetNotFound`), `Omnigraph::merge_base`,
  `Session::branch_merge_dry_run`, `GET /diff`, `GET /branches/diff`,
  `GET /branches/merge-base`, `dry_run` on `POST /branches/merge`, and the CLI
  `diff`, `branch diff`, `branch merge-base` and `branch merge --dry-run`.
  The table-shaped diff is retired (§8.6). Two decisions changed in
  implementation: the dry run reports no change counts (§8.4, whose sentence
  "reports the outcome …, the structured conflict list and change counts per
  type and operation, and stops" it supersedes), and the `diff-page` token also
  binds a digest of the request's sides. Evidence: engine `changes.rs`
  graph-diff tests, with the merge-base feed refusal in
  `change_feed_merge_commit_is_first_parent_relative_with_merged_parent_on_cause`,
  and the dry run inside every `merge_truth_table` cell (zero object-store
  writes, the merge's own outcome); server `data_routes.rs` and
  `auth_policy.rs` route and policy tests, with the target-denied branch
  review in `policy_branch_review_needs_read_on_the_target`; CLI
  `parity_matrix.rs`
  `parity_diff_over_shared_history` and `parity_branch_review`; GQT cases
  `graph_diff_branch_review.gqt`, `graph_diff_merge_proposal.gqt`,
  `graph_diff_net_range.gqt` and `graph_diff_refusals.gqt` on the engine, DST
  and served targets (as GQT steps at first, then, per the 2026-10-13 entry,
  as the branch statements under `--- query`).
- **2026-10-13: the graph diff surfaces are GQ statements.** Review of
  ModernRelay/omnigraph#966 asked that the diff, merge base and dry run be GQ
  statements beside `branch merge … as commit` rather than GQT step kinds.
  §8.5 now defines `branch diff`, `branch merge-base` and
  `branch merge … dry run` as ADR 0055 control reads at `POST /query`, with the
  CLI verbs and HTTP routes as wrappers of the same engine call. The
  `branch diff` answer carries its compared commits and continuation token in
  an optional `page` object on `ReadOutput`, the shape RFC 0056 proposes, and
  names its rows' type by name. GQT runs the statements as ordinary
  `--- query` steps; the three step kinds ADR 0045 had gained are withdrawn.
  This entry supersedes these sentences:
  - §8.5: "Exposing them as GQ statements is deferred, not rejected." and the
    rest of that paragraph through "D1–D3 ship through the CLI and HTTP."
  - The 2026-10-12 review entry's "GQ exposure of the diff surfaces is
    deferred to RFC 0056 (ModernRelay/omnigraph#670), not rejected (§8.5)."
- **2026-10-28: row-identity discovery across a window.** ModernRelay/omnigraph#969
  measured both wider diffs reading every row of each changed type's two
  versions, growing with the table (277 data reads and 6.9 MB at 100,000 rows
  for ten changed rows), because §4.2's candidate pruning follows one adjacent
  transaction and a window of several commits fell back to the exact ordered
  merge. The amendment keeps the exact merge as the oracle and adds one
  discovery rule before it, for an interval with no adjacency proof
  (`changes::candidate_scan::row_identity_plan`): pair the two pinned
  versions' fragments by id and skip the pairs whose data files and deletion
  file are identical; decode the live `(_rowid, _row_last_updated_at_version)`
  pairs of the rest from the inline fragment metadata, the deletion vector
  applied; a row id live on both sides with equal stamps is one unchanged row,
  every other id is a candidate; each side then runs §4.2's ordered merge over
  its touched fragments narrowed to its candidate ids. Compaction preserves
  row ids and stamps, so a window across an `optimize` stays flat; an
  overwrite allocates fresh ids, so its window is the table, as it should be.
  The rule rests on Lance facts the `lance_surface_guards` row "Row version
  stamps" pins, one of which bounds it: the stamp a commit writes is its read
  manifest's version plus one, not the detached version the commit receives,
  so two sibling first commits over one parent stamp a row they both update
  alike. Stamp equality therefore proves a shared row only where the `from`
  side is on the `to` side's first-parent chain, which the diff decides from
  the lineage the `to` branch's coordinator holds (its head and buffered
  commits with no read, a page walk down to `from`'s generation below them);
  a two-point diff of diverged heads takes the exact merge, and so does a
  fragment whose sequences are absent, spilled or short, a candidate list over
  65,536 ids, or more than 8 million live rows in touched fragments. The
  `change_lineage` session setting (`off`, `on`, `verify`; `on` by default,
  `verify` in a debug build, as `merge_lineage`) selects the rule for the
  commit page, the feed and both diffs; `verify` runs the exact merge beside
  it and refuses the page at the first change on which they disagree.
  Evidence: `lance_surface_guards::row_identity_discovery_stamps_row_ids_and_rewrites_lance_13`;
  `integration/changes_cost.rs` `graph_diff_over_several_commits_reads_data_flat_in_table_extent`,
  `graph_diff_across_a_compaction_reads_data_flat_in_table_extent` and
  `graph_diff_of_diverged_heads_takes_the_exact_merge` (the route each
  window shape takes, through the `change_intervals_*` probes); GQT
  `issue_969_graph_diff_wider_windows.gqt`. This entry supersedes §4.2's
  "An interval wider than one version falls back before any transaction
  read" as the whole story: it still holds for the transaction read, and the
  row-identity rule runs after it. The §9 cost evidence row "every changed
  type is compared in full" for a multi-commit window no longer holds.

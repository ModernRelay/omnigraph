# Graph recovery

**Audience:** engine and storage contributors
**Authority:** current graph publication recovery

A graph write becomes visible at its branch's `__manifest` publication. The
published table references and accepted schema contract are complete together;
normal open never installs a contract from root files. No writer arms a
recovery sidecar, classifier, roll-forward, rollback, `Restore` compensation or
recovery audit. Table pins are not promoted onto linear history. A manifest with obsolete conversion metadata is refused before recovery.

## What a crash can leave

| Interrupted | What is on storage | Who finishes it |
|---|---|---|
| Before the manifest commit | Unreferenced detached Lance versions and possibly an unregistered original empty added-type dataset | A replay-safe caller retries from a fresh capture. A durably accepted prepared schema invocation instead retains its original identity and uses settlement below. The collector reclaims detached versions only when their recorded publication authority is gone, and staged files no manifest names only by their age on the store's clock; a write whose commit names an object the store no longer holds, or dates past that age, refuses before publication ([writes.md](writes.md#failure-outcomes)). Added-type retry preserves the existing path and qualifies its original Create as described in [writes.md](writes.md) |
| After the manifest commit | Complete table pins and the accepted contract row in the branch's `__manifest` | No durable installation remains. Reads open the published pins and contract; refresh rebuilds disposable memory |

## Pins

Every table effect is a detached commit of the table's pinned base, and the
branch's `__manifest` registration names it as the pin
`(published_dataset_version, staged_version, transaction_uuid)`. The pin is
final. Readers open `staged_version` and check `transaction_uuid` against the
[transaction Lance records](lance-fences.md#detached-commits). A missing
record or a mismatched UUID refuses the open. Nothing replays the commit
onto linear history. The linear HEAD stays at the table's creation version.
Each registration records that stopping point as
`omnigraph.last_linear_version` (`TableVersionMetadata`,
`crates/omnigraph-core/src/metadata.rs`); a row at or below it that names no
`staged_version` is a linear pin and opens as before. A crash after the CAS
leaves a table effect nothing to finish, so no writer, `cleanup` or open runs
a reconciler over pins.

A linear commit above `omnigraph.last_linear_version` is foreign: no read or
write resolves it and nothing adopts it, and the collector deletes neither its
manifest nor its files and lists it under `foreign_versions`
(`collector.rs`, `foreign_versions`), which `cleanup` reports per table.

## Schema contract publication

Schema apply publishes the replacement
`schema_contract` row with its table references and graph-lineage change in
one main-branch manifest commit. Open and refresh validate that row; neither
uses root schema files or a schema-apply sentinel. A proven publication is
complete even if a later error interrupts adoption of the in-memory view.
Lost acknowledgement remains a distinct outcome checked against the exact
attempted publication, not evidence that the write lost.

A durably recorded version-2 prepared schema intent fixes numeric manifest base
`M` and can publish only at `M + 1`, including under head-preserving metadata
contention. Its ordinary read-only reconciliation reports exact publication or
`Unknown`; unknown is not permission to reissue it. After prior-owner and
accepted-I/O quiescence, an authorized recovery owner persists the engine's
neutral settlement intent before invocation. The cluster's reconciliation
then reads with `inspect_prepared_schema_settlement_as`, which publishes
nothing, and proves nonpublication from a verified occupant of `M + 1`: while
that version is free, the reconciler's claim of `main` under its own admission
takes it. `settle_prepared_schema_as`, which publishes the exact fence receipt
instead, remains for a program that embeds the engine. Neither adds
schema/data changes, adopts foreign schema, or rebases either contender. Missing evidence stays unresolved, while a stale
no-op certificate can be refused without a fence. Version-1 prepared intents
are rejected. See [writes.md](writes.md#mutation-and-load) for the two engine
APIs and [control-plane.md](control-plane.md#deployment-ledger) for their
durable cluster owner; neither result alone proves native-I/O settlement.

Before switching builds, settle prepared creation and schema operations with
their originating build. A prepared creation claim must bind the exact
serialized token and its attempt. A standalone claim cannot authorize
prepared cleanup. An unsupported version blocks settlement and leaves the
claim intact. Preserve the root and resolve the outstanding operation before
preparing another one.

Historical queries keep the accepted live contract and rebind its aliases by
stable identity to the selected historical table image. Retained contract rows
do not introduce historical schema-language semantics. See
[Schema contract in the manifest](../rfcs/2026-09-30-schema-contract-in-manifest.md).

## Pending storage conversion

Any pending conversion or receipt belongs to a different storage protocol.
Preserve the original root and finish recovery with the binary that started
the operation. No current process resumes or clears it.

## Sidecars from older builds

No build at or after ADR 0067 step 5 writes or reads a recovery sidecar. A
file under `__recovery/` can only come from an earlier build that stopped
mid-write. This build cannot interpret it, so a read-write open
refuses the graph, naming the operation ids, until the build
that wrote the sidecar has opened the graph read-write and finished its own
recovery. A read-only open never looks at
`__recovery/`: reads are pinned to published manifest versions, which a
sidecar-era writer never moved before its own publication. Cluster deployment
asks without opening the graph: `Omnigraph::ensure_no_pending_recovery`
refuses on any `.json` under `__recovery/`, malformed ones included, under a
bounded listing.

## Ordering and visibility

Accepted-view captures never treat a warm coordinator or cache as current
authority. Writers retain the gate order of schema, branch, then sorted
tables, and revalidate the complete captured authority before publication.
Adopting a changed contract invalidates derived handles. A write sent back before any effect is prepared again from
its request by the engine, boundedly ([writes](writes.md#mutation-and-load)).
After a detached effect nothing replays on the caller's behalf: a caller's
retry is a new attempt with a new lineage commit.

## Liveness

A failed operation must not wedge its own live handle: once the fault source
stops, the same `Omnigraph` instance can write again without reopening.
Failure-window tests cover both unchanged graphs before publication and
complete published graphs afterward. Their owners are the matrix's default
same-handle actor, the `live_handle_*` tests in `failpoints.rs` and DST's
`Scenario::keep_handle` mode
(`dst_fault_storm_on_one_live_handle_keeps_writing`). No contract-file install
or sentinel-release retry is part of write entry.

## Initialization ownership

Fresh-graph initialization uses the separate root-scoped
`__init_claim.json`; it is not a recovery-v9 sidecar. Strict and `force` init
both acquire it with create-if-absent and repeat target preflight while holding
the claim. The genesis manifest Create includes the contract row. Both modes
ignore and preserve orphan legacy schema files and staging. `force` changes
the existing-manifest conflict behavior; it does not replace a committed graph
or purge data datasets.

Prepared creation writes a v3 claim with an attempt id. Settlement checks
the exact prepared token again after quiescence. A v2 claim cannot authorize
removal, even if its digest matches. Resolve unfinished claims with the
originating release before changing binaries.

Once a Lance dataset Create may have started, initialization probes the exact
attempt-local genesis before deciding the outcome:

- an exact committed genesis resumes final validation;
- a later validation failure returns `InitializationCommitted` and preserves
  the committed graph;
- an unavailable or mismatched proof returns `InitializationIndeterminate`
  and preserves initialization artifacts and the claim.

Cluster deployment persists an engine-issued `PreparedGraphCreate` before
invocation. Its claim binds the exact root, genesis and source/IR contract by
the token's digest, and names the apply that wrote it with a fresh attempt id:
the storage adapter reads a create's lost answer back by the stored bytes, so
two applies of one token must not write the same claim. Settlement recognizes
the token's claim by digest, graph commit id and root, whichever apply wrote
it, and still accepts the exact version-2 claim, without an attempt id, that
earlier releases wrote.
Read-only reconciliation recognizes that birth or returns `Absent`/`Unknown`;
matching schema text is insufficient. After explicit prior-owner quiescence,
`settle_prepared_graph_create_after_quiescence` may remove only that token's
unpublished empty creation artifacts. It preserves any manifest publication,
foreign claim, advanced table, branch/ref/index state or malformed evidence.
Cleanup keeps the claim until last and is repeatable after interruption; a
successor uses a fresh token and identity. See the [deployment ledger](control-plane.md#deployment-ledger)
for its admission and durable-result owner.

Do not retry initialization or remove an indeterminate claim until every
initializer for that root is quiescent and the root has been inspected. The
claim coordinates competing initializers even though schema files are no
longer installed. Read-write open of a local root still performs its temporary
create-if-absent capability probe; removing contract installation does not
make that entire entrypoint read-only.

## Graph branch controls

A graph branch exists as
a `branch` row of `main`'s catalog, carried in `main`'s version file and
published through the publisher as a strict zero-retry overwrite of `main`'s
version ([Branch existence in the catalog](../adr/2026-11-19-branch-row-in-the-catalog.md)). Create publishes
the row, writes its native Lance ref with create-if-absent, then shallow-clones
the fork point. A process that dies before the clone leaves a not-ready branch: listed by name,
refusing reads and writes with `branch_not_ready`, retired by `branch delete`
in one commit on `main` (no tombstone, since no chain exists), and left alone
by `cleanup`, which keeps its fork point's tree while the row names it. Delete
publishes a tombstone on the branch's own chain, settles its history, then
publishes the retired row (`-` under the branch's key) on `main`. A crash
between the two leaves a tombstoned branch that refuses reads and writes with
`branch_deleted` and lists as retirement pending; the next `branch delete`
finishes it, since a delete that finds its tombstone already landed completes
the retirement. A delete that fails after it published its tombstone reports
the tombstone as an earlier publication, so a refusal there, or a failure to
settle the branch's history, answers `effects: partial`; a delete that found
the tombstone landed published none.
Two creates of one name race on `main`'s version: the loser
reloads, finds the name live and refuses `branch_exists` before it has written
a native ref or tree. The
collector reclaims every tree under `__manifest/tree/` that no live row names
by `remove_dir_all` of that tree alone, keeps a tree a tag pins, a not-ready
row's fork point and every tree a kept head's `base_paths` reach, and removes
a retired row's entry through `UpdateConfig` once its tree is reclaimed,
deferring an entry a concurrent publication conflicts with. The row and the
retired row assert `main`'s writer epoch, the tombstone asserts none: a
process that claimed `main` is the one that creates and deletes branches, and
`branch create` or `branch delete` run beside it is refused `writer_fenced`.
A missing native ref on a registered tree is a storage error. A graph branch
inherits pinned table references. Cleanup must prove that live pins, tags
and Lance ancestry no longer require a tree before removing it.

## Test ownership

- `crates/omnigraph/tests/failpoints.rs` owns writer crash windows: no
  graph-visible residue before publication, the pin complete after it, per
  writer.
- `crates/omnigraph/tests/detached_commit_matrix.rs` owns the writer × window
  × fault × recovery-actor matrix under one oracle.
- `crates/omnigraph/tests/schema_apply.rs` owns
  atomic contract publication, pre-publication refusal and complete published
  outcomes, including later errors.
- `crates/omnigraph/src/db/catalog_tests.rs` checks that a refused stamp or
  IR version cannot reach the write probe or recovery.
- `crates/omnigraph/tests/integration/recovery_probe.rs` owns the no-open
  sidecar probe: unknown sidecars and an inventory at its listing bound both
  refuse without a write.
- `crates/omnigraph/tests/integration/recovery.rs` owns manifest-only contract admission,
  ignored orphan schema artifacts, read-only opens without writes, and legacy
  sidecars refusing read-write but not read-only open.
- The initialization cells in `failpoints.rs` own exact-genesis recovery,
  committed-versus-indeterminate outcomes, and claim retention.
- `crates/omnigraph/tests/lance_surface_guards.rs` owns the Lance
  detached-commit facts the pin and the collector depend on.
- `crates/omnigraph/tests/forbidden_apis.rs` guards durable-call and writer
  registration.
- Cluster recovery has a separate control-plane protocol described in
  [control-plane.md](control-plane.md); it never substitutes for graph recovery.

The design rationale is [ADR 0067](../adr/0067-detached-table-commits.md),
which supersedes the sidecar protocol of
[ADR 0022](../adr/0022-unified-write-path.md), and
[ADR: Detached-only tables](../adr/2026-09-21-detached-only-tables.md),
which removes ADR 0067's promotion. The
[schema-contract RFC](../rfcs/2026-09-30-schema-contract-in-manifest.md)
replaces its separate contract installation.

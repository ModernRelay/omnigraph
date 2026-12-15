# Graph write protocol

**Audience:** engine and storage contributors
**Authority:** current graph-visible write path; what a crash leaves and who
finishes it is in [recovery.md](recovery.md)

Every successful graph-content write has one visibility point: a conditional
`__manifest` publication. Table effects happen earlier, but as detached Lance
commits of the pinned base that nothing references until that publication
([RFC 0067](../rfcs/0067-detached-table-commits.md)). A detached commit is
the table's version for its whole life: nothing replays it onto the table's
linear history, and a graph table's linear HEAD stays at its creation version
([RFC: Detached-only tables](../rfcs/2026-09-21-detached-only-tables.md)).

## The protocol

```text
capture accepted authority
        ↓
prepare logical change and validate it
        ↓
stage exact Lance transactions (no HEAD movement)
        ↓
acquire shared schema permit → branch → sorted-table gates, recheck the complete authority
        ↓
commit each participant as a detached version of its pin
        ↓
publish every pin + accepted schema contract + lineage in one __manifest CAS
```

An error before the manifest CAS leaves the graph unchanged: the detached
versions are unpublished staging, which `cleanup`'s collector reclaims once
their recorded publication authority is provably gone. A mutation, load or
Blob write prepares again from its request
([Mutation and Load](#mutation-and-load)); other writers return the conflict
and the caller retries from a fresh snapshot. A successful publication is the whole write: no table
effect has post-publication work. A lost acknowledgement is resolved
by re-issuing the identical manifest request and reading the attempted
version back; unavailable readback stays indeterminate.
No writer arms a recovery record, and no write replans around a partial state, because
no partial state is ever visible. Schema apply and the system-column upgrade
include the replacement schema-contract row in the same publication as their
table references. A later `RecoveryRequired` outcome can identify a committed
publication; it does not leave durable contract files to install.

## Captured authority

A write attempt captures one immutable `WriteTxn` containing the accepted
schema/catalog, target graph branch, optional graph head, native branch
identity, table-incarnation identities, and expected table versions. Every
planning and validation step uses that view.

Ordinary non-bound branch writes retain their capture in the same one-entry
coordinator cache used by branch merge. Branch merge also uses the captured
target for physical table opens and publication. It never changes the `Omnigraph` handle's active branch while the
merge runs. Publication reuses the active coordinator, or takes the cached
non-active target coordinator, only when its branch identity, graph head, and
manifest version match the captured transaction; otherwise it opens the target
coordinator from durable state. The publisher independently reads fresh authority
and enforces the exact graph-head precondition on every attempt. Successful
publication returns a taken coordinator to the one-entry merge cache; failure
drops it. The intent nonce and timestamps are minted for the captured branch
without reloading manifest history; the publish wraps the nonce into the
addressable commit id `hb1.<block>.<slot>.<nonce>`. The schema and branch gates serialize
conflicting control operations. A merge holds its target's branch gate and
per-table queues through publication, and its source's branch gate only until
the source snapshot is captured, tagged and proved unchanged; it takes no
per-table queue on the source. Both gates are taken in sorted branch order, so
a merge whose source sorts first (`main` always does) holds the source gate
while it waits for a target another merge holds. Once the source is captured,
writes, index builds and deletes on the source do not wait for the merge, and
the merge's final re-read still refuses a source whose incarnation or schema
changed. The target's re-read refuses a moved head, incarnation, schema or
table pin, and nothing else: a publication that changed none of them, such as
the branch row a create or delete adds to `main`'s catalog, moves `main`'s
manifest version and does not refuse a merge into `main`
(`ensure_merge_input_unchanged` in `exec/merge.rs`).

The input proof is a probe taken after the merge-input tags exist: a current
probe shows that each tagged `__manifest` version is still the head. A stale
probe re-reads both inputs and requires the same head, schema and table pins
(`ensure_merge_input_unchanged`), so a tag can name a version that is no longer
the head. On v20 the merge also checks the release on `main` after creating every input tag. A released input is usable only by a nonce the release protects while its target witness is live. On earlier formats a `cleanup` that runs in another process at that moment (`G2`) can
remove that version. A later cleanup then fails on the tag until the merge
releases it, and a merge `as commit` whose held source version was removed
cannot be published. Both results fail closed.

Native branch creation uses an operation-local capture of the bound coordinator
or that same one-entry cache after the control gates. Reuse
requires a fresh match of the complete manifest incarnation, including the
native branch lifetime; a stale or missing view takes the existing refresh/open
path. Captures share immutable lineage and the Lance session, copy current
table state, and leave the handle's active branch unchanged.

A start at a graph commit (`from_commit`, `branch create … from commit "<id>"`) captures the
branch whose incarnation wrote the commit and clones that branch's
`__manifest` at the version that published it: Lance `create_branch` takes any
retained version, so the new branch's first manifest holds the commit's table
pins, head, buffer and schema contract, exactly as a create while the commit
was the head. No second publication follows. Under the gates the engine
captures the branch by name and reads the commit's record from the capture.
The incarnation that wrote the commit must be the one the name resolves to:
a name that resolves to nothing and a name created again since are one fact,
refused as `BranchDeleted` in that one place, on every door. It then refuses,
before any effect, a version above the captured head, a schema contract
other than the accepted one, a version only the legacy history serves, a
version whose head row is another commit, and any pinned table version that
no longer opens (cleanup reclaimed it) or misses an object its manifest
references. The collector's sweep deletes a version's files before its
manifest, so a manifest that opens proves nothing after an interrupted run:
every object of every pin the captured head does not also hold (the head's
pins are roots, whose files the collector never deletes) is probed, as the
collector oracle probes retained roots. The probe runs under the exclusive
schema permit every write waits on, so it opens the pins and probes their
objects with bounded concurrency and stops at the first missing object; it
still sends one request per object of those pins. The probe stands in for a
property the collector does not yet give every reader: a manifest that is
present names only objects that are present. A sweep that deleted a version's
manifest before its files would give it, and the probe would then reduce to
opening each pin. Collection keeps the new branch's base version, and with
it the commit's pins, while the branch lives.
An unpublished commit and an unattached snapshot are detached `__manifest`
versions that no branch history holds, and are refused.

At or above format 18 create admission reads `main`'s branch rows, held with
no request: a live row whose logical name is the target, or an ancestor or
descendant of it, refuses `branch_exists`; the row's publication on `main`'s
version decides between two creates of one name, and the loser reloads and
refuses before it has written a tree. The tree is then written as a shallow
clone of the fork point (`create_branch_tree`), and a tree no row names is the
collector's (RFC 2026-11-19, "Branch existence in the catalog"). Below the
stamp admission lists native ref names and reads bodies only for the source,
the target's incarnations and logical ancestors or descendants; physical path
checks include retired ref names; the exact target ref must be absent, and an
empty listing of its exact native tree allows creation without forced
reclamation; a nonempty tree and clone-only recovery keep Lance's full
dependency and tag checks.

For a captured main source at a canonical attached V2 manifest, the clone
handler reuses the known location, size and ETag while the clone call is
active. Only default built-in object-store handlers use this path. Custom
handlers, named sources, V1 or detached locations, and missing size or ETag
keep normal resolution. Lance still reads the source manifest and checks its
existence before publishing the new ref. This avoids repeated location HEADs;
it does not protect an input from concurrent cleanup.

Ref-name listing still grows with the physical ref inventory. Cold recreation
of the same logical name reads its retained incarnations to validate retirement
and liveness; source and hierarchy incarnations also remain relevant.
Unrelated retired ref bodies add no reads to an ordinary fresh create.

After a content publication, the publisher returns the projection (the
in-memory `__manifest` state folded from the journal) it already built from the
successful attempt's freshly read base. The coordinator retains
it only when that exact base matches its previously coherent view and its graph
cache has adopted the published lineage. A foreign advance, unsupported base,
or failure before lineage adoption leaves the full-refresh fallback armed.
Registration replacement, rename, tombstone, and same-version physical-owner
handoff use the existing complete fold. This is disposable process memory;
`__manifest` remains the only durable graph authority.

`GraphNamespacePublisher` retains at most one complete stored row batch from
its last acknowledged publication. Every attempt opens the target branch's
latest `__manifest` again. Reuse requires matching native manifest location,
version, naming scheme, complete Lance manifest and schema metadata; known
ETag or size mismatches reject reuse. Dictionary-bearing schemas bypass this
cache. Cached rows pass through the same decoder and collision, expected-version,
lineage and exact-head checks as scanned rows. The cache changes neither the zero-retry
version CAS nor the lost-acknowledgement readback. Foreign movement, missing rows
or an image above the 8 MiB accounted Arrow-buffer/key budget use a full scan.
This budget bounds retained cache accounting, not total process memory. The
copy-on-write publication still rewrites the complete live row set.

The capture (`open_write_txn`) obtains the accepted contract identity from
the selected manifest snapshot. It validates that snapshot's complete contract
row before reusing a catalog with the same identity. An unchanged captured
manifest image reuses its validation; newly observed images carry the contract
from their state scan, and acknowledged publications reuse their retained rows.
The cache is disposable; a missing or invalid row
cannot be repaired from root files. Captures and finalization hold the
process-local schema gate and run the complete-authority checks; each capture
validates the contract row of the manifest version it selected
(`open_write_txn`, or `ensure_schema_state_valid` for control and maintenance
entry points).

Finalization acquires the root-shared gate order:

1. the schema gate — a shared permit for ordinary writers (only a
   contract-lifecycle pass such as schema apply or the system-column
   upgrade, and branch create, whose namespace inventory no CAS covers,
   take it exclusively, so cross-branch writers do not serialize on it; see
   [RFC 2026-09-18-shared-schema-gate](../rfcs/2026-09-18-shared-schema-gate.md));
2. target branch;
3. `(table_key, branch)` queue entries in sorted order: the touched tables for
   a mutation, load or index build, the whole catalog for merge, optimize and
   schema apply;
4. coordinator publication.

These gates order work inside one process. Correctness still depends on the persisted manifest
precondition and the exact Lance transaction identity each pin records. A
retryable pre-effect attempt discards all staged work, captures a new
`WriteTxn`, and repeats boundedly; it never reuses batches against a new base.

## Writer epoch

A branch's writer epoch is the `writer_epoch` control-fact row of its own
`__manifest` ([storage format v17](versioning.md)). A branch without the
row, or with a row its fork source wrote, is at epoch 0. A process holds an
epoch for a branch only after a claim it published landed there. The holder
registry (`omnigraph-catalog/src/writer_epoch.rs`) is process-wide, keyed by
root identity and branch name, and records the native branch name of the
claim (the row's at or above format 18, the ref's below). A cluster handle
also captures the generation of the admission that opened it. A claim records
that generation on the branch. Reopening under a new admission requires a
new claim even in the same process. A stale handle cannot borrow or clear
its successor's holder. A refusal withdraws the matching entry, and process
exit ends ownership.

Every publication that moves a branch's head asserts the epoch.
`publish_attempts` runs the check on each attempt over the rows that attempt
loaded, before `check_publish_precondition` and before the return of a
publish that would write nothing. A mutation that stages nothing returns
before it reaches the publisher, so the check does not refuse it; on a branch
its process holds it probes the head before it answers (below). A process
holding nothing proceeds on rows at epoch 0 and a process holding `E`
proceeds on rows at `E`. Any other pair
is refused as `WriterFenced { held, read, current }`, which is not retried
and clears the refused entry. The check issues no request: it compares the
loaded rows with the registry, and a process that holds no branch resolves
no key. An entry whose native name is not the loaded chain's does not count,
so what a process held on a deleted branch never counts on a branch created
again under its name. `main` has no native name: after a root is created
again or restored while a process still holds its `main`, that entry is
cleared by the first refusal it meets or replaced by the process's next
claim there, and until then it counts whenever the root's epoch equals it.
A claim replaces the entry its attempt saw before it loaded the branch,
whatever the two epochs are, because its put landed on the rows that load
read; an entry recorded while the claim ran stands when it is the newer one.

A process that holds its handle's bound branch does not probe that branch's
head at the sites below: no other process's publication can land on it, and
the writers the fence does not cover are listed under the
[support boundary](invariants.md#current-support-boundaries). The holder
entry records the `__manifest` version of the process's last publication on
the branch, the claim included. A handle whose installed view is at or above
that version reads and writes from the installed head with no request; a
handle below it, one that did not run that publication, reloads first, also
with no probe. The sites are a read that targets the branch
(`ReadTarget::Branch`), `resolve_snapshot`, a write's open and its
revalidation, which ask `GraphCoordinator::head_is_current`, its probe
beside staging, which asks `held_head`, and a plain branch listing on a
`main`-bound handle at or above format 18, which lists the held rows. A merge's authority capture and
revalidation, a branch create's capture of its source and the change-feed
poll still probe the bound branch. A publish attempt that returns an error,
or whose future is dropped, withdraws the recorded version, and a claim
withdraws it before its put: each may have landed, or met a head that moved,
with no record of it. Every handle then probes as before until the process's
next publication lands. A write that stages nothing reaches no publication,
so when its open took the recorded version for the head it probes once
before it answers; a head that is neither its view nor the version on record
now is prepared again on a fresh view. A held branch that is not the handle's
bound branch, and every branch the process holds nothing on, is probed as
before.

Two changes by another process reach the owner by no path but a probe, so
its handle serves reads from its installed snapshot until a publish of its
own loads the branch. After another process claims the branch, that publish
is refused, which clears the holder; a write of the replaced owner that
stages nothing probes and is prepared again on a fresh view. After another
process deletes the branch (a tombstone that asserts no epoch at or above
format 18, a ref delete below it), that publish is refused `branch_deleted` by
the tombstone its load meets, finds the branch gone, or finds the branch
created again under its name: there the entry's native name is not the loaded
chain's, so the entry does not count and the publish proceeds at epoch 0. The
process's own delete of a branch withdraws the recorded version before it
tombstones the chain (retires the ref below the stamp) and drops the entry
once the retirement has landed, so its handles probe.

`Omnigraph::claim_branch_writer_as` claims under `branch_claim` on the branch
it names, the exclusive schema permit and the branch gate, through a
coordinator it opens under those gates. A claim on the handle's bound branch
installs that coordinator and reloads the schema view. If the reload fails,
the error reports an earlier publication when this call advanced the epoch.
If the process already held the epoch, the reload error reports no effect.
The catalog's `claim_writer_epoch`
writes the loaded rows with the row at `E + 1` and a fresh attempt id as the
next `__manifest` version, under `PublishPrecondition::ExactBranchIdentity`:
the branch's name and Lance-native identifier, with no head compare. A moved
head does not refuse a claim and a branch recreated under its name does. The
version records no graph commit and moves no head; it is a
control-fact publication, and a publication that changes `table`
rows or the schema contract still requires lineage. The process that already
holds the rows' epoch gets it back and writes nothing. A claim that loses its
version to another publication loads again and asserts the epoch its first
load read, so of two racing claims one holds `E + 1` and the other is refused
with `read: E`. A put with no answer is settled from the version it
attempted: the row carrying this claim's attempt id is the claim landed, and
another publication there before any acknowledgement is the claim lost.
When that version cannot be read, or holds another publication after an
acknowledgement, the claim is in doubt, keyed by the attempt id, and holds
nothing; the next claim settles it by landing above it.

On current-format graphs, cleanup checks the writer epoch on `main` before
inventory and again before the sweep, even when the sweep is empty. On a
managed graph, both checks also verify the admission generation. A collector
that loses its claim during inventory returns `writer_fenced`. Individual
file and tag deletes and the removal of a retired branch's entry from
`main`'s config map carry no epoch assertion. A takeover after the final
check can therefore overlap those effects. On v20, cleanup first records its proposed retention roots on `main`, validates the inventory again, and publishes the completed release. Fork and merge admission honor that decision even while the old files are still physically present. A successor resumes a prepared release by validating it again. After completion it can resume the sweep directly.

Main’s config carries a short descriptor. Each release publication stores its
own bounded decision in the native transaction. Lance writes the transaction
file and also embeds small transactions in that version’s manifest. Later
versions inherit only the descriptor. The external file preserves the decision
when the complete transaction is too large to inline. A preparation also
points directly to the preceding completion. Recovery reads at most two
exact main versions and checks the publication identity, phase and body
digest before relying on either decision.

Detached candidate versions (an unpublished commit or an unattached snapshot
before publication) carry the row and assert nothing. Other writes outside
the publisher also carry no epoch assertion. These include `optimize`'s
configuration commit, the stamp-only upgrade route (whose stamp commit on
`main` carries the branch rows), and Lance ref metadata and ref deletes
below format 18.
Branch control at or above format 18 is three publications (RFC 2026-11-19,
"Branch existence in the catalog"): the branch row a create publishes on
`main` and the retired row a delete publishes there assert `main`'s epoch, so
`branch create` and `branch delete` are refused `writer_fenced` beside a
process that claimed `main`; the tombstone a delete publishes on the branch's
own chain asserts no epoch, since it ends the chain, so a delete of a branch
another process holds proceeds, the holder's next publish is refused
`branch_deleted`, and the chain keeps its last `writer_epoch` row.

## Writer adapters

All current graph-visible writers share the publication door but have different
physical-effect proofs:

| Writer | Physical adapter | Publication |
|---|---|---|
| Mutation / Load | One exact staged keyed, overwrite, or delete transaction per touched table | One graph commit |
| SchemaApply | Existing-table metadata-only schema evolution (a detached `Project` for renamed and dropped columns, then a detached `Merge` adding nullable columns over the unchanged fragments; no data file written, no row read); original added-type Create or qualified reuse/detached replacement; complete table delta and replacement schema-contract row | One main-branch graph commit |
| BranchMerge | Per table. A table the target left at the merge base: a pointer switch, the target's registration taking the source's pin. A table both sides changed: a chain of detached chunk commits on the target's pin (the bounded ordered diff), published as one pin per table (`exec/merge.rs`) | One target-branch graph commit |
| EnsureIndices / full-text rebuild | One detached `CreateIndex` batch per productive table, published as a pin like a mutation's effect (RFC 0067); ordinary ensure leaves untrainable vector work pending, explicit FTS rebuild replaces postings from rows | One graph publication when work lands |
| Optimize | One detached compaction `Rewrite` per productive table (Lance's plan plus every fragment still holding a dropped column), chained with a detached whole rebuild of each index whose coverage lags and a detached build of each declared-but-unbuilt index, published as pins (RFC 0067) | One main-branch graph commit with an exact CAS on the pins the batch was planned from |
| Mutation or BranchMerge `as commit` | The writer's own physical adapter, unchanged | One unpublished commit ([RFC](../rfcs/2026-10-10-unpublished-graph-commits.md)): the complete result rows written as a detached version `D` of the target's `__manifest` with the recipe of their publication in the transaction property `omnigraph.unpublished_graph_commit`, addressed by the reserved root tag `unpublished_<id>` created put-if-absent at `D` under the same `ExactGraphHead` authority; the branch head is unchanged, a merge keeps its merge-input tags, and `commit publish "<id>"` later replays the recipe through this same door under the captured authority, required to allocate the same id |
| Mutation `as unattached branch [on <id>]` | The writer's own physical adapter over the base's table pins: a root stages against the recorded target's live head, a child against its base snapshot's detached pins (`WriteTxn.unattached_base`, `revalidate_unattached_base`) | One unattached snapshot ([RFC](../rfcs/2026-10-11-unattached-graph-branches.md)): the complete result rows written as a detached version `D` of the recorded target's `__manifest` with the version 2 candidate property (`UnattachedCommitProperty`: id, root, parent, no row clock), addressed by the reserved tag `unattached_<root>_<C>` created put-if-absent at `D` and acknowledged only after the root authority is revalidated (`stage_unattached` + `confirm_unattached`); the branch head is unchanged, a child's `parent_commit_id` is its base, `commit publish` answers `unattached_cannot_publish` (409), `commit drop` cascades descendants-first, and every tag of a root expires with the captured target authority; never published |

Native graph-branch create/delete is a control exception. At or above format
18 the `branch` row of `main`'s catalog is the logical authority (RFC
2026-11-19, "Branch existence in the catalog"): a tree no live row names is
derived physical state the collector reclaims, and the row, the tombstone and
the retired row are control facts that go through the publisher. Below the
stamp `BranchContents` is that authority, and clone/delete residue is
reclaimed only when its target is provable from it. Neither invents an
alternate graph-content publisher. Each branch life owns a native name
`{logical}.{ULID}` (see [RFC 0042](../rfcs/0042-incarnation-suffixed-branch-refs.md)),
the key of its row and the path of its tree; a recreated branch therefore
never shares a path with its dead predecessor, and what the predecessor left
(its tree, its unpublished stagings, and the table forks a pre-v11 branch
owned) is reclaimed by `cleanup`.

## Mutation and Load

A mutation runs its groups in order, one keyed statement per sink
(`omnigraph-compiler` `shape/write.rs` owns the rule). A group's `match …
where` selects the rows its statements run over, evaluated once, before the
group's first statement. When the selection is a scan of the statements'
target filtered by predicates a staged scan evaluates, and the group's one
`update` or `delete` is its first statement, that statement takes the
predicate as its selection, read together with the groups staged before it,
and an `insert` after it stages one row per row it matched. Every other group with
a selection, a group of two or more `update` or `delete` statements included,
runs it as a read that the read planner shapes, against the snapshot the
write captured: the read returns, per row, the identity of each `update` or
`delete` variable and the value of each assignment that reads the row, the
statement then selects exactly those identities, and an `insert` stages one
row per row. A `delete` evaluates the identities 8,192 at a time
(`PROBE_CHUNK_KEYS`), one membership predicate per chunk, so no predicate it
scans grows with the selection. An `update` stages at least one row per
identity, so one selecting more entities than one table stages (8,192,
`KEYED_WRITE_MAX_ROWS`) is refused before its table opens, and its one
predicate holds at most that many. An `insert` with no selection stages one
row. An `insert` statement opens its table once, however many rows it stages,
and admits each row to the staging, row and byte limits included, as it builds
it. The selection read's pool and read-work budget outlive its run for as
long as the write keeps its rows (`engine::SelectionRead`): the kept rows, the
identity and value maps an `update` or `delete` builds from them and the value
map an `insert` builds per row are charged to that pool, and each statement's
pass over the rows charges one unit of `read_work_limit` per row, so a
selection whose derived state outgrows `query_memory_bytes` or
`read_work_limit` is refused as the read itself would be. Every group selects
on the write's snapshot, never on the effects earlier groups staged (the GQ 3
RFC, section 2), so a group whose selection reads a table an earlier group of
the write changes is refused at type check (`T91`,
`shape::write::earlier_group_change`); a staged scan and a selection read
therefore select the same rows. An assignment that reads a Blob from a row
is lowered to the cells it copies (`shape::write::BlobValue`): the selection
read returns each source node's or edge's identity (and its type where an
edge binding matches several), the `if` conditions that choose among them,
and `exec/blob_copy.rs` reads the chosen cells at the same snapshot, one
selection batch at a time ([Blob internals](blob.md#copying-a-blob-from-a-row)).
Statements of one group see the keyed effects of the statements before them:
the pending rows hold one current version per id.

`MutationStaging` accumulates read-your-writes batches and delete predicates
in memory. It performs all type, value, uniqueness, endpoint, cardinality, and
resource validation before staging. `stage_all` opens each touched table at
its pin through the read-handle cache (the registration's `staged_version`
when it carries one) and produces one exact transaction per table without
moving HEAD. `commit_all` admits each dataset it commits to that cache under
the key its publication will register, so the next read or write of the table
opens no manifest; once a publication names the new pins, the writer demotes
each replaced base pin in that cache: it stays held for a reader or fork still
at that version while the cache's byte budget has room, and is the first out
under pressure, so a steadily written table's history never displaces a live
pin; the budget bounds the decoded manifest bytes the handles keep alive,
since a manifest lists every fragment. `commit_all` enters the gates,
revalidates the complete
authority (for the handle's bound branch, the probe taken beside the staging
puts serves when it answered current and no publish has installed on the
handle since, and a process that holds the branch's
[writer epoch](#writer-epoch) with its last publication on record probes
nowhere; for another branch, the
captured manifest probe first: an
unchanged version and branch identifier keep the captured authority, a
mismatch is a fresh coherent capture), and commits
every participant as a detached version of its pinned
base: no recovery sidecar is armed, a table's linear HEAD never moves, and
nothing can rebase. Every detached commit records the authority it was staged
against in its transaction properties,
`omnigraph.staged_against_branch_incarnation` and
`omnigraph.staged_against_graph_head`, and a delete records the ids it
removed under `omnigraph.deleted_ids` (inline up to 64 KiB) or
`omnigraph.deleted_ids_path` (`table_store.rs`); the collector and change
discovery read them. The manifest then publishes every pin as
`(base + 1, staged_version, transaction_uuid)` in one CAS; a publish that
loses the CAS returns the plain `ReadSetChanged`, and the staging it leaves
is unpublished until the collector reclaims it. A write carrying the caller's
`--if-commit` head turns that loss into `PreconditionFailed` naming the head
the publisher read, the answer the under-gate check gives, so the caller sees
one refusal wherever the race lands. A publish by another handle or process
between the beside-staging probe and the gates is refused there, after the
detached commits, where the under-gate probe refused before them: the price of
the lost race is one reclaimed detached commit per table. The probe reads only the
held native ref, so a second live incarnation of the branch name (two
processes creating it at once) is refused by the publisher's own branch
resolution after the detached commits, not before them; the graph is
unchanged and the staging is reclaimed the same way. The published pin is final:
readers open `staged_version` directly, and `published_dataset_version`
keeps its number, `base + 1`, as the table's logical version inside its
`__manifest` lineage without naming a Lance version. Every registration
records `omnigraph.last_linear_version`, the highest linear version a pin
ever reached (`1` for a table created under v11), and every writer that
rebuilds the row copies it forward (`TableVersionMetadata`,
`crates/omnigraph-core/src/metadata.rs`). A writer whose captured snapshot predates another
publication loses the CAS and reprepares (`ReadSetChanged`). Existing-table
writes do not read linear HEAD; the collector lists a foreign linear commit
above `omnigraph.last_linear_version` under `foreign_versions`
(`collector.rs`, `foreign_versions`). Added-type admission can
inspect an unregistered deterministic path's HEAD only to prove it remains
its qualified original empty version 1; it never adopts an advanced HEAD.

Detached manifests are reclaimed by the tracing collector `cleanup` runs
(`db/omnigraph/collector.rs`; `optimize.rs`, `cleanup_detached_only`). Its
roots are the pins of every `__manifest` version the run's `--keep` and
`--older-than` policy retains on every live branch; a detached manifest is
swept when a `__manifest` version once named it and no retained version
still does, or when no `__manifest` version ever named it and the authority
its transaction properties record is provably gone. Nothing defers a table's
collection; see [Maintenance](../user/operations/maintenance.md#cleanup).

Optimize plans each table's compaction once, from its pin
(`TableStore::plan_table_compaction`): Lance's plan, plus a task of its own
for every other fragment whose data or overlay files still list a field id the
schema lacks, the values of a dropped column. That plan is measured against
the run's ceilings and handed to `stage_compaction`, which refuses a plan of
another version. The rewrite scans the current schema only, so its files hold
no dropped value; this is how a drop is erased, deterministically, whatever
Lance's size and deletion heuristics select. It stages the rewrite detached
with fragment ids above the base's high-water mark, so it needs no
`ReserveFragments`; a lagging scalar or vector index is rebuilt whole as a
detached commit chained on the rewrite under its name (Lance 13 folds only
through a linear commit). A vector index keeps its partition count unless its
segments cover no fragments, in which case it uses one partition, as a new
declared index does. A declared index the table lacks is built as a third
link. A definite index failure leaves completed links eligible for the batch
publication, including an index build whose final coverage read failed. The
table reports `optimized` with reason `index_failed` when it has a committed
link. A definite failure before the first link commits fails the table.
Uncertain effects fail the run. The batch publishes once with an exact CAS on
every planned pin, and a pin a concurrent writer moved fails the run with a read-set
conflict so the next run re-plans. A failure before publication leaves
unpublished staging the collector reclaims once it is dead.

A mutation, load or Blob write prepared before such a publication is carried
over it ([RFC](../rfcs/2026-11-10-writes-carried-over-row-preserving-publications.md)).
Under its gates, when the head moved, `revalidate_write_txn_carrying` checks
that the schema contract, the table set and every registration's identity,
location, native ref and row count are unchanged, and that every moved pin
reaches the captured one through `Rewrite` and `CreateIndex` commits alone
(`table_store::row_preserving_chain`, at most
`ROW_PRESERVING_CHAIN_MAX_LINKS` per table). The write is then re-anchored on
the current head before any effect. A table it only read keeps its moved pin;
a staged table goes through Lance's `TransactionRebase` over those commits
(`table_store::rebase_staged_write`), records the current pin as its read
version, and commits detached there, so the compaction stays and the table's
history stays one chain. An insert, an `insert` load and an overwrite carry; an
update, delete or upsert of a row in a fragment a rewrite replaced is a
conflict Lance reports, and the attempt is sent back, as one overtaken by a
row change is. So is one whose chain cannot be read: the links before a
table's pinned tip are named by no `__manifest` version, and a `cleanup`
between the write's capture and its gates deletes them, which is an
unreadable chain and not a storage fault. A caller's `--if-commit` head and
an unattached base are not
carried. On a branch its process does not hold, neither is a publication by
another handle that lands after the beside-staging probe: the publisher's CAS
refuses that one, as above. On a branch the process holds, a write takes no
probe, and a publication by any handle of the process is seen under the gates
([writer epoch](#writer-epoch)), so it is carried.
`QueryIoProbes::writes_carried_over_row_preserving` counts the attempts
carried, each staged table rebased.

A write sent back before its effects prepares again from its request,
whatever its kind: it reruns its query, or rereads its input, on the current
head, so an update or delete reads its rows as they are when it publishes,
the write a caller resubmitting the request would make. A caller whose write
must apply to the head it read names it (`--if-commit`), and a moved head is
then a terminal `PreconditionFailed`. A later attempt of a write that selects
existing rows (an upsert, an update, a delete, an overwrite load or a Blob write) that sees
a branch incarnation or accepted schema other than its first attempt saw
returns `ReadSetChanged` for that member (`WriteAttempt::admit`): the request
no longer means what it meant. An insert-only mutation and an `insert`, `upsert` or
`replace` load go on. The next attempt holds the branch's writer
gates, the shared schema permit and the branch gate, from its
capture through its publication (`db::reprepare::PreEffectReprepares`, the
one owner of the mutation, load and Blob write loops). Every publisher on the
branch in the process, optimize included, takes that branch gate, so nothing
moves the branch under that attempt: a write finishes in at most two
attempts, whatever sent it back and however often other writers or
maintenance run, and no
maintenance run waits for writers to get there. Preparation takes no gate
of its own, which is what lets it run under them, since the gates are not
reentrant; `commit_all` adds the table gates. The engine checks the rule:
every attempt runs inside a preparation scope (`db::write_queue::preparing`,
a task-local) that its commit point ends, and every writer-gate acquisition
inside it refuses with an internal error instead of waiting on the attempt's
own gate. `WriteAttempt::admit` refuses an attempt prepared outside the scope.
The bound is the process's: another process's publication is refused
by the publisher's CAS and prepares the write again, within
`MAX_PRE_EFFECT_REPREPARES` (32).

The gated attempt costs other writers more than its own branch. Writers on the
branch wait for its one preparation. The shared schema permit it holds also
makes every request for the exclusive side wait (a branch create, a schema
apply and a system-column upgrade among them), and the schema gate is fair: while such a
request waits, new shared requests wait behind it, so writers on every branch
wait too. Each wait lasts one preparation, as a branch merge's planning under
the same permit already does. For a large `replace` load on object storage that
can be seconds.

Optimize captures its write authority before it takes the shared schema,
main-branch and table gates, and rechecks it under them. On the direct path
(`AuthorityCapture::BeforeGates`, the default) a head that moved while the
run waited refuses the run: outside a serving process no gate fences the
writer that moved it. A served run (`AuthorityCapture::UnderGates`) captures
its complete authority again under the held gates instead, because writers in
the same process move main while a run waits and none can move it while the
gates are held, so that capture is the attempt's one authority and never a
mix of the two. Every refusal before the first table's staging, this one
included, carries `CompletionEvidence::BeforeEffect`; a policy denial keeps
its typed shape, as at every `_as` door.

A run with `max_gate_hold` defers every table whose turn comes after the
deadline, measured from gate acquisition, and publishes the tables it finished
(`run_table_pipeline`). A table whose own planning or staging fails with
definite evidence is reported `failed` and the others still publish; a
failure whose evidence stays uncertain fails the run. A cancellation
(`OptimizeRequest::with_cancellation`) is checked before every table's plan
and rewrite and before the publication: it drops the tables in progress,
reports them, every table not yet started and every table holding a staged
effect as `cancelled`, and publishes nothing (a table already reported
without an effect keeps its outcome); one that arrives
after the last check lets the run finish, and the artifact refresh stops
before its write, or, if the write had already started, completes.
Per-table ceilings (`TableCeilings`) are measured from the table's compaction
plan before its first write, fragments first, and only when set: rows from
fragment metadata, bytes from recorded data-file sizes or a HEAD resolved by
the collector's base rule (`collector::data_file_location`,
`deletion_file_location`; Lance 13 records no deletion-file size), managed Blob
bytes from the descriptor scan compaction sizing uses, and the table's rows
when an index would be rebuilt or built. A table over one, or one whose plan
records no size to measure (a fragment without a row count, a Blob field that
cannot be sized), is `deferred(resource_limit)` with nothing written; a size
read that fails reports the table `failed`. The run
byte budget (`run_source_bytes`, also the default table byte ceiling) defers
the first table that would pass it, and every later one, as `byte_budget`.
With `artifact_bytes`, the adjacency artifact is bounded twice: before the
edge scan by a lower bound (`persist::fixed_bytes` at the shortest header plus
8 bytes per live edge row), and during it by `GraphIndex::build_counted`, which
reads one batch at a time, adds each batch's growth of the object to
`persist::ArtifactCount` (from the widest header), and stops before keeping
another batch or allocating the adjacency arrays. Either stop is
`skipped(size_limit)` and writes nothing. The artifact write runs in a spawned
task the run awaits, so a dropped run cannot drop an issued write on the
mutable key. A caller's before-publish hook
(`OptimizeRequest::with_before_publish`) belongs to the shared publication
helper, `table_ops::commit_updates_on_branch_with_expected`: it runs once,
after the updates are prepared and before the coordinator lock and the
publisher's first attempt, with the lineage intent's nonce and the captured
head. Its failure publishes nothing and is `Unpublished`. The helper's other
callers pass no hook. The hook runs under every writer gate and has no bound
of its own, so it is part of the publication in the writer wait a bounded run
promises: `max_gate_hold`, plus the tables already started (their full-text
and vector builds run one at a time), plus the publication with its hook, plus
the configuration clear.

The index writer (`ensure_indices`, which `omnigraph index build` runs on any
branch, and the explicit full-text rebuild) follows the same protocol: it
opens each productive table at its pin, stages the complete BTREE/FTS/vector
batch before the gates, commits every batch as a detached version of the pin
and publishes the pins once. For `ensure_indices` one table's batch holds the
declared indexes the table lacks and a whole rebuild of each BTREE, BITMAP, LABEL_LIST, NGRAM
or vector index whose coverage lags (`TableStore::stage_index_reconciliation`), the two
index links optimize chains after its compaction; full-text coverage stays
with the explicit rebuild. The tables stage concurrently and share one
budget (`MaintenanceBudget`): a BTREE build holds `ceil(width / 4)` permits,
so at most `INDEX_BUILD_CONCURRENCY` (4) run at once, and exactly 4 only when
the width is a multiple of 4 (2 at width 5, 3 at 6, 7 or 9); a BITMAP,
LABEL_LIST, NGRAM, full-text or vector build holds all of them and runs alone,
since the budget overlaps BTREE builds only (`MaintenanceBudget::permit_for`); and the batches join in table
and specification order, so the publication is the one a serial pass makes.
The pass owns the budget: one `ensure_indices` or full-text rebuild pass
(width 4), or one optimize run across the tables it stages at once (width
its rewrite concurrency), never one budget per table. A compaction task holds
one permit. If a rewritten fragment intersects an address-domain index,
decoding the address map and remapping that table's indexes together hold one
permit from the same budget. In optimize, such a lone build
therefore runs one at a time across the whole run, and no compaction task or
other build runs beside it; a table waiting for its permit keeps its rewrite
slot, so later tables wait too. No step waits for a permit while it holds
one, so the budget cannot deadlock. The first build error observed in index
order ends that batch and drops outstanding builds. A vector fold with too
few finite, non-null values stays pending on Lance's typed training refusal.
An index-build pass publishes nothing on a build error. Optimize applies its
per-table failure rules: if a rewrite or fold already committed detached, its
pin remains eligible for the single graph publication with `index_failed`.
A fresh run plans the remaining work from the published pin.
Each spilling BTREE training gets its own Lance memory pool of 150 MiB per
core (`available_parallelism()`; `LANCE_MEM_POOL_SIZE` sets the pool size
instead), so a pass can hold up to four such pools before Lance spills. A
failure before publication leaves no graph-visible residue; after publication reads,
including full-text search through the batch's certificate, serve from the
staged version.

Every writer commits a table effect through
`TableStore::commit_staged_detached`, which takes the table's declared
full-text columns. Lance applies a full-text analyzer only through a segment
of the index, so a version holding rows and no segment for a declared column
would match with a bare tokenizer (no lowercasing, no stemming). A table's
first rows and an overwrite load (an overwrite drops every index) produce such
a version, as does a schema evolution that adds a full-text column; when the
committed version holds no segment for a declared column, the gateway chains
an untrained, certified segment (an empty fragment bitmap, no postings) in a
second detached commit under the same witness and returns that version to
pin. The gateway decides this before the commit from the base version's index
metadata and the effect's operation, as Lance's manifest build decides (an
overwrite keeps no index, an index commit swaps the segments it removes for
the ones it adds, and any other operation keeps a segment of every index whose
column remains), resolving each column by field id in the schema the version
will have, so a renamed column keeps its index; Lance's commit loads the same
metadata, so the check adds no storage request. Schema apply declares a
full-text `@index` it adds to a table it does not evolve the same way, beside
the contract. The index writer builds postings where no segment covers a
fragment, and the branch-merge insertion proof steps over a declaration link,
which moves no row. The system-column upgrade keeps every index and declares
none.

Schema apply changes an existing table's columns by metadata-only Lance
commits (`TableStore::stage_schema_evolution`). Renamed and dropped columns
commit as one detached `Operation::Project` of the table's pin, the surviving
columns keeping their field ids, metadata and indexes; added nullable columns
commit as a detached `Operation::Merge` over the unchanged fragments, with
field ids above every id the data files reference, which fragments that lack
them read as null. Tables with both kinds chain the Merge on the Project,
which can also rename a field onto a name another field vacates. The pin names the tip; either
way the table publishes one logical version past its published version. No
data file is written and no row or Blob payload is read, so the apply's memory
and I/O do not grow with the rows or payload bytes the table stores; they
still grow with its fragment, schema and index metadata, because planning
walks the fragment inventory, the Merge carries it and each detached commit
serializes it. Every surviving index keeps its coverage, and a stored external
Blob descriptor, ranged or not, is never rebuilt. A dropped column's values
stay in the data files until the next optimize rewrites every fragment holding
them (above); `cleanup` then deletes the old files once no retained version
references them. The collector retains every live branch's head and creation
point and every tagged version, so a branch created before that optimize keeps
the old files, merged or not, until it is deleted. Every evolved table's
commits are planned once, from its manifest, before the first effect, and the
effects stage exactly that plan, each step checking that its base has the
columns the previous step left. A column whose type or nullability would change refuses at
planning; the schema planner emits no such step. The physical column order
follows the catalog.

An added type uses its identity-derived path, which a retry derives
again from the accepted allocator. Retry preserves that path and every
existing version. It can reuse an original empty, stable-row-ID version-one
Create with the desired physical schema. If that original Create has another
schema from an uncommitted attempt, it stages an empty detached Overwrite
based on version one. The replacement publishes at logical version 2 with its
detached version, transaction UUID and `last_linear_version = 1`, against
expected absent table version 0. Fresh or matching original Creates remain
logical version 1; nonempty or otherwise unqualified leftovers refuse.

One main-branch manifest CAS publishes the table delta, graph-lineage change
and replacement contract row. A competing stale attempt cannot delete an
existing table path; the final CAS decides publication. A pre-publication
failure leaves the previous contract and graph visible. After publication,
both are complete and only the disposable in-memory view may need refresh.
The system-column upgrade uses the same publication
boundary. See [Schema contract in the manifest](../rfcs/2026-09-30-schema-contract-in-manifest.md).

`prepare_schema_apply_as` binds the canonical root and schema identity domain,
exact main-branch authority, numeric manifest base, desired contract, actor and
a preallocated intent nonce before table effects; the published commit id
`hb1.<block>.<slot>.<nonce>` wraps that nonce, so a lookup by the intent names
the commit through `commit_id_answers`, never by equality. Preparation supports a
read-only handle: it captures authority and plans, without issuing native writes.
`apply_prepared_schema_as` rechecks that authority and the current policy under
the existing gates. Intent version 2 uses `ExactGraphVersion`: a base at `M` can
publish only at `M + 1`, and metadata-only contention that preserves graph HEAD
still refuses rather than rebasing. Version-1 intents are rejected. An effectful success
returns the operation's own `GraphCommit` and contract identity, not a later head
observation. The prepared
value is execution input, not an authorization grant or a distributed writer
fence.

A schema no-op requires the exact source and accepted contract. Changed comments
or formatting publish a replacement contract and lineage once while preserving
every table pin. An empty migration plan alone cannot certify the desired
source. The ordinary apply API uses the same preparation, execution and
exact-version rule, including refusal on head-preserving metadata contention.

`reconcile_schema_apply_as` only reads retained, exact publication evidence and
returns `Committed`, `NoOp` or `Unknown`. It checks the single candidate manifest
version immediately after the prepared base, without walking history. Missing
evidence, including metadata-only interposition, stays unknown; a no-op requires
the exact captured base still to be current. Reconciliation neither applies the
schema nor authorizes replay. Callers still own durable intent recording,
evidence retention and fencing the previous owner before they can establish
terminal non-publication.

For a durably accepted invocation, `prepare_schema_settlement_as` issues a
separate neutral lineage intent bound to that original and its one `M + 1`.
The caller persists it before `settle_prepared_schema_as` can publish its fence.
A verified occupied candidate or exact fence receipt proves `NotPublished`;
missing evidence remains `Unknown`. A stale no-op certificate is `NoOpRefused`.
Settlement never replays the original schema, authorizes adopting a foreign
contract into the achieved projection, or proves accepted native I/O has stopped. Prior-owner quiescence, current policy,
exclusive admission and protected evidence remain caller obligations. These
engine boundaries do not enable online server activation; the deployment
protocol remains in the
[server runtime RFC](../rfcs/2026-09-29-server-runtime-and-online-deployment.md).

Branch merge follows it too, table by table. A table the target has not
changed since the merge base is a pointer switch on every target: the
target's registration takes the source's pin, and the merge stages no fenced
insert, no keyed update and no payload copy; external blob descriptors stay
external. Main keeps its own registration after an empty source delta, and
for a source table on a pre-v11 fork it applies the delta as a detached chain
on its own lineage. A table both sides changed opens at the target's pin, on
main as on a named branch, and every chunk of the bounded ordered diff
commits as a detached version of the previous chunk (one link per chunk,
within the merge's transaction ceiling); the target publishes once, with each
chained table's pin naming the target's version plus the chain's link count
as its `published_dataset_version` and the chain's tip as its
`staged_version`. The
pure-insert proof walks the branch's commit chain by `read_version` links
from the source pin back to the base pin (`try_proven_pure_insert_history`,
`proven_chain_fragments` in `exec/merge.rs`). The source pin is the
captured one the merge-input tag retains: a write to the source table after
capture does not refuse the merge, while a source table whose identity, path
or native ref changed does (`revalidate_proven_pure_insert_source`).
Lineage candidate discovery (`plan_lineage_merge`) compares the base and side manifests and walks no
chain. A failure anywhere before publication leaves the target untouched
and the chain as unpublished staging; a target that advanced meanwhile
makes the merge lose its manifest CAS and return the ordinary conflict.

Existing-table constructive transactions stage independently with bounded
concurrency. The `stage_write_concurrency` session setting (`process` scope,
range `1..=64`; process default `OMNIGRAPH_LOAD_CONCURRENCY`, an invalid or
`0` value refusing startup instead of running the default) selects that
width for both loads and constructive mutations
(default 8), and inside one `load csv`
overwrite the number of Lance writers (`TableStore::stage_overwrite_batches`
cuts the batches at Lance's file target into contiguous chunks, runs one
`execute_uncommitted` per chunk with that many in flight, and joins the
chunks' fragments in chunk order into the one `Operation::Overwrite`, so the
files and their order are those of a single call), and the most partitions of
its `CsvSourceExec` (the planner's `max_partitions`, one per 8 MiB of source
up to this width; the resolve pass cuts the capture on record ends into
slices, each partition claims the next slice from a shared counter, tags its
batches with the slice index, and `ValidateExec` drains every partition and
sorts the held batches by slice before judging them, so the rows reach the
sink in source order and a refusal names the lowest failed slice's record).
Delete transactions remain serial. The setting changes only
fragment preparation: every participant still commits detached and crosses
one graph-manifest publication.

The D2 rule keeps one mutation query constructive (insert, upsert, replace
or update) or destructive (delete). Compose mixed work through separate
mutations, or through a branch when a later merge must expose one combined
result.

## Keyed writes

Every graph table has exactly its non-null system id column (`__id`; `id` on
a legacy-vintage graph) as Lance's unenforced primary key; `id` below names
that column. Production strict insert and upsert route through the sealed,
exact-`id`, filter-bearing MergeInsert adapter:

- strict insert probes the pinned parent and returns `KeyConflict` for an
  existing ID;
- upsert replaces a matched row whole (its source is the full catalog row,
  an omitted nullable property null, Blob and vector included) or inserts,
  without changing modes on retry. With an id
  BTREE it first runs the strict insert's exact-id probe, while the fragments
  the BTREE leaves uncovered times the source ids stay within one keyed batch
  (8,192), since Lance plans the probe's `IN` list once per uncovered
  fragment. Rows all new stage through the absence-proven insert writer; rows
  all present stage as a known-present update only while the BTREE covers
  more fragments than it leaves and those uncovered fragments' recorded
  data-file sizes are known and total at most 1 MiB
  (`KNOWN_PRESENT_TAIL_MAX_BYTES`): that indexed merge scans each uncovered
  fragment for every source column (Lance 13), so the fragment rule bounds
  its requests and the byte budget bounds its bytes whatever the row width.
  A mixed batch takes the same indexed merge under the same tail rule when
  the planner's lookup price favors it (`choose_keyed_merge_route`: the
  batch's keys times `BTREE_PAGE_ROWS`, 4,096, below the table's rows, since
  an index lookup reads a whole page per scattered key). Lance 15 builds the inserted-row key filter
  on the indexed route as on the join (lance-format/lance#10606), and
  `validate_exact_id_filter` refuses a staged merge whose transaction lacks
  it. Otherwise the upsert takes Lance's
  full-table merge join (`use_index(false)`), which builds the same filter;
- an `update` whose predicate has `<key> = v` on a single String `@key` adds
  the derived `id = v` conjunct to its match scan when the table has an id
  BTREE, as a node delete does, so the scan reads the index;
- a bare Lance Append is not a production graph-table write;
- the three keyed statements (GQ 3 RFC, "Keyed writes") and the load modes of
  the same names map onto these two adapters. `insert` is the strict insert:
  a key the write staged earlier is refused from the pending image, a
  committed one by the probe, and when another statement made the table an
  upsert, the ids `insert` staged there (`PendingTable::strict_ids`) are
  probed against the pinned table before staging; `KeyConflict`'s message
  carries `KEY_CONFLICT_FIX`, which names `upsert` and `replace`. `replace`
  is the whole-row upsert above. For `upsert`, see [keyed input and omitted
  properties](#keyed-input-and-omitted-properties) and the storage-cost
  cases in `crates/omnigraph-dst/cost_table.txt`.
- an `update` stages only the rows whose assigned values differ from the
  matched row under the fixed value order (`rows_that_change`), so one that
  changes nothing stages nothing and publishes no commit; an unchanged
  `upsert` or `replace` still publishes, since proving it unchanged would read
  the named (or every) column of the stored row;
- one table's keyed input is bounded to 8,192 rows and the effective
  `write_max_bytes` (default 32 MiB) before its data is staged.

Insert/update mutations and keyed `insert`, `upsert` and `replace` loads also cap the sum of
retained row data across tables at `write_max_bytes`
(`retained keyed batch bytes per operation`). Admission starts with
`get_array_memory_size`, subtracting only typed logical Blob payload buffer
capacity. Offsets, validity, URI descriptors and ordinary columns remain in
the row account; shared buffers may be counted more than once. Logical Blob
payload lengths have an independent allowance of the same size. Payload
accounts count logical payload lengths; builder over-capacity (up to about one
third) is outside them. Pending-aware
update scans charge both accounts, including their initial pending input.
Every batch such a scan keeps passes through `PendingScanAccount::retain`,
the account's only batch charge, which copies its rows into buffers of their
own before charging them: a Lance scanner batch can share buffers with rows it
does not contain, and admission must not depend on the rows stored beside a
match. A cumulative account always charges a compact copy; a per-candidate
check may keep an uncopied batch that already fits. Because `retain` always
copies, a row-rewrite trial in `scan_update_matches` briefly holds the carried
columns twice: the admitted scan it keeps for the column-patch fallback, and
the charged copies of the whole rows. Its peak can therefore reach about twice
the write budget, although each account still stops at one budget. That bound
is the trial's, not the whole scan's: when no Blob column is omitted, the
match scan itself keeps the matched rows whole, vectors included, before the
trial runs, and admission charges only the carried columns, so the number of
matched rows times the vector width bounds that memory, not the budget. A
refused copy is also made before its refusal (`retain` copies, then charges),
so a trial can pass the budget by one batch before it falls back to the patch.
The keyed parse spool separately caps its row estimate and decoded Blob bytes.
Inline and copied external payload lengths are admitted together before GETs;
materialized row and payload accounts are checked again before staging.

Delete mutations, cascades and Overwrite's removed-ID detection stream matches
under one `write_max_bytes` removed-ID allowance per operation, charging each
ID's UTF-8 length plus one 24-byte `String` slot before copying it. A delete's
id scan also returns each matched row's address at the table's pin, and
`stage_all` writes the deletion vectors for exactly those rows
(`TableStore::stage_delete_rows`, Lance's `DeleteBuilder` after its scan), so
a deleted table is scanned once; addresses from another version than the
reopened pin take Lance's scanning delete. A delete statement's scan leaves
out the rows at the addresses earlier statements of the mutation recorded
(`recorded_row_addrs`), so statements that overlap count and record each row
once, and no scan's filter grows with the statements before it. A node removal reads each edge
table that references the type for the edges touching its removed ids (the
delete cascade, and the retained-edge check of an Overwrite, `load csv` or a
merge) through `validate::RemovalEdgeReads`. Lance gives every fragment that
no index answers a pushed filter on its own copy of the filter, built before
the scan reads. So the plan pushes the ids to every fragment, 8,192 per
filter, only when a BTREE on each probed endpoint covers the table, or when
one filter holds every id and the uncovered fragments times those ids stay at
most 8,192; otherwise it probes the covered fragments and reads the uncovered
ones once, whole, matching their rows against the removed ids in memory
(#1442). A node delete whose predicate has
a `<key> = v` conjunct on the type's single String `@key` also filters on the
derived id when the pinned table has an id BTREE, as the read planner's key
narrowing does. Mutation validation reads the write's pinned base through the
shared session and the held-handle cache keyed by each exact pin. Overwrite
runs that detection only when its plan's `removal` is `scan`, a populated node
target an edge type references; under `none` it detects and charges nothing.
Overwrite's bulk input is not subject to the keyed aggregate row/batch limits.
These are representation limits, not a combined allocator/RSS budget; native
scan buffers, conversion copies and validation's derived state are outside them.
The captured `WriteBudget` also supplies `FileWriterOptions.data_cache_bytes`
for absence-proven strict inserts and staged overwrite batches. Lance divides
this accumulation target by top-level field count. At the default 32 MiB,
fewer than four fields receive a higher threshold than Lance's native 8 MiB
per field, and more than four receive a lower threshold. A field flushes after
an incoming array crosses its threshold. Nested encoders can each hold a
share, and concurrent table writers each receive the target. Buffered slices
keep copying enabled. These writes retain the existing dataset's V2_2 format
and set no encoded-page-size bound. Native merge-insert does not expose
writer options, so upserts and known-present updates retain native buffering
defaults.
Refusal precedes the current
operation's fragment staging and publication, though writable open may have
completed earlier schema work and a load may already have created its branch.

An insertion-only transaction may carry the internal
`omnigraph.insert_absence = "v1"` certificate after its absence and physical
shape are proven. Branch merge accepts the shortcut only across a complete,
contiguous, structurally valid history. The certificate is an optimization
capability, not an authenticity mechanism; unfamiliar or cleaned history falls
back to the general merge.

### Keyed input and omitted properties

The write contract (`write:1`, `write:2` and `write:5`) distinguishes an
absent field from an explicit null. The loader and mutation executor record
presence before normalizing sparse input. `exec::upsert` selects missing
cells by exact id from the attempt’s pinned table. Ordered statements first
consult the pending row. A full input avoids this lookup. A statement groups up to
`KEEP_OMITTED_RUN_ROWS` rows per lookup. A load tracks field presence per
record so an explicit replacement never reads the Blob it discards. Required fields are checked on the result.
A whole-row fill refuses a stored external reference before payload I/O.

The final image goes through the ordinary judge and one staged transaction
per table. Strict inserts check earlier pending rows. When another statement
makes the table use the upsert adapter, one batched probe of the original
strict ids checks the pinned base too. A retry recomputes the fill and the
probes. A single node upsert can use the column patch below on a match.

### Column-patch updates

An `update` that assigns no Blob, leaves at least one Blob or fixed-width
vector column unassigned, omits no column that a key or uniqueness group
names, and is the only statement of its mutation writing the type (no other
write can join it in the table's one keyed write) may stage a column patch: `KeyedWriteSemantics::KnownPresentColumnPatch`, Lance's
`MergeInsertWriteMode::RewriteColumns` with `WhenNotMatched::DoNothing`. Its
source is `id` plus the assigned columns. Lance attaches one data file per
touched fragment holding those columns for every row of the fragment,
tombstones their older copies, and never reads or writes the other columns.
Rows keep their fragment and stable row id; Lance restamps the patched rows'
`_row_last_updated_at_version` with the read version plus one, as a row
rewrite does. An omitted legacy (non-v2) Blob, or a vector of non-primitive
items, sends the update back to whole rows.

`TableStore::scan_update_matches` decides per update, from one scan of the
carried columns (every column but the unassigned Blob and vector columns) with
`_rowid` and `_rowaddr`. A patch writes the touched fragments' rows times the
source row's bytes; a row rewrite reads and writes the matched rows whole,
their carried columns, vectors and managed Blob payloads (`UpdateWriteCost`).
An index on an assigned column adds one read of that column over the touched
rows to the patch's cost, since the patch withdraws every touched fragment
from that index until the next reconciliation. The cheaper one wins, taking
the omitted columns' descriptors and vectors by `_rowid` only when the carried
columns and vectors alone do not settle it. A stored external reference in an
omitted Blob selects the patch, which keeps it without reading or refusing it.
On a table whose omitted columns are all vectors, the scan reads the vectors
too, so a row rewrite reads exactly what it always did. The pending batch
keeps the carried columns, which validation reads (key and `@unique` groups,
value constraints); staging cuts the source from it.

The choice is a physical plan decision and never decides the outcome. The scan
charges the carried columns, which both modes hold, and a row rewrite that
would exceed the write budget (its carried Blob payload, or its whole rows at
`append_batch`, the one check over the batch with its assignments applied)
takes the patch, which then fits. Payload lengths come from the descriptors,
so that overrun is found before a payload is read. A mutation that writes
another table shares one write budget with the update, and a row rewrite's
charge would decide that table's admission, so there the update always
patches. A filtered scan returns matched rows as slices of a batch decoded
from their fragment, and a slice pins its parent's buffers, so the scan copies
each batch of matched rows into buffers of its own before charging or keeping
it: the charge is the matched rows' own bytes, not those of the rows stored
beside them. What remains is Arrow's fixed bookkeeping for each scan batch,
about a hundred bytes per carried column. The number of batches follows the
remaining budget and Lance's batching, not the rows stored beside the match.
An index on the assigned column or the fragment a row shares therefore changes
cost, never whether the write is admitted
(`write_max_bytes_update_carried_blob.gqt`).

A patch may withdraw touched fragments from an index on an assigned column
while they stay in the manifest, and the index keeps its old entries for them.
That is safe while a lagging index is rebuilt whole (`stage_index_fold`, the
"Index segments" fence in [lance-fences.md](lance-fences.md#index-segments)). An incremental reconciliation
that adds a delta segment over a patched fragment must treat the fragment as
moved, excluding the older segments' entries for it, or the stale entries pass
the coverage mask.

Lance writes the assigned columns and lists them in `fields_modified`. The
join key stays in its existing file, and the key index keeps its coverage. A patch carries no inserted-row
filter and no insertion-absence certificate; the branch merge's pure-insert
proof treats it as an ordinary update. The change feed derives an adjacent
patch commit by row identity (`candidate_scan::interval_candidate_plan`)
rather than the touched-fragment suffix, which a patch leaves empty. The old
copies of the patched columns stay in the fragment's earlier data files until
a compaction rewrites the fragment, as a row rewrite's deleted rows stay until
their deletions are materialized. Dropped-column erasure is unaffected: the
newest copy of a column lives in a file that lists it, so a drop still marks
the fragment for `optimize`.

Full-text builds stage an artifact-scoped analyzer certificate before their
CreateIndex metadata is published. The explicit rebuild uses this same writer;
it does not rewrite retained snapshots or add a separate migration publisher.
See
[full-text compatibility](lance-fences.md#full-text-compatibility).

## Branch writes on inherited tables

A named graph branch reads the exact table version its `__manifest` lineage
inherited from its parent. Its writes stage detached on that inherited
dataset and native ref, from the inherited pin; the registration's
`native_dataset_branch` stays what it inherited, and no per-table fork is
created for a graph branch. Two graph branches writing the same table
produce two detached chains in one dataset; neither moves a HEAD, so they
cannot conflict, and each branch's `__manifest` lineage names its own chain.
Ownership of a table version is that lineage, never a native ref name.

A table fork a branch created before v11 (native name
`fork.{owner incarnation ULID}.m{base manifest version}.{graph commit ULID}`,
or `legacy` in the incarnation position) stays valid: a registration that
names it as `native_dataset_branch` opens there, a later write on that graph
branch stages detached on the fork, and
`TableVersionMetadata.table_fork_owner` still records its owner. `cleanup`
reclaims a fork no registration references once the graph branch incarnation
in its name is gone, and keeps a generated name it cannot parse.

Branch deletion starts no background table reclamation. At or above format
18 it publishes a tombstone on the branch's own chain, settles the branch's
history, and retires the row on `main`; the tree stays for `cleanup`, which
reclaims every tree no live row names and keeps what a kept tree's
`base_paths` reach, so required physical parent history and imported
merge-base records stay readable while a live branch needs them. Below the
stamp it records retirement metadata on the exact native `__manifest` ref
and archives its `BranchContents` inside the native tree. The marked ref keeps
that history addressable. Cleanup checks dependencies before reclaiming the
ref, tree and archive together. Delayed staging is
judged by a complete live-identity inventory after the table listing, with
final validation of the graph and tag capture before deletion. Cached write
admission checks the branch's identifier (the row's, or the ref's with its
retirement metadata) through the existing lookup, with no additional storage
request. Branch enumeration reads `main`'s rows, no request on a held `main`
and otherwise a probe of `main`'s head and a read of its latest version when
the head moved; below the stamp it reads active refs. Creation does not scan retired
histories.

A detailed listing (`list_graph_branches_detailed` in `omnigraph-catalog`)
derives every field from the same authority and writes nothing: each live
row (`parent`, `parent_version`, `created_at`; below the stamp the ref's
`BranchContents`), the head row of the branch's latest `__manifest` version
and, once the branch has written a commit, the head row of its clone at
`parent_version`, the commit it started at (a start at a past commit clones
that commit's version, so the same read answers it). A row whose tree is
absent lists its branch as not ready, with no head; a tree whose head carries
a tombstone lists its branch as retirement pending. It reads no lineage, so
its cost per branch is flat in history (`branch_control_cost.rs`). The
collector keeps each live branch's
oldest own `__manifest` version (`retained_versions` with `keep_base`), which
is that clone; a reclamation that dropped it would lose the start.

Stable table/incarnation identity, not `table_key`, determines whether a
registration, rename, tombstone, or pointer belongs to the same lifetime.

## External Blob inputs

Blob URI admission is part of preparation. The graph's
`ExternalBlobPolicy` defaults to deny; served graphs retain only server-safe
bases. The adapter normalizes and coalesces authorized sources, bounds selected
reference count and URI metadata, probes each source once, and charges selected
payload ranges before reading bytes or staging any effect.

Overwrite can preserve an allowed external descriptor through Lance
`WriteParams`. Keyed writes and row-writing merge paths materialize selected
external bytes under the operation's `write_max_bytes` Blob payload budget because Lance's MergeInsert
surface has no equivalent reference-preservation hook. A pointer-only branch
adoption does no source I/O. An update never reads the Blobs it assigns; a
column-patch update keeps every other Blob unread; in a whole-row update a
carried stored external reference the policy refuses fails as
`StoredExternalBlobDenied` before effects. See [blob.md](blob.md).

## Failure outcomes

| Observation | Outcome |
|---|---|
| Parse, validation, policy, limit, or authority failure before effects | Typed error; no graph movement |
| Authority movement before effects through publications that changed no row (optimize, index builds) | Carry the attempt over them: re-anchor on the current head, rebase each moved staged table with Lance's resolver; when Lance refuses a table, send the attempt back |
| Any other authority movement before effects | Discard the complete attempt and prepare again from the request under the writer gates, whatever the write's kind, boundedly |
| A later attempt of a write that selects existing rows sees another branch incarnation or accepted schema than the first, or any write reaches the bound | `ReadSetChanged` |
| A publish or a claim on a branch whose writer epoch is not the one its process asserts | `WriterFenced { held, read, current }` before the manifest put; never retried; the process's holder for the branch is cleared, and a publish's detached staging stays unpublished for the collector |
| Exact duplicate on strict insert | `KeyConflict` |
| After a detached commit lands, the store no longer holds an object it added, or dates one more than the collector's unverified-object age before the commit's manifest | `StagedObjectExpired` (served as `staged_object_expired`, `action: retry`) before publication, `Unpublished`, not prepared again; the detached version is unpublished staging. `cleanup` reclaims an unnamed staged file only once the store dates it past that age before the run listed the manifests, so a file it may collect is never published. The check is one HEAD of the manifest and of each added file, and one listing of each added index segment and, on a table with Blob columns, each added data file's sidecars, issued together (`TableStore::commit_staged_detached`, `collector::verify_staged_objects`). A served cluster refuses `cleanup` while it serves, so today a served write pays this round trip for a hazard it cannot meet; it stays because writes served through maintenance (`D8`) will meet it, and the store's clock, unlike a monotonic one, counts a suspended process's time |
| Mutation, load, Blob write, merge or optimize fails before publication, after detached effects | Typed error; no graph movement; the detached staging is unpublished and the collector reclaims it once its recorded authority is gone. The table store marks an opaque error (storage, I/O, internal) of a staged write or a detached commit `CompletionEvidence::Unpublished` at the source, and the mutation, load, Blob, merge and optimize writers mark the steps between (an optimize table's own failure, `BeforeEffect` in planning and `Unpublished` in staging, fails only that table), so a server does not treat that logical error as uncertain; native storage settlement is checked independently, and a typed refusal keeps its shape |
| A manifest request no re-issue settles | The write is reported in doubt and nothing records it. The version is created only if absent, so the request lands before the branch's next publication or never: that publication either loads it as the head and builds on it, or takes the version first, after which the late request fails its precondition (a race between the two is the ordinary version-CAS retry). The attempt's detached effects stay unreachable unless it lands, and the collector keeps them while their recorded publication authority is current |
| The publisher fails | Every publisher failure carries its evidence. Its reads, preparation and history archiving, and a manifest request that was never sent (a failed transaction-file put precedes it) or that the store refused outright, are `Unpublished`. A manifest request with an ambiguous answer is re-issued unchanged by the dataset's commit handler until the store answers it; Lance reads a held version back by its transaction. Lance deletes the attempt's transaction file only on a missing version the commit's own request record calls definitive, so a request that may still land keeps the file its manifest would name. A version that may hold the commit after that is read back, and only an outcome the read-back cannot settle is reported in doubt |
| Schema apply or the system-column upgrade reports an error after proven publication | `RecoveryRequired` can name the committed outcome; its tables and contract are durable, and refresh/reopen rebuilds only the in-memory view |
| A foreign linear commit lands above a table's `omnigraph.last_linear_version` | No read or write resolves it and nothing adopts the commit; the collector deletes neither its manifest nor its files and lists it under `foreign_versions`, which `cleanup` reports per table |
| A sidecar from a build that predates detached commits is present | A read-write open refuses until that build has resolved it |
| `commit publish` of an unpublished commit whose target head moved past its captured parent, or whose target incarnation is retired | `PreconditionFailed` naming the captured parent and the current head, or not found; the proposal stays retained until `cleanup` releases its expired tag |
| `commit publish` or `commit drop` of a published commit id | Publish answers the established published commit; drop is a conflict |
| A proposal tag's creation or deletion reports an ambiguous result | The tag is read back: a matching tag is success, a differing tag an integrity error, an unavailable readback `manifest_publish_in_doubt`. After a proposal or unattached snapshot tag is created, a failed authority probe remains in doubt even if rollback deletes the tag: an earlier conditional create may recreate it. Only proven expiry of the captured authority makes that refusal definite |

The `Unpublished` annotations cover the named writer envelopes, the table
store's staged-write and detached-commit sites, and every publisher failure
whose manifest request cannot land. Other opaque schema and maintenance
preparation errors without completion evidence remain uncertain. A
post-publication `RecoveryRequired` or an uncertain publication is never
changed into definite non-publication by these annotations.

An acknowledgement is returned only after the manifest commit is durable and
visible; for a write `as commit`, after the proposal tag is durable and the
captured target authority was re-probed unchanged.

## Policy and attribution

Every public mutating `_as` entry point enforces its Cedar action/scope/actor
gate in the engine. The trusted server resolves the actor; direct embedded
callers must pass one when a policy checker is installed. Actor attribution
travels with the pre-minted graph lineage and is published with the same
manifest CAS.

Maintenance has no actor-less public form. `optimize_as`, `ensure_indices_as`,
`ensure_indices_on_as` and `rebuild_full_text_indices_on_as` check `maintain`
on the branch they maintain, `main` for optimize. `cleanup_as` checks `reclaim`
with no branch.
`forbidden_apis.rs::maintenance_entry_points_take_an_actor` keeps every
registered maintenance surface an `_as` form with an `actor` parameter.

Bearer authentication (`401 unauthorized`), the HTTP contract check
(`400 api_contract_mismatch`) and policy (`403 forbidden`) refuse a served
write only before its first durable effect. The server runs
the first two as middleware ahead of graph resolution, each write handler
authorizes before admission, and each engine `_as` entry point calls `enforce`
before it stages anything; a load's implicit fork checks `branch_create` before
the fork, and nothing after it checks policy. A refusal that follows an effect
answers a success with details instead, as the source deletion of
`branch merge --delete-branch` does. The CLI relies on this order: it reports
those three refusals with `effects: none`. `ApiError::from_omni`
cannot tell an early `OmniError::Policy` from a late one, so an `enforce` call
after a durable effect would make that report wrong. The server's
`auth_policy::signed_identities_obey_current_policy_and_attribute_writes` and
the CLI's `system_remote::remote_policy_enforces_branch_first_cli_workflow`
check that denied writes leave the graph unchanged.

## Maintenance of this protocol

A new writer must:

- declare its complete authority token and effect set;
- use the shared gate order and publication primitive;
- check policy before its first durable effect (see
  [Policy and attribution](#policy-and-attribution));
- stage every table effect as a detached commit of the pin, carrying the
  staged-against properties (and `omnigraph.deleted_ids` on a delete), and
  publish the pins in the one CAS; nothing follows the CAS;
- add its windows to `detached_commit_matrix.rs` and its crash cells to
  `failpoints.rs`;
- join the durable-call/source guards in `forbidden_apis.rs`;
- prove bounds and crash windows at the owning layer.

Design rationale and rejected alternatives live in
[RFC: Detached-only tables](../rfcs/2026-09-21-detached-only-tables.md),
[RFC 0067](../rfcs/0067-detached-table-commits.md),
[RFC 0022](../rfcs/0022-unified-write-path.md),
[RFC 0023](../rfcs/0023-key-conflict-fencing.md), and
[RFC 0028](../rfcs/0028-stable-schema-identity.md).

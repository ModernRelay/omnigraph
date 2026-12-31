---
rfc: "2026-12-21-large-managed-blobs"
title: "Large managed Blobs"
track: maintainer
status: draft
implementation: in-progress
authors:
  - Codex
created: 2026-12-21
updated: 2026-12-28
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - A graph encoding and keyed writer preserving references, stable IDs and conflict evidence
  - Detached graph collection and publication races on each supported store
  - Bounded delivery of complete change images through the SDK, HTTP and CLI
  - A graph compatibility fence enforced by old readers, writers and collectors
---

# RFC: Large managed Blobs

## Summary

Allow one raw Blob PUT to exceed the graph's materialized write budget.
Stream the bytes once into a fresh, immutable object. Publish
its descriptor through the existing mutation transaction. Subsequent writes
that carry the value forward reuse its reference. A change to a caption
must cost the same whether the attached document is 40 MiB or 10 GiB.

Keep raw PUT at the smaller of 32 MiB and `write_max_bytes` until
the entire lifetime works, including changes, branch merge and
reclamation. Prefer native Managed references and the
existing keyed update on V2_2. The [merged Lance changes](#merged-lance-replay)
let an isolated engine build stream a new value through this writer and
preserve the other cell's range. The [released dependency](#released-dependency-controls)
still materializes the row. Keep the [graph-owned object experiment](#graph-owned-objects-on-stock-lance)
as a control. Independent Managed writes are disabled. The
[graph publication tests](#managed-objects-through-graph-publication)
use a separate build and disposable tables.

| Decision | Evidence and remaining work |
|---|---|
| Keep the current raw PUT limit | [Streaming export and comparison](#bounded-reads-on-the-released-dependency) work in ranges. The released row writer still materializes sibling values. [Prepared pages](#collecting-a-prepared-page-within-a-byte-limit) address a separate cost. The [merge](#merging-selected-rows) and [change delivery](#delivering-a-page-with-two-large-images) experiments use isolated builds. |
| Stream once into the table's scoped store | [Multipart admission](#multipart-admission-and-lost-replies) depends on the actual writer. [Scoped uploads](#scoped-upload-through-a-detached-edit) and [raw PUT](#raw-put-through-the-compiled-cli) work in a disposable graph. Qualify provider lifetimes and storage quotas. |
| Select logical cells on each attempt, then prepare references | [Copying a selected range](#copying-a-selected-range) preserves sharing. The [query experiment](#selecting-cells-in-a-query) reselects after a concurrent compaction and checks exactly which rows left the table. [A registered base](#registered-bases-and-ownership) alone cannot protect the object. |
| Trace exact ranges from the graph's retained roots | [Physical summaries](#physical-summaries-and-deleted-rows) include masked rows. [Ownership during cleanup](#ownership-across-cleanup) requires a continuous handoff under the graph gates. |
| Qualify the dependency and enable Managed writes separately | [Migration checks](#lance-migration-review), [the replay](#compatibility-and-cost-replay) and [GQ 3](#rechecking-the-query-revision) cover behavior outside Blob storage. Test [actual row reads](#reading-table-pins-across-builds) and [search results](#replaying-the-same-text-query) alongside the [graph stamp](#refusing-old-graph-clients). [Compatibility](#compatibility-and-reversibility) requires every older collector to refuse first. |

## Motivation

[Acquire and Sync](../dev/workload.md) bring in documents and subsequently
edit their metadata. In a local Omnigraph 0.18.1 graph, adding one byte to
a second Blob beside a 32 MiB value failed the operation's decoded byte
check. Raising the write budget to 128 MiB let a two-byte edit through and
left two byte-identical 32 MiB files across the two versions. The process
peaked at 223 MiB RSS. A 32 MiB plus one byte PUT still failed.

The problem compounds across edits and branches. A larger request allowance
alone leaves both costs intact. The workload stays the same. Large individual
documents are the case addressed here. Bulk JSONL and keyed row counts retain
their existing limits.

## User and operational behavior

Keep the logical [Blob API](../user/blobs.md), including existing-entity
selection, conditional writes, null versus empty, exact receipts, range
reads and opaque version-bound ETags. The target design streams both
regular files and stdin. The [current implementation](#implementation-status)
spools stdin before dispatch. A complete embedded value can transfer
its buffer directly. No client can name a physical object or supply
a prepared descriptor.

Propose one operator ceiling, `blob_max_bytes`, for raw PUT alone. An unset
ceiling preserves today's smaller of 32 MiB and `write_max_bytes`. Explicit
configuration on a capable graph permits a larger individual value. Apply
the same process policy to direct and served writes. A remote CLI sends a
known length when available and respects the server's refusal. No request
override can raise the ceiling. Keep JSON, base64 and external URI policies
unchanged. A graph must remain readable, editable, mergeable and reclaimable
after the operator lowers the ceiling.

Refuse an oversized declared length before reading. Count actual bytes with
checked arithmetic even when length is absent. Refuse the first excess byte,
a truncated body, deadline expiry or failed finalization before publication.
Preserve the existing structured size error and HTTP 413. A disconnect during
body receipt aborts ingestion. Once the server admits the completed write,
the server owns it through settlement even on disconnect (`write:7`).

## Design

### Ingest under bounded admission

1. Authenticate, check branch permission and resolve the selector against
   one snapshot before charging storage. Bind stable table, incarnation,
   property, branch and entity identities. Reject an already failed
   precondition early. Hold no graph publication gate across the transfer.
2. Acquire ingress capacity before polling the body. Bound concurrent uploads,
   bytes in flight, outstanding storage parts and total staged bytes globally
   and per actor. Charge known lengths up front against storage quota.
   For unknown lengths reserve storage for the next part before accepting
   it. Reserve the full writer memory window up front using the declared
   length or the admitted maximum. Refuse on exhaustion without waiting
   indefinitely while holding partial capacity.
   Apply the body deadline and propagate cancellation to the storage writer.
3. Keep small values on the current path within a bounded prefix. On overflow
   write the prefix and subsequent chunks in order to one fresh object in
   the destination table's native Managed namespace. Count the prefix against
   the same memory reservation. Use the scoped store and a Lance-supported
   path allocator. Finalize once. Verify durable completion, exact stored
   length and transfer integrity before constructing any reference. Never
   reuse a key after abort or ambiguous completion.
   Select the path from bytes observed, independent of Content-Length.
   Both paths use the same reference-preserving row writer. In particular,
   a one-byte PUT beside a large document must never fall back to decoding
   that document.
4. Transfer capacity ownership to the existing admitted write. Revalidate
   permission, selector identity and If-Match on the actual mutation base.
   A retry starts with a fresh snapshot and repeats these checks. Only a
   sealed immutable upload still bound to the same destination can be reused.
   A changed incarnation refuses. Release ingress memory as buffers drain.
   Abandoned bytes count against storage until reclaimed. Include outstanding
   multipart uploads in provider abort and expiry tests.

The peak memory bound includes prefix, transport frames, storage SDK queues,
writer copies and validation state. Bound each queue by bytes, cap parallel
parts and stop polling when full. Track active and abandoned bytes separately
from resident bytes. Reconstruct outstanding storage from the store on restart
before admitting more work. Start with one part in flight. Increase parallelism
only against measured throughput and memory. A size limit alone offers no
protection against repeated abandoned uploads.

### Keep payloads out of row execution

The storage adapter accepts a new verified object or a reference resolved
from a protected source snapshot. Only that adapter can create a trusted
reference. Both resolve to a canonical storage base, immutable key, offset
and length. Validate range arithmetic and exact base ownership. Preserve the
base across branches. If reuse crosses an unsupported base, stream a bounded
copy into a fresh destination object or fail before publication. Never widen
a range, classify a Managed path as external, or fetch an external URI
through this mechanism.

Teach the descriptor decoder and resolved-handle check together. Lance
kinds 4 and 5 carry paths. Verify kind, resolved base, path, range and
length against the selected version. Retain the corruption checks for
kinds 0 through 3. An unresolved base or unknown kind fails closed. Keep
external policy and the three logical states unchanged.

The [GQ 3 row assignment implementation](https://github.com/ModernRelay/omnigraph/blob/866d1da21f1fb634ba4b84492cfc4232afad75fd/crates/omnigraph/src/exec/blob_copy.rs#L180-L244)
selects a source cell before reading its payload. It charges each use,
reads each distinct selected row once per source column in a batch and
encodes managed values as base64 literals. Streaming a PUT leaves this
copy path unchanged. Pass selected cells to the same storage adapter
before materialization. Preserve selection under `if` and `coalesce`,
including an unselected large value, and reselect from the new snapshot
on retry. Two equal values can occupy different objects. Comparing object
names alone would change how conflicting writes to one entity are judged.

Exercise a single source copied to many rows, equal bytes stored separately
and differing values for the same target. Check read counts and resident
memory as well as output bytes. A same-base copy of a protected range
should retain one object even after the original row is cleared. Cleanup
can reclaim it only after the last destination and historical pin expire.

### Require one keyed update primitive

Use Lance's uncommitted merge-insert writer to carry trusted prepared
Blob leaves through its matched-row rewrite once the workspace can use a
release with both [upstream changes](#merged-lance-replay).
The logical source still supplies the key and ordinary replacement values.
Bind the prepared leaves to the matched source rows through filtering and
reordering. Never join a side array by output position. Preserve nulls,
empty values, unchanged siblings and the exact IDs of changed columns.
Accept only an existing key, matched once, with no insert or delete.

Separate two responsibilities in the Lance writer. First, preserve a
target column omitted by the source. The Lance 15 merge-insert execution
plan passes `preserve_managed = false` to `BlobV2BatchRewritePlan`. Test
using the same preservation path as compaction when the destination
supports it. Second, accept a new verified reference as a source value.
The first change alone cannot do this. Keep that input private to the
trusted writer, validate it against the destination, and pass it through
the join with its source key. Leave the existing scalar column patch in
place for assignments that already qualify.

Preservation can also turn an old packed or dedicated sidecar into a
Managed range pointing into `data/`. The collector must then trace the
object even after its original data file dies. Make the retained object
set override parent-based sidecar deletion in both the sweep and orphan
passes. Test a mixed table through compaction, dropping the old snapshot,
cleanup, and a read of the retained range before allowing this conversion.

The result must pass the existing known-present checks in
[the table store](../../crates/omnigraph/src/table_store.rs). Require
`Operation::Update` with `RewriteRows`, affected-row conflict evidence,
stable row ID and creation lineage, correct update version, deletion
vectors, index coverage and no inserted keys. Exercise concurrent updates
and maintenance rebases. Keep the ordinary detached commit, receipt from
that version and single manifest CAS. Never synthesize conflict evidence
from a different write. A prepared row and a raw append followed by a
delete have different conflict and lineage semantics.

The first probe has two columns of interest, a label and an independent
Managed document. Capture the row ID, creation version and document range.
Block payload reads and writes in the storage seam while allowing metadata
requests. Change the label through the candidate writer. Inspect the
uncommitted transaction, commit detached, then compare the retained
source and new rows. Repeat with two input rows in reverse physical order
and distinct documents. A swapped descriptor, a missing conflict or a
payload request disqualifies that interface even if both labels are right.

Use this primitive wherever a row is rewritten, including sibling PUT,
clear, update, upsert, revert and row-writing merge. Leave an existing
column patch alone when it already avoids the Blob. Preserve references
through compaction. For comparisons, identical immutable ranges imply
equal bytes. Different references require bounded byte comparison when
logical equality matters. Keep logical fingerprints independent of storage
placement. Charge actual buffered bytes and descriptor state. Reusing a
reference incurs no payload memory charge.

### Make publication and collection agree

Use the graph collector's retained snapshots as roots. Stock Lance cleanup
does not decide which detached graph versions are live. Extend
[the collector](../../crates/omnigraph/src/db/omnigraph/collector.rs) and
`verify_staged_objects` together. Existing sidecars derive ownership from a
data file. Independent objects can be shared across many files and bases.

- Trace reachable Managed objects from retained descriptors, including
  borrowed bases, retained merge ancestors, proposals and protected readers.
  Mark the entire object for any live range. Resolve ownership before
  deduplicating. Fail the sweep on ambiguous ownership or incomplete reads.
  Scan descriptor columns only, once per distinct immutable file and base.
  Spill sorted object keys under bounded scratch when necessary. A derived
  inventory can accelerate tracing only if completeness is verifiable.
- For a fresh object, prove existence, size and store-clock freshness
  relative to the detached manifest using the existing orphan window.
  An upload that aged out before attachment must fail this proof.
- For a carried object, prove continuous protection from a retained source
  through publication. Recheck that source under the same collection and
  publication gates. If the source can be released before handoff, restart
  or copy while protected. An old object's timestamp cannot prove ownership.
- Verify the bytes selected for each destination before grouping by object.
  Two rows can name equal lengths in one packed file at different offsets.
  Compare the resolved object, offset and length with the selected source
  cell. Only after this check can the collector combine ranges into a
  greatest required end for each object.
- A failed write can leave unreachable objects. Sweep only owned objects
  outside the retained set after the orphan rule permits it. Never delete
  on an uncertain publication outcome. An interrupted sweep must remain
  safe to repeat. No reference counter or independent commit ledger.

### Preserve complete logical results

The change page byte setting is a packing target. One update can carry
two oversized base64 images on its own page. Pagination alone cannot
bound this allocation. Before enabling large PUT, stream the existing
encoding end to end from pinned ranges, including JSON escaping, base64
carry across chunks, HTTP output, CLI and export. Calculate encoded lengths
with checked arithmetic for packing. Keep the exact before and after
snapshots alive through delivery. A broken stream fails the page and
advances no cursor. An SDK that constructs a complete result needs an
explicit bounded streaming alternative and a defined oversize refusal.

Changing an image into a pointer changes snapshot lifetime, authorization
and replay semantics. That requires a separate contract decision. Do not
silently omit bytes or issue a change that consumers cannot retrieve.

## Invariants

[Contract](../dev/contract.md) commitments retained include E1 through E7, `write:3`,
`write:7`, `read:5–7`, `merge:1`, `maintain:1`, `reclaim:1` and
`reclaim:4`. The proposed change is the raw PUT allowance. No relaxation
of graph atomicity, actor enforcement, historical reads or complete results.
Follow the [invariants](../dev/invariants.md) and
[Lance fences](../dev/lance-fences.md). Use unmodified released Lance,
the sealed table adapter and stable V2_2. Keep retries bounded and
observable. The public API exposes no Lance writer.

## Compatibility and reversibility

Gate activation at graph scope before any table can emit an independent
descriptor. Verify that every older binary capable of opening the graph
refuses it before reading, writing or collecting. Include offline tools,
restore and shallow clones. If existing version gates cannot guarantee
that ordering, require a new graph format and explicit offline upgrade.
Use Lance's reader and writer feature flags on participating tables. Keep
old placements readable alongside new ones. Never enable the feature on
open. Lowering the PUT ceiling stops future large uploads. Downgrade
requires a verified rewrite of every retained reference or restoration
of a pre-activation backup.

## Alternatives

- Raising the constant is cheap and preserves the existing transaction.
  It multiplies memory and storage traffic on unrelated edits.
- Prepared column replacement works on Lance 15 and preserves physical
  alignment. One edit must supply the fragment's entire physical column,
  including deleted slots. It stamps unchanged rows as updated. Setting
  `data_change = false` would hide the real change. Neither choice gives
  exact row lineage. Lance 15 also refuses Blob fields in its overlay writer.
- A graph-owned payload table permits independent updates. It adds another
  identity, join, merge rule and reclamation authority for every Blob.
- Registered uploads validate length and avoid a copy on Managed tables.
  Their reserved payload paths require a separate reclamation owner in
  Lance 15. Prefer native objects with explicit completion verification.

## Evidence and tests

Local probes used Lance 15.0.0, stable row IDs, V2_2, four rows split over
two fragments. Write one completed file in 1 MiB chunks, replace the
two-row column through `write_columns_with_blob_sources`, commit, hide the
backing file, verify a range read fails, compact two fragments into one,
restore the file and compare reads. The native 10 GiB run checked every
byte with a distinct chunk ordinal. Peak process RSS was 81.8 MiB. The
object survived deletion on main while a branch referenced it and was
reclaimed after branch deletion and cleanup. Standalone Lance commits
were used. This does not establish graph or cloud behavior.

The registered upload control retained its reserved payload even after
forced cleanup. The native prepared descriptor accepted an incorrect
length at staging. A single-row column for two physical rows failed.
`MergeInsertBuilder` rejected prepared input on schema mismatch.
LanceDB 0.42.1 duplicated a 33 MiB payload on a label edit in both default
and Managed modes. These are single-run observations. See Lance 15's
[write sources](https://github.com/lance-format/lance/blob/v15.0.0/rust/lance-table-runtime/src/blob/write_sources.rs),
[keyed writer](https://github.com/lance-format/lance/blob/v15.0.0/rust/lance/src/dataset/write/merge_insert/exec/write.rs)
and [cleanup classification](https://github.com/lance-format/lance/blob/v15.0.0/rust/lance/src/dataset/cleanup/file_verdict.rs).

### Keyed update controls

Two local runs on Lance 15.0.0 used one V2_2 fragment, stable IDs, four
distinct Managed documents of 5 MiB plus one byte each, a label and a
nullable thumbnail. Delete key 2. Move all four objects out of the table.
Stage against that same base for key 1 and then keys 4 and 1 in reverse
physical order. Check detached results against the base by key, and reopen
the visible head after each case.

| Edit | Path | Observation |
|---|---|---|
| Label | `RewriteColumns` | Both cases succeeded. Only selected rows changed label and update stamp. IDs, creation stamps and document references survived. |
| Thumbnail | `RewriteColumns` | Both refused a Blob in the source schema. |
| Either | `RewriteRows` | Both key sets needed an unavailable document. After restoring the objects, each two-key edit created two new Blob objects and kept only the untouched row's original reference among the live rows. |
| Thumbnail at key 1 | `DataReplacement` | Supplying four physical slots changed one thumbnail and stamped all three live rows as updated. |

The base version was 2. Changed rows received stamp 3 before assignment
of the detached version ID. A separate pair of ordinary commits from the
same base targeting the same label gave one winner and one retryable
conflict. That control covers Lance's column patch only. Hiding files
tests dependence on payload availability. It cannot measure attempted
I/O, transient writes, or graph-level conflicts.

See the Lance 15 [mode selection](https://github.com/lance-format/lance/blob/v15.0.0/rust/lance/src/dataset/write/merge_insert/job.rs#L1070-L1081),
[stamp assignment](https://github.com/lance-format/lance/blob/v15.0.0/rust/lance-table/src/transaction/manifest_build.rs#L1706-L1720)
and [sidecar preservation](https://github.com/lance-format/lance/blob/v15.0.0/rust/lance-table-runtime/src/blob/managed.rs#L255-L306).

### Isolated keyed writer experiment

An experimental change to a separate copy of Lance 15.0.0 passed both
parts of the local keyed probe. Omnigraph still uses the stock release.
The experiment restricted preservation to matched-only V2_2 row rewrites
on Managed tables using the primary base. Enabling preservation alone
failed. The writer projected the prepared field back to its logical
layout and interpreted the internal path as an external URI. Keeping the
prepared field through the final projection fixed that failure.

With the original document objects absent, both label and thumbnail
rewrites retained document references, stable IDs and creation stamps.
Only matched rows received update stamps. With the files restored, the
two-key operations each left zero additional Blob files. Two competing
uploads to the same row produced one winner and one retryable conflict.
A fresh attempt reopened the winner, uploaded again and verified the
replacement bytes.

For new values, a consuming update attempt binds one table snapshot
and one destination column. Each call supplies a complete typed join key,
a reader, an optional declared length and a byte limit. The writer checks
lengths during streaming and verifies the completed object size. It
constructs the source projection internally. After the join it looks up
each key in the attempt's map. No user bytes encode a reference. An
independent ordinary write preserved literal eight-byte values that could
have denoted indices in the first experiment.

Counting updated rows alone failed on a UTF-8 fixture with two matches
for one key and none for another. Require every key to be consumed once
across all output batches. Reject duplicate input keys before uploading
their bodies. This keeps metadata proportional to the keys in flight,
so admission must bound key count and bytes as well as stream buffers.

Two uploads given in reverse key order retained their original object
paths and matched every byte read back from the detached version. The
harness also checked empty values, malformed lengths, missing keys and
distinct UTF-8 keys sharing a prefix.

| Smaller upload (the other was one byte larger) | Peak process RSS |
|---|---:|
| 33 MiB | 137.2 MiB |
| 1 GiB | 138.3 MiB |
| 10 GiB | 135.3 MiB |

One local debug run per size, including fixture construction, writes and
readback. The largest run processed two uploads totaling 20 GiB plus
one byte. These measurements support bounded local execution. They do
not establish a concurrency allowance or bound all store requests.

A failed attempt can still leave unreachable uploads. The local harness
disposes of its temporary directory. A production implementation needs
safe collection across retries, crashes and competing writers. No wire
format, graph activation or dependency change follows from this probe.

### Local cleanup experiment

Three runs used the experimental keyed writer and Lance 15 cleanup on
disposable local tables. Each upload held eight bytes in a separate
Managed object. Cleanup retained zero days of ordinary version history
with forced deletion of unverified files off. The probe moved individual
file modification times back eight days to cross the orphan threshold.
A child process exited without running destructors at each crash point.

| Schedule | Observed result |
|---|---|
| Exit after preparing the transaction, before commit | Cleanup kept the young upload, reclaimed it after aging and succeeded again on a second sweep. |
| Age the upload, run cleanup, then commit detached | Lance accepted the detached commit. Reading its Blob returned `NotFound`. The visible head stayed unchanged. |
| Age the upload and commit detached before any sweep | The bytes were readable even though the manifest and object timestamps differed by more than the orphan window. |
| Exit just after the detached commit | Cleanup retained the aged object. A reopened handle read the expected bytes at the detached version. |
| Race two same-row commits, branch from the winner and retry from a fresh snapshot | After aging all three objects, cleanup removed the losing upload and kept the branch and retry readable. Releasing the branch allowed reclamation of the original. |

These are ordered local interleavings. They exercise neither graph CAS
nor cloud store consistency. Lance [keeps detached versions](https://github.com/lance-format/lance/blob/v15.0.0/rust/lance/src/dataset/cleanup.rs)
outside ordinary expiry, including ones the graph never published.
Delegating cleanup to Lance would retain those abandoned versions.

The two stalled writes distinguish existence from freshness. A sweep
can list before attachment, select an expired object and finish deleting
it after a successful read. For every fresh upload, extend the existing
[post-commit check](../../crates/omnigraph/src/table_store.rs) before graph
publication. Refuse missing or expired objects with `StagedObjectExpired`.
Compare the store time of the detached manifest with the object's store
time. On retry, stage a fresh object unless continuous protection is proven.

The [graph collector](../../crates/omnigraph/src/db/omnigraph/collector.rs)
currently maps a sidecar to its parent data file in `orphan_key` and
does not classify independent `_blobs` paths. Adding a suffix rule alone
would expose retained bytes to deletion. Ship descriptor tracing, fresh
upload verification and ownership-aware orphan classification together.
Test the delayed deletion schedule by pausing a sweep after selection,
attempting publication and requiring refusal before the sweep resumes.

### Graph-owned objects on stock Lance

A graph-owned object does not need a second table. The graph row can be
the only durable mapping from a logical cell to an immutable object under
the graph root. Use the existing detached table pin and graph publication.
The object has no independent mutable metadata, version history or
reference count. A backup of the root includes it. Allocation, range reads,
validation, migration and reclamation become Omnigraph responsibilities.

The local experiment used a 16-byte ID and an eight-byte length in a
nullable Arrow `FixedSizeBinary(24)` child of an ordinary struct. The other
children were nullable inline binary and URI text. All children absent
meant null. An empty inline value remained present. A production adapter
would enforce exclusivity, bound the inline and URI fields, enforce the
existing external policy and reject an invalid combination. Only the
storage adapter could construct object references from completed uploads
or protected source cells. A path would be derived from the accepted
graph root and object ID. No public input supplies that ID.

A fixed-width field alone makes an object necessary even for one byte.
A tagged binary field can carry all cases but makes projection of object
references depend on decoding inline bytes and URIs. Ordinary struct
children let Lance project the object field alone. In mixed fixtures,
both representations preserved inline bytes identical to a reference,
null, empty, an external URI and an object through both keyed update modes.
After partial updates and compaction, projecting `doc.object` and
`thumb.object` returned only the requested leaves alongside the key.
This tests returned data. Physical range requests remain unmeasured.

The scale fixture used the struct on unmodified Lance 15.0.0 with V2_2,
stable row IDs, a UTF-8 key, two fragments and a deleted neighbor. The
payload directory was unavailable throughout the following operations.

- Detached `RewriteRows` and `RewriteColumns` both applied two reversed keys,
  preserving the omitted references, stable IDs, creation versions,
  unchanged rows and visible head. The former supplied affected rows and
  the latter supplied fragment offsets. A stale overlapping column patch
  conflicted on ordinary commit.
- Replacing one of two shared references and clearing the other preserved
  the original in a branch. Compaction merged two fragments into one
  without changing the logical rows or their stamps.

With a scalar index on the key, the patch preserved coverage of both
original fragments. After compaction the index covered the replacement
fragment. An equality lookup returned the requested key at each check.
The indexed probe checked the transaction shapes required by
`validate_known_present_update` and `validate_known_present_column_patch`.
It called Lance directly. The engine adapter itself remains to be tested.

| Original object | Replacement | Peak RSS without index | Peak RSS with index |
|---|---|---:|---:|
| 33 MiB | 33 MiB + 1 byte | 93.5 MiB | 103.5 MiB |
| 1 GiB | 1 GiB + 1 byte | 94.7 MiB | 103.5 MiB |
| 10 GiB | 10 GiB + 1 byte | 90.1 MiB | 99.7 MiB |

One macOS debug run per size and index setting included local writes, edits, compaction
and full byte comparison after restoring the directory. The fixture used
1 MiB transfer buffers and a handful of rows. It measures neither the
server nor concurrency. The mixed URI test used synthetic values only.

Native cleanup left graph-owned objects alone. A separate single-writer
model supplied retained versions explicitly. It kept an aged object while
a detached pin referenced it, refused to sweep with a missing live object,
collected an aged abandoned upload and reclaimed the old object after
simulated final release. A repeat sweep removed nothing. The model did
not derive the graph cut, race a writer, or revoke native detached access.
Only Omnigraph's authoritative retention decision can release a graph pin.

The struct trades native Blob interoperability for today's column patch
and ordinary row rewrite. Retain the result as a comparison now that
the native keyed experiment works. Test the selected encoding through the
[physical schema adapter](../../crates/omnigraph/src/db/omnigraph.rs),
[Blob mutation](../../crates/omnigraph/src/exec/blob_write.rs) and
collector on a disposable graph. A new graph capability must select
the encoding unambiguously. Old snapshots retain their original decoder.
Test schema migration, sparse and indexed updates, branches, merges,
logical equality, external policy, change feeds and root-only restoration.
Do not infer capabilities from bytes or install two writers for one cell.

### Implementation status

The remote CLI now sends nonempty regular files in 64 KiB chunks. It
checks the reported length before releasing the last chunk. Stdin and
nonregular or zero-length inputs are captured before dispatch. This
preserves early size refusal and distinguishes empty input from a failed
read. A same-length edit can still change the bytes. The HTTP handler
streams the body into the engine's `BlobBody` boundary inside the owned
write, after admission charges the declared length, or the limit when
none is declared. The transport adapter applies the body deadline, the
exact `Content-Length` and transport failures; the engine applies the
limit and refuses the first excess byte, each before any effect. An empty
frame yields control without advancing the byte count. Otherwise a source
offering only ready empty frames can occupy a poll indefinitely. The row
writer still stores the value from one buffer, collected only by
`BoundedBlobBody::materialize` under the same limit. The 32 MiB ceiling
remains.

The first repository change closes an existing gap in `write` and
`reclaim:1` for file-relative Blob sidecars. A staged load previously
published after cleanup had removed the only packed file. Its parent
data file was young and the directory listing was empty. The collector
now derives required ranges from new files' descriptors and verifies
coverage and freshness before graph publication. The failpoint test
`invalid_blob_sidecar_prevents_publication_issue_1619` covers an expired
object still present in a cleanup plan, an actual sweep and truncation
of the second packed range. The writer and a live sweep serialize under
the graph gates, so the first case uses the report-only plan.

Publication refuses manifests with Lance's `has_managed_blobs()` flag
(`reclaim:1`). A newer file can adopt a packed or dedicated sidecar while
leaving it under the original file's stem, so deleting by stem alone could
remove live bytes. Collection now traces such manifests instead of
refusing them: it scans descriptor columns once per fragment and marks
every adopted sidecar and `_blobs/` object exactly. An exact name protects
a sidecar from its parent's sweep and from the orphan rule, but never
deletes it: a retained parent version reads the same bytes through its own
data file, so an exact name in a swept or dead adopter is no authority.
The sidecar goes as an orphan after its last reference. No pass deletes a
`_blobs/` object. It refuses nested Blob fields, borrowed bases, unknown
paths and a kept manifest whose descriptors cannot be read, which is a
missing live file. Cleanup removes manifests before their files. Older
collectors could leave a discarded manifest whose files are gone. The
collector now decides a manifest's fate before reading it and scans
descriptors only for a manifest it keeps. A removed manifest's exact names
were never authority to delete, and they protect nothing a kept manifest
needs, because each kept manifest's own trace protects every object it
reads. A rerun therefore plans the removal again and finishes, with no
ledger or extra state. The failpoint tests
`managed_blob_sweep_stopped_before_swept_parents_recovers`,
`managed_blob_sweep_stopped_before_swept_adopter_recovers` and
`managed_blob_sweep_stopped_before_dead_staging_recovers` stop the real
`sweep_table`
before manifest deletion. They check that the files still exist, then
simulate the old file deletion order on the fixture, replan, sweep twice
and verify every retained value. Ordinary manifests pay no
extra reads. The `managed_blob_*` tests in the collector write
sidecars, opt in, append independent objects and compact. They then run
the real `plan_sweep` and `plan_orphans` with the adopter retained, swept,
dead and live. Each case runs the deletions on disk, plans again and reads
every value back. Before the fix, the swept and dead adopter cases
selected a live sidecar.
`managed_blob_manifests_trace_collection_and_refuse_publication` keeps the
publication refusal. Publication keeps refusing until it proves ownership
and handoff. This protects the updated binary only. Older collectors still
need a compatibility fence before any graph can enable this feature.

### Fresh and carried object experiment

In an isolated Lance 15 build, run
`cargo dev-test --lib -- managed_blob_publication_proves_fresh_and_carried_objects`.
The experiment checks objects before the publication refusal. For each
object named by a new fragment, compare its size with the largest required
range end. A missing or short object fails even if the base also names it.
For objects absent from the base, compare the store's modification time
with the detached manifest's using the ordinary orphan window.

An old object named by the base passed the object check. An equally old
unattached object failed. Treating every object as carried missed that
failure. Treating every object as fresh rejected the retained object.
Removing the size check let a truncated object through. The final publication
refusal stayed in place throughout.

The experiment scans the base and holds distinct paths in memory. It
assumes a retained source under the publication gate. It does not prove
continuous protection across a concurrent release, or handle borrowed
bases. Keep this scan out of the serving path. A production implementation
must share the collector's descriptor interpretation and bound the cost
of proving which source supplied each range.

The Lance surface guard
`keyed_blob_update_requires_the_omitted_managed_payload` reproduces the
native Blob-v2 writer gate with the unmodified dependency. Replace that
negative control with the positive acceptance assertions below when a
released primitive passes them. Independent objects remain disabled.

### Combined writer experiment

On Lance `b71c85984` with the experimental stream and omitted-column
patches applied together, run `cargo test -p lance --lib --
test_merge_insert_retries_streamed_prepared_blobs_beside_omitted_sibling`
with the composition test patch. Stream two 150,000-byte values into one
object. Update two of three rows by key, omitting a second Blob column.
Fail the second output file after the first completes. Retry with a fresh
uncommitted merge using the original prepared references.

With stable row IDs both enabled and disabled, the failed attempt left
the version and object set unchanged. Neither attempt read a Blob payload.
The retry reported the two original row addresses and no inserts. After
commit the new ranges matched the prepared ranges, the omitted ranges
were unchanged and both columns read back correctly after reopening.
This tests a Lance file-write failure. It does not exercise a graph CAS
conflict, a concurrent sweep or expiry of the prepared object.

### Merged Lance replay

[Streaming writes](https://github.com/lance-format/lance/pull/13768) and
[omitted references](https://github.com/lance-format/lance/pull/13769)
are both in [Lance f04ccf054](https://github.com/lance-format/lance/commit/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9).
On a local filesystem, stream a generated document into one Managed
object. Stage two thumbnail replacements in reverse key order with stable
IDs. Fail the second file, then retry with the same prepared references
and commit detached. Check the visible head, affected rows, creation
versions, stored ranges and every byte of the document after a label edit.

At both 33 MiB and 10 GiB, the retry read 5,420 bytes and wrote 3,027.
The label edit read 4,786 bytes and wrote 2,731. Neither read a Blob
payload or created another Blob object. Streaming 10 GiB raised the
process high-water mark by 0.7 MiB in one local gVisor run. These are
Lance measurements, with no graph publication or HTTP transfer.

To reproduce the publication hazard, finish an unattached upload, set
its modification time ten minutes back, then run Lance cleanup with
`delete_unverified` before committing the prepared range. Cleanup removed
the object. The detached commit succeeded and readback failed with
`Not found`. Default cleanup kept an object of that age and removed an
eight-day-old orphan. Tagged and detached references remained readable.
The graph must check the object under its publication and collection
gates even when the Lance commit succeeds.

For the final-reference control, use a second table without tags or
detached history. Fail the second output file of a keyed replacement,
check the head, retry and remove the last current reference to the large
object. Age the table files two days and a never-attached 4 KiB upload
eight days. Run `cleanup_old_versions` before the current version and
current time, leaving `delete_unverified` false. At both 33 MiB and
10 GiB, cleanup removed the large object and the abandoned upload.
Reopen and check both replacement values and the omitted thumbnail.
Retrying the collected upload still produced a detached commit that
failed on read. These are local Lance results. They do not authorize
deleting independent objects from an Omnigraph graph.

### Released dependency controls

Run `cargo dev-test --lib -- raw_body_streams_ten_gib` to check the
transport and engine stream in isolation. A 1 MiB producer feeds a
256 KiB pipe and a pausing reader with a 256 KiB buffer. The test checks
every byte and bounds the gap between production and consumption at
1.5 MiB. This measures outstanding payload, not peak memory. It uses
a test sink and does not exercise the HTTP route or Lance storage.

Run `cargo dev-test --test integration -- blob_values_survive_branch_merge`
for the graph control. A 32 MiB value survives a row-writing merge at
the default allowance. Taking another two bytes in the same operation
exceeds that allowance and the target stays unchanged. The change feed
delivers an oversized change alone, including the full base64 images.
Export also reproduces the full value. Increasing the put limit alone
would thus increase individual feed pages and export rows even when
the caller asks for small pages. The following work bounds the streaming
writer and comparisons. Complete change delivery still needs an end-to-end
bound.

Repeat on a new local graph with one row, two nullable Blob columns
and an optional caption. Use the compiled CLI for each operation.
Generate a 32 MiB file with a different ordinal at every 64 KiB
boundary. A PUT one byte larger still failed with `Blob write payload
bytes` after increasing `OMNIGRAPH_WRITE_MAX_BYTES` to 33,554,433.
At the default allowance, PUT the 32 MiB value and update only the
caption. Both versions shared one matching sidecar. PUT a one-byte
value into the other cell. The default allowance refused it with
`decoded blob input bytes per operation`. Both refusals kept the graph
head unchanged. With the allowance raised by one byte the second PUT
succeeded and left two byte-identical 32 MiB sidecars. Reopen and
verify the original value after every successful write. This checks
the cost of carrying the first value, independently of the PUT limit.

Check interchange with the unchanged CLI at
[`c77b38763`](https://github.com/ModernRelay/omnigraph/tree/c77b3876339439890b20b7ca5376adad0d65dcd6).
On one fresh graph have it load the row and write the first value,
then use the first-layer build for the caption and sibling edits.
On another graph reverse the roles. Have both builds reopen each
head and read the original value after each successful write. The
heads agreed and all twelve full reads matched. Both directions
kept the same two refusals and the same number of sidecars at
each step. This checks local interchange on Lance 15. Changing the
dependency requires a [separate test](#reading-table-pins-across-builds).

### Bounded reads on the released dependency

Keep `read:5–7`, `read:12` and `merge:1` for the Acquire and Sync
workloads. Export and the change-feed baseline can return a row longer
than the sink's memory allowance. A filter, a comparison and a page
boundary may need no payload at all. The engine now separates selecting
a value, admitting its encoded length and consuming the selected bytes.

- Keep Lance's ordered bulk stream for small values. Its I/O setting
  limits the scheduler's budget, but a larger single value still arrives
  whole. Split the selection by descriptor length before submitting the
  row IDs. Use one `take_blobs` per large-value column and batch. Reject
  missing, mismatched and short ranges. Preserve empty, null, external
  and repeated cells in their original positions.
- A writer requests at most 4,194,303 raw bytes per window. Both that
  window and the 48 KiB pieces inside it end on complete base64 triples,
  except for the last piece. Await the sink for each 64 KiB of output.
  With an 8,388,611-byte value, rejecting the first chunk used to read
  the entire object. The same test now reads just `0..4194303`. Total
  reads including metadata fell from 8,405,188 to 4,210,880 bytes.
- Unequal lengths prove a difference. Two non-null empty values are
  equal at any placement. In `change_feed_detects_same_length_blob_only_update`
  an unequal-length edit needed four logical reads before this change.
  Now only the two images read their values. Replacing an empty value
  with another empty value needed no payload reads and emitted no change.
- When physical identity and lengths cannot decide equality, compare one pair of
  2 MiB ranges at a time, stopping at the first differing byte range.
  A change still needs both full images. For two 8 MiB plus one byte
  values, a first-byte difference needs 20,971,522 payload bytes
  including delivery. A last-byte difference needs 33,554,436.
  Equal values in separate objects must produce no logical change.
- Count the exact SDK serialization of the change with each deferred
  property's string prefix, including JSON escapes and both images.
  Add `4 * ceil(length / 3)` per suffix with checked arithmetic.
  Reserve that suffix only for admitted images. At one byte below an
  exact two-change fit, the refused second image cost one large payload
  read before the change and zero after it. Resuming returns all its bytes.
  The first change still fits alone even with a one-byte packing target.

The streaming export writer bounds the additional memory for one large
field independently of its length. Ordinary row data and the small-value
buffers still count. The collecting export API, SDK change pages, HTTP
responses and row-writing merges still materialize values. In the main
and query revision builds, the logical fingerprint feeds ranges to the
same digest in row order. A different placement or chunk boundary must
leave the fingerprint unchanged.

Run the released-dependency controls from the corresponding source tree.

```sh
cargo dev-test --test integration -- \
  export_observes_backpressure_within_one_blob \
  export_reads_each_batch_of_managed_blobs_in_one_read_per_column \
  change_images_compare_large_blobs_through_the_first_differing_range \
  change_page_packs_the_exact_wire_length_before_reading_the_next_large_value \
  --nocapture --test-threads=1
```

A one-row page can already exceed the managed CLI's 8 MiB response
limit. Serialize `CommitChangesOutput` and `ChangeFeedOutput` through
the managed test server. Use an insert with one Blob, then an update
with a Blob in each image. With `limit=1` and short synthetic metadata,
the two-image response reached 8,388,608 bytes at 3,145,620 bytes per
image for the commit and 3,145,602 for the feed. The exact threshold
varies with IDs, properties, cause and continuation. For each of the
four shapes, fill the last zero to three spare bytes with the ID.
The real client accepted the exact limit and rejected both one more
ID byte and one more payload byte per image.

Keep the general JSON bound. A larger transport needs a bounded consumer
for the complete image and the page trailer, including the continuation.
Use the API types for the wire comparison. The SDK's `entity_type`
becomes `type` and the default authored branch becomes `main` on HTTP.
The SDK packing count alone cannot establish a transport bound. See
[the complete page experiment](#delivering-a-page-with-two-large-images)
and [the compiled CLI](#what-the-compiled-cli-has-to-retain).

### Lance migration review

Prefer native Managed descriptors for the first graph experiment. A single
payload may survive many versions, row replacements and physical rewrites.
The unit of ownership is therefore a resolved immutable object, with the
largest required range end across its live references. The unit of
publication remains the graph commit. A graph-owned struct would avoid
the dependency upgrade but would duplicate base resolution, rewrite and
range handling across those operations. Keep it as a control. Do not ship
two encodings or turn on Managed writes during the dependency upgrade.

The following decisions apply to the [experimental revision](https://github.com/lance-format/lance/tree/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust).
Repeat the checks against the release selected for the workspace.

An exact Git revision makes an experiment repeatable. A published
workspace dependency has a second requirement. Run
`python3 scripts/check-dependency-sources.py` on the resolved lockfile
and manifests. Both experimental Lance revisions brought in 22 packages
from Git. The check refused all 22 on each port, including the GQ 3
port. It passed on the released-dependency versions with and without
prepared change pages. Keep the policy in `deny.toml` and repeat the
behavior and cost checks on the crates.io build before a release.

1. **Prove the pinned transaction before trusting its objects.** On
   Omnigraph `b66557a2d` with the experimental port, run
   `cargo test --locked -p omnigraph-core --lib detached_pin_checks_version_and_transaction_on_cache_hits_and_misses`.
   The forged pin was rejected, but so was the genuine pin. Lance's
   [publisher](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/commit/publish.rs)
   generates a new file UUID on every write so a failed attempt can remove
   its own file. Even Lance 15 could use an attempt ID. Remove filename
   parsing from `StagedTransactionIdentity::recorded_by`. Read the recorded
   transaction once on cold admission, compare its UUID and version with
   the pin and retain the verified identity with the immutable handle.
   Recheck callers' expectations on hits, including derived state. Never
   await I/O under the cache lock. Reuse the same transaction for ancestry
   and change planning. Treat missing evidence as a failed proof.
   The independent Lance guard
   `rfc_0067_replaying_a_detached_transaction_promotes_an_identical_twin`
   verified the recorded UUID and then failed on the filename. The
   collector also rejected a retained overlay with a transaction mismatch.
2. **Separate held reads from live branch checks.** Lance's
   [transaction readers](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/manifest.rs)
   can use loaded, inline or sidecar records. A numbered read on a named
   branch revalidates the branch. Use `read_version_transaction` where a
   live publication must still exist. Test a dropped and recreated branch
   with the same version number and different UUID, including a warm cache.
   A pinned reader must never switch publications. Measure cold reads and
   update the storage-cost golden before accepting the migration.
3. **Resolve ownership before opening a moved table.** The relocated-root
   test `a_base_store_opened_before_the_rule_is_not_read_issue_1233`
   failed at initial open. Lance's [base binding](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/base.rs)
   rejects the recorded original bucket before the existing late remap.
   Prove a graph-owned branch base from the accepted root and registration
   before binding it. Require zero reads from the original bucket after
   relocation. Do not grant access to arbitrary recorded bases. Keep
   equal relative paths in distinct stores separate during collection.
4. **Carry references through rewrites.** Use the uncommitted keyed writer
   for row edits. For copies, test `prepare_blob_descriptors_for_target`
   with the source row addresses and destination base. The
   [compactor](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/optimize/execution.rs)
   supports prepared rewrites on both V2_2 and V2_3. Keep V2_2 for this
   experiment. Test ordinary sidecar adoption, a Managed range and a
   borrowed base separately. Measure payload reads and writes for each.
   A rewrite that deliberately moves bytes must keep the old range alive
   through the last historical pin.
5. **Use file summaries only to accelerate tracing.** Lance's optional
   [reference summary](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-file/src/blob_ref_summary.rs)
   records per-field extents. Compare summary and descriptor paths on the
   same files, including missing summaries and inherited versus explicit
   base IDs. The runtime extent helpers are hidden APIs. Require a supported
   interface or retain descriptor scans. A missing or unreadable summary
   cannot prove absence. Abort collection if neither path proves coverage.
   Only Omnigraph knows the retained graph roots and active readers.
6. **Check derived indexes independently.** The full-text writer no
   longer emits the analyzer generation in the saved certificate. Lance's
   [tokenizer](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-index/src/scalar/inverted/tokenizer.rs)
   distinguishes historical splitting from current word composition.
   Keep the original specimen and test both composed and decomposed text
   against an old index and a fresh scan. Verify incompatibility handling
   and rebuild before certifying the new generation. This decision is
   independent of the Blob encoding.

The collector at `b66557a2d` removes manifests before their files. Keep
the earlier files-first interruption case for artifacts left by older
collectors. Pause a sweep after selection, release the source pin
and try to publish a carried range. Require either continuous protection
through publication or refusal and a fresh attempt. Repeat with a shared
range, an abandoned upload and a crash between manifest and file deletion.
Reopen and read every retained value, then release the final pin and prove
eventual reclamation. A successful Lance commit alone cannot pass this test.

The first broad experiment exposed twelve migration failures. On the
initial isolated port of `b66557a2d`, run
`cargo test -p omnigraph-engine -p omnigraph-core --locked --features omnigraph-engine/failpoints --no-fail-fast --lib --test lance_surface_guards`.
The replay passed 788 tests, failed 12 and ignored 15. Run the ten size
controls separately. Keep the failures visible even where they describe
an upstream improvement. The [follow-up replay](#compatibility-and-cost-replay)
checks the same behaviors after adapting the engine.

| Failing checks | Observation and consequence for the port |
|---|---|
| Relocated base, one | Initial open failed before the remap described above. Resolve accepted bases first. |
| Cold planning and ordered scan, two | One cold read exceeded the byte budget despite fewer requests. Ordered execution refused the 2 MiB memory allowance before spilling. Measure both paths before changing a bound. |
| Vector creation and index fold, two | Lance built an index with no trainable vectors. Recheck its query coverage and the graph's skip decision. |
| Native compute and local reads, two | The old assumptions about retaining a dropped job's inputs and finishing an abandoned read failed. Recheck the lifetime of actual work before releasing reservations. |
| Ref and branch operations, three | Branch creation used the source session. A detached source was refused. A local discovered ETag included quotes. Revalidate the branch adapter and compare-and-swap behavior. |
| Packed field projection, one | The lone child became readable. Check the null cases before retiring the projection workaround. |
| Concurrent keyed updates, one | An unfiltered update after a filtered one now produced a retryable conflict. Reselect the logical values on a new snapshot. Do not weaken conflict checks to pass a retry. |

### Transaction identity experiment

On the experimental revision, write a local V2_2 table with one integer
row, stable row IDs and V2 manifest paths. Hold version 1. Construct one
empty append transaction at version 1 and clone it for three commits
against that handle, skipping auto-cleanup. Make the first two detached
and the third linear. For every result reopen the exact version with a
new builder. On both the returned and reopened handles compare
`read_transaction()` and `read_version_transaction(version)` with the
original UUID and read version.

All twelve records matched. The three transaction filenames were distinct.
The two detached versions also differed. The transaction UUID establishes
which operation was recorded. It cannot select a unique publication
without the pinned version and branch identity.

Create a branch from version 1, append a row and warm both transaction
readers at branch version 2. Delete the branch, recreate it from version
1 and append again. The replacement had the same version number and a
different transaction UUID. On the old handle `read_transaction()` returned
the original transaction. The numbered read refused the recreated branch
with `RefNotFound`. This is a local warm-cache result. It gives no guarantee
that a cold handle can recover bytes after deletion. Keep the accepted
snapshot rooted for the reader's lifetime.

### Keyed staging and retained ranges

The graph collector now checks coverage of exact Managed references
using its existing location listing. To reproduce the regression on
Lance 15, run `cargo dev-test --lib -- managed_blob_collection_requires_every_retained_range`.
Write rows of 16 and 12 bytes into one packed file. Opt into Managed
storage, append independent objects and compact. Trace the compacted
version as a retained root. First keep each object intact, then remove
its final byte, then remove the object. Repeat for the adopted sidecar
and an independent object. Restore both and read every row.

Previously a truncated sidecar passed planning. Now a missing or short
object fails the plan. The larger individual length is 16 bytes, but
the two ranges need 28. Delete the second row. The later version alone
needs 16 bytes. Keeping both versions requires 28 whichever root is
visited first. One listing suffices in every case. The check
holds one end offset per distinct object until that listing accounts for
it. The public writer still refuses Managed manifests. This check adds
no authority to delete an independent object.

In the isolated build against the experimental Lance revision above, run
`known_present_prepared_blob_keeps_siblings_and_does_not_move_head` in the
engine library. Two rows have different 96 KiB ranges of one packed
object. Stream 33 MiB plus three bytes into another field on the second
row. Use Omnigraph's known-present merge and its affected-row metadata,
then commit detached. Read the staged row by stable ID. Its omitted
sibling kept the exact range of the second row. The physical address in
the conflict set was the selected row's address. The head stayed put.

Check the direct local store's recorded paths at each phase. Sealing
reported one PUT of the exact input length. Staging touched no payload.
Detached commit and verification reported one HEAD per payload. The
wrong-offset control did no payload I/O and a correct retry repeated
the two HEADs. The reads of both values provide a positive control for
the tracker. These assertions also passed all eight size and delivery
cases below. Table files and metadata have their own I/O.

The experimental verifier checks the new fragment and the selected
predecessor. It never scans the base table for an object name. The
following controls use actual detached commits on a disposable local table.

| Control | Result |
|---|---|
| Attach the first row's range in place of the second row's | Lance committed it. The verifier refused the wrong offset. |
| Retry the correct edit with the completed upload | A new detached version passed. |
| Age the predecessor's object beyond the orphan window | The exact carried range passed while the predecessor was held. |
| Truncate that object by one byte | The second range failed coverage. |
| Age the new upload, then remove it and retry | The verifier returned `StagedObjectExpired` with a timestamp for expiry and without one for absence. The retry after removal still committed in Lance. |

The same build exercises dropped columns under both V2_2 layouts in
`compacting_a_chosen_fragment_drops_the_bytes_of_dropped_columns`.
The graph layout rewrote the kept sidecars. The native Managed layout
kept the same paths and ranges and created no new payload objects.
Both original snapshots still read the dropped column.

### Copying a selected range

Extend the same staged test with the selection used by a row assignment.
Scan the chosen Blob descriptor, stable row ID and physical address from
one version. Compare the prepared value returned by the
[single-field and batch helpers](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance/src/dataset/blob/managed.rs).
The [rewrite plan](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/blob/rewrite.rs)
expects valid row addresses from the caller. A stable ID can outlive
its physical address. Never cache the selection across attempts.

Prepare one uploaded preview and use Arrow take to place it into two
content cells in reverse key order. Commit detached. Clear the source,
reselect it, and assign the resulting null first to one destination and
then the other. Compare the affected addresses, stable IDs and exact
ranges. Trace each version with the collector's descriptor scanner. Read
the last part through the version with one remaining destination.

At both 64 MiB and 10 GiB, the two helpers returned equivalent values.
The copy, clears and trace issued zero payload requests. Both destinations
kept the original path and range. With three, two or one live cells the
trace required one object at its full length. The empty current version
required none. Keeping the earlier version with one destination restored
the requirement in either visit order. The final historical range matched.
These checks cover marking. They do not authorize deletion.

The reselected source had the same stable ID, a new address and a null
value. Preparing the historical selection for the newer destination still
succeeded and returned the old value. A separate table on the same
session without a matching registered base was refused. Therefore use
`preserve_managed_descriptors` for selected fields within one table
and `prepare_blob_descriptors_for_target` for a batch requiring base
mapping. Re-evaluate the assignment on retry even if the old bytes remain
readable. Keep the existing policy checks, logical equality and retained
snapshot lifetime in Omnigraph. An unsupported destination needs a bounded
copy or an explicit refusal. The experiment exercises the storage operation
below the query language. GQ 3 still materializes the selected values.

### Registered bases and ownership

Use two separate V2_2 tables in the same session. Register the source
root as base 7 of the destination. Copy a 6 MiB plus three byte Managed
value with `prepare_blob_descriptors_for_target` through an ordinary
keyed commit. Check the destination after reopening. The key remained
unchanged, the handle reported base 7 and the destination added no
payload. A third table registering a different root as base 7 refused
the same input. A base ID has meaning only in its own manifest.

Tag the source version, delete the only source row, and age all source
files by eight days. Repeat aging only the payload. Run Lance cleanup
on the owner before the current time, leaving `delete_unverified` off
and protecting tags. Compare `explain`, `execute_with_report`, file
existence and a complete read from a freshly opened destination. Remove
the source tag, repeat twice, reopen and repeat again. Keep the other
table's current row throughout.

| Owner access | While tagged | After releasing the tag |
|---|---|---|
| Native local | All bytes readable | Cleanup selected and deleted the object. The other table still had one row. Its read failed. |
| Omnigraph scoped local | All bytes readable, unresolved local reference warning | The old manifest expired. Neither repeated cleanup nor a fresh scoped session selected the object. |
| Reopen that same owner using Lance's built-in `file-object-store` | Already untagged in this step | Cleanup selected and deleted the object. The destination read failed. |

Both aging schedules agreed. The scoped and built-in stores reported
the same scheme and neither used direct file I/O. Only the built-in
store resolved the physical root and object. Lance's
[provider registry](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/storage/providers.rs#L576-L596)
clears native capabilities when the provider substitutes a backend.
The [local cleanup path](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance/src/dataset/cleanup/deletion.rs#L643-L660)
skips a payload without a physical key. After tag removal the scoped
report had no warnings. A successful sweep with zero failed deletes
proves neither retention nor reclamation.

Registration resolves a reference but does not inform an independent
owner's cleanup. Permit sharing only within a collection that accounts
for all referring roots and serializes their transfer. Otherwise stream
a bounded copy into the destination or refuse. Keep the existing refusal
of borrowed Managed bases. Do not bypass scoped storage for cleanup.
This two-table test deliberately uses Lance cleanup on disposable data
to demonstrate the boundary. It does not establish the graph's deletion
policy or make one Lance tag per reference a viable ownership model.

### Physical summaries and deleted rows

Run `managed_blob_physical_summary_and_descriptor_views` against the
experimental revision on the same fixture. Resolve each data file
through the dataset. Map the schema field to the file's physical column
with `fields` and `column_indices`. Use the footer reader without prefetch
and compare `FileReader::read_managed_blob_columns` with the descriptors
visible to that version. A zero-byte budget returned no usable entries.
With a 1 MiB budget all three columns across the source files supplied
summaries, two of them empty. After compaction one summary covered the
same five objects with the same maximum ends as the descriptor scan.

Deleting the 12-byte row changed the live end from 28 to 16. The file
summary still required 28. A physical summary cannot identify a row's
range or decide which versions survive. Using it for live coverage
would reject a readable snapshot if only the deleted tail were missing.
Retain the descriptor scan for masked rows, omitted columns, ambiguous
locations and missing, invalid or over-budget summaries. Refuse a plan
if the scan cannot establish coverage.

If tracing becomes expensive, reuse a validated summary by immutable
file location and physical column. Include the storage authority in the
location. Resolve each object's explicit base, including zero, before
falling back to the containing file's base in each version. This local
fixture exercises the default base only. Require equivalent results
across relocated and borrowed bases before enabling the shortcut.

### Ownership across cleanup

For the released layout run
`cargo dev-test --test failpoints -- blob_put_reevaluates_its_precondition invalid_blob_sidecar`.
Park a one-shot, unknown-length PUT after staging two distinct 60 KiB
chunks. Its captured row has a 120 KiB preview. Age just the newly staged
sidecars, replace the preview and note in competing commits, and run
cleanup while the first attempt is parked. Require the first attempt's
files to be gone before resuming. After reopening, exactly one additional
commit contains both chunks, the competing preview and the competing
note. The receipt's validator matches that version. The stale conditional
case publishes nothing. Without a competing commit, the missing staged
object instead prevents publication. This retry can restage because the
released writer still holds the bounded, materialized body.

On the main-based build with active reader pins, also run
`cleanup_keeps_an_expired_proposal_through_the_last_blob_range_issue_958`.
Repeat with an inline value and with a 120 KiB prefix followed by the
same three bytes. Overwrite the table during capture, expire the proposal
and release the snapshot and graph handle. Run cleanup between ranges.
The reader alone preserved the detached version and the sidecar until the
final three bytes were read. After dropping it the next sweep removed both.
This checks readers in one process.

For the experimental build run
`managed_blob_upload_cancellation_and_abandonment` in the engine library.
Feed one 256 KiB chunk. Try an excess byte with and without a declared
length, premature EOF, an input error and cancellation while awaiting
the next chunk. On the direct local store each left the file inventory
and table head unchanged. Finishing successfully and dropping the result
instead left exactly one 256 KiB object. A graph cleanup plan past the
orphan window omitted it from both its reachable and deletion sets.

An abandoned upload therefore still consumes storage in Omnigraph.
Lance's [direct writer](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/storage.rs)
can use a temporary file. Its [multipart writer](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/object_writer.rs)
can spawn an abort on drop. Neither observation proves cleanup after a
process exit. Require a graph-owned namespace, a complete inventory of
retained versions across bases and a repeatable expired-upload sweep.
Keep partial multipart uploads subject to provider expiry as well.

The retained-reader test covers ordinary sidecars. The prepared edit
proves a detached transition. Neither establishes continuous protection
of an independent object while its source root is being released. Keep
the verifier isolated until the handoff can be proved under the actual
publication and collection gates. A held Lance handle alone cannot
protect a graph version.

### From the bounded body to Lance

In the experimental engine build, extend
`known_present_prepared_blob_keeps_siblings_and_does_not_move_head`
with an unknown-length input of 33 MiB plus three bytes. Generate each
256 KiB chunk on demand, mark it with its ordinal and count live input
owners until every clone is dropped. Pass the checked body through
`AsyncRead` to `ManagedBlobWriter::write_blob_from_async_read`, seal it,
stage the keyed update, verify it and retry using the same descriptor.
Compare the entire value in ranges and check the object inventory again.
The run added one object of exactly 34,603,011 bytes across both attempts.

With `tokio-util` 0.7.18, `StreamReader` advanced the exhausted
`Bytes` but still held its allocation while polling the next chunk.
The one-owner assertion failed. Releasing the exhausted chunk before
the next poll passed the same assertion. The adapter preserves a typed
input refusal through Lance's I/O error boundary. This accounts for
source chunks only. A producer can supply an arbitrarily large frame
unless its transport also bounds the backing allocation.

For a size control, run `known_present_prepared_blob_at_sixty_four_mib`
and `known_present_prepared_blob_at_ten_gib` individually with
`--ignored --exact` and the `table_store::staged_tests::` prefix.
Sample Linux process peak RSS after each phase. Use the same 256 KiB
input and read sizes, a fresh test process per size and three pairs in
alternating order. The medians below are cumulative KiB in a debug
build on local storage. They include the executable and runtime.

| Through phase | 64 MiB | 10 GiB | Difference |
|---|---:|---:|---:|
| Upload completion | 382,492 | 382,828 | 336 |
| Detached edit and verification | 383,124 | 383,532 | 408 |
| Complete range readback | 383,328 | 392,368 | 9,040 |
| Retry and refusal controls | 384,012 | 393,052 | 9,040 |

All six runs verified every byte, released each source chunk before
polling the next and retained one new object through retries. The
increase through verification fits two input buffers at the median.
The full instrumented run exceeds that target. Separate the storage
reader from the measurements before changing the read policy.

### Readback and the cost of tracing

Repeat with one reusable expectation buffer and four ways to read
the same completed value. Each row is a median of three pairs in
separate processes. The last column counts submissions by the Lance
handle at 10 GiB. Coalescing and splitting can change physical I/O.
The 4 MiB case uses the engine's range size in a serial loop. It does
not run the HTTP server.

| Local read | 64 MiB peak KiB | 10 GiB peak KiB | Submissions |
|---|---:|---:|---:|
| 256 KiB ranges | 383,692 | 392,516 | 40,960 |
| 256 KiB cursor reads | 384,516 | 389,212 | 20,480 |
| 4 MiB ranges | 387,500 | 396,328 | 2,560 |
| Direct file control | 383,624 | 383,768 | 0 |

Four passes over the same 10 GiB object grew the 256 KiB range
process from 392,172 KiB after pass one to 422,164 KiB after pass
four. Lance's [I/O tracker](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/utils/tracking_store.rs)
keeps a request vector under `test-util`. The ordinary library build
uses counters. The engine's test dependency enables the vector.

To isolate that effect, link the same standalone probe against the
Cargo artifacts for the engine library and for the integration tests.
Use one local table, the bounded input adapter, a detached keyed edit,
then a full 256 KiB range comparison. Run a second control in the
**same test executable** that consumes `io_stats_incremental()` every
256 reads. Compare three pairs per configuration. The measurements
below are medians of peak KiB through readback. Compare sizes within
a row because the two executables have different footprints.

| Tracker | 64 MiB | 10 GiB | Difference |
|---|---:|---:|---:|
| Normal library counters | 317,880 | 318,156 | 276 |
| Test vector retained | 317,884 | 326,428 | 8,544 |
| Test vector drained | 317,892 | 318,188 | 296 |

Every large run checked all 10,737,418,240 bytes and reported 40,960
read operations. Both test variants recorded all 40,960 requests.
Ten passes over a 1 GiB object in one process confirmed the effect.
The undrained run grew by 14,336 KiB between the first and last pass.
The other two stayed at their first-pass peaks. The ordinary build
also stayed flat with 4 MiB calls. Keep explicit ranges for random
access. Measure sequential delivery and cancellation with the actual
transport before changing its read size. Use normal features for
memory acceptance and request tracing separately for operation counts.
Resetting a shared production tracker would lose other tasks' counts.

### Multipart admission and lost replies

Use the admitted table's storage configuration. On the experimental
revision, [`Storage::upload_memory_bound_bytes`](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/storage.rs)
accounts for in-flight part bodies and the part being filled.
The [writer](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/object_writer.rs)
can grow the part size during one transfer. Reserve that bound before
starting a multipart writer. Add the source allocation, transport
buffers, the [stream copy buffer](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/blob/types.rs),
provider overhead and validation state. A direct local file uses
a different writer. Account for the path the store actually selects.

In a fresh process per case, feed an unknown-length `BlobBody` with
256 KiB chunks to the native Managed writer. Wrap `Storage::memory()`
with a gated multipart backend. Set the initial part size to 5 MiB.
Hold all upload slots until the producer stalls, then acknowledge parts.
The size controls checked each submitted byte at its ordinal and discarded
the part. Each input ends with three extra bytes to exercise the tail.
Lead is the maximum number of bytes produced minus bytes acknowledged.

| Part sizing | Slots | 64 MiB lead | 10 GiB lead | Parts at 10 GiB |
|---|---:|---:|---:|---:|
| Growing | 1 | 10.25 MiB | 60.25 MiB | 593 |
| Growing | 2 | 15.25 MiB | 90.25 MiB | 593 |
| Growing | 10 | 55.25 MiB | 330.25 MiB | 593 |
| Fixed | 1 | 10.25 MiB | 10.25 MiB | 2,049 |
| Fixed | 2 | 15.25 MiB | 15.25 MiB | 2,049 |

The peak lead in every case stayed within the store's bound plus one
input chunk. This measures backpressure. Resident memory can be higher.
With two slots, the increase in process peak over startup went from
15,948 to 138,824 KiB for growing parts and from 15,948 to 16,012 KiB
for fixed parts. Each is one local debug run. Also test 4 MiB for single
PUT and 500 and 511 MiB across the first growth boundary.

For a bounded operator maximum, prefer Lance's constant-size option
where the provider supports the resulting part count and tail. It
keeps one memory reservation across sizes at the cost of more requests.
Select the size from the admitted maximum and provider constraints.
With growing parts budget for the full transfer before polling. Avoid
changing process-wide settings per request. Compare concurrent transfers,
retry buffers and throughput on each provider before choosing defaults.

For failures, forward the real multipart calls to the in-memory store
with two slots and a 64 MiB plus three byte input. Hold completion on
either side of the provider call and drop the awaiting future. Check
the final path through the original store. The caller got no descriptor
in any of these five cases.

| Interruption | Abort calls | Final object |
|---|---:|---|
| Drop with two parts in flight | 1 | Absent |
| Refuse the second part | 1 | Absent |
| Refuse completion before the provider call | 1 | Absent |
| Drop while awaiting completion, before the provider call | 0 | Absent |
| Drop after provider completion, before returning its reply | 0 | All 67,108,867 bytes verified |

An upload dropped during completion can leave a complete unreferenced
object. A cancelled task cannot decide which outcome occurred. Keep the
key unique, retain accounting for unresolved effects and let the graph
collector establish absence of references after the grace period. The
in-memory provider cannot establish remote multipart expiry or crash
durability. Test those separately.

### Scoped storage

Open a temporary local table root through
`LanceAccessContext::with_io_scope` and the data session's registry.
The experimental scoped provider routes local paths through
`file-object-store` so every request passes through the lifetime scope.
Assert that direct file I/O is off. Run the multipart controls against
real local files. Repeat the five interrupted 64 MiB cases, wait for
idle, try a fresh key in the same scope and check both objects.

Cancellation with parts in flight, losing the second part and dropping
the future before provider completion each left one unsettled key at
idle. An explicit completion refusal followed by an acknowledged abort
left none. Dropping the reply above the scope after provider completion
also left none, although all bytes were readable without a descriptor.
All five fresh-key retries succeeded. None changed the disposition of
the first key. The current `key_class` treats independent `_blobs/`
paths as mutable. Retain this conservative choice until the graph can
prove exclusive allocation and no reuse. Neither an idle scope nor a
successful retry proves the disposition of the first upload.

Passing `use_constant_size_upload_parts` in `StorageParams` alone failed
the configuration check at 64 MiB, 1 GiB and 10 GiB. The experimental
[local provider](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/storage/providers/local.rs)
uses its backend default. The [AWS provider](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/storage/providers/aws.rs)
derives this choice from resolved options. Inspect the actual store.
Where fixed parts are supported, clone that scoped handle for the
upload, set the option on the clone, verify `same_backend` and reserve
from the configured clone. Keep the cached handle unchanged. Never
turn off a provider-required setting.

At two slots, fixed parts kept the producer lead at 15.25 MiB at all
three sizes. In the 10 GiB case the writer issued 2,049 parts, versus
593 with growth. The respective increases in peak KiB through upload
were 16,472 and 128,712. Both returned a descriptor. Read back and
compare every byte through the original store, including the three-byte
tail. These are single local observations with a gated wrapper. They
do not measure a remote SDK or concurrent graph requests.

### Scoped upload through a detached edit

Repeat the [keyed edit](#keyed-staging-and-retained-ranges) with the
scoped provider, without the gated wrapper. Set
`LANCE_UPLOAD_CONCURRENCY=2` and `LANCE_INITIAL_UPLOAD_SIZE=5242880`.
Run `known_present_prepared_blob_small_scoped` and
`known_present_prepared_blob_large_scoped` individually, three times each
in alternating order. At 64 MiB and exactly 10 GiB, the writer issued
13 and 2,048 parts respectively. The detached edit and retry kept one
new object, read no payload and verified both objects by HEAD. The
ordinary test uses 33 MiB plus three bytes to exercise a tail.
It issued seven parts on this path and one PUT on a direct file.

| Median cumulative process peak in KiB | 64 MiB | 10 GiB |
|---|---:|---:|
| Before upload | 381,916 | 381,844 |
| After sealing | 397,656 | 402,848 |
| After detached verification | 397,656 | 403,432 |
| After complete readback | 397,656 | 403,836 |
| Through retries and refusals | 397,656 | 404,072 |

The difference at seal was already 5,192 KiB. To check for an extra
buffer, repeat the scoped transfer in a standalone program linked against
the same Cargo library and test builds as in the
[readback control](#readback-and-the-cost-of-tracing). Count live bytes
requested from Rust's global allocator across threads, counting both
allocations during a resize. Also count live requests of exactly 5 MiB.
Run three pairs per build with 256 KiB input and read chunks. Use a
detached Lance edit and check every byte in each process.

| Request history | Median peak requested bytes at seal, 64 MiB | At 10 GiB | Median process peak difference through readback |
|---|---:|---:|---:|
| Ordinary counters | 16,299,231 | 16,299,903 | 44 KiB |
| Test history retained | 16,300,323 | 16,586,989 | 5,652 KiB |
| Test history drained every 256 reads | 16,300,323 | 16,587,066 | 5,524 KiB |

All 18 processes peaked at three live 5 MiB allocations. None remained
at seal. With ordinary counters, both sizes had a median of 240,849 live
requested bytes at seal and 794,018 after readback. The larger process
peak with request history does not establish a fourth live part. These
counters exclude allocator slack, mappings, stacks and allocations outside
the Rust global allocator. Use the store's bound for the writer, reserve
other buffers separately and check resident memory with the actual
transport before choosing an operator ceiling.

### Managed objects through graph publication

The follow-up used a separate test build on the [same Lance
revision](https://github.com/lance-format/lance/tree/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9).
The ordinary engine still refuses Managed publication. The experimental
entry point existed only under `cfg(test)`. The fixtures created their own
unborrowed V2_2 tables with stable row IDs. Both empty Blob columns
and [mixed placements](#activating-a-mixed-table) went through the graph write attempt, mutation
staging, detached transaction verification and the normal manifest CAS.
A successful table write alone never supplied the receipt.

| Experiment | What the graph must verify |
|---|---|
| Stop after uploading, or race collection with attachment | Keep the upload unreachable. Recheck its exact path, complete size and age inside the publication gate. A missing, short, long, stale or substituted object left the old head unchanged. |
| Retry after another graph write | Reopen the selected cell on a fresh accepted snapshot. Recheck the branch lifetime, schema identity, table incarnation, property, row and destination store. Reuse the immutable upload only if they agree. The unconditional retry wrote no second payload. A stale conditional retry failed. |
| Edit a caption or the other Blob | The scalar patch left the Blob column in place. A one-byte sibling edit beside an aged 33 MiB plus 3 byte value checked the old object without fetching its bytes. The previous branch and a cold reader still returned the selected values. |
| Drop an owner, tag or reader | A tag and the final clone of a reader independently kept old bytes reachable. After both released, an aged object could be reclaimed once. A private temporary owner could sweep an abandoned upload after grace. It had no authority over unrelated files. |
| Lose the process before publish, after publish or before deleting a file | Reopen through the graph manifest. Preserve the old version before publication and the accepted replacement after it. Repeating the interrupted sweep did not remove reachable bytes. |

**Collection boundary.** A protected snapshot covers a live reader in
the cooperating runtime. A different process needs the graph's maintenance
coordination or a durable root. The test sweeper had exclusive ownership
of its temporary directory. Neither that experiment nor an object-store
listing authorizes production deletion. Refuse unknown origins and
borrowed bases until their owner can protect the exact selected ranges.
Keep every accepted branch, retained history, durable tag and active
reader in the mark set. Read failure or a short live range stops the
sweep. A new upload needs protection through graph publication. A
publication with an uncertain result needs reconciliation before any
orphan action.

In the isolated engine run these controls as follows. Use a disposable
filesystem with capacity for both sides of an update. Run the subprocess
crash test separately. For memory measurements run each size in a fresh
process and measure the test process, excluding Cargo and compilation.

```sh
export RUST_MIN_STACK=16777216
export LANCE_UPLOAD_CONCURRENCY=2 LANCE_INITIAL_UPLOAD_SIZE=5242880
cargo test --locked -p omnigraph-engine -p omnigraph-core -p omnigraph-catalog \
  --features omnigraph-engine/failpoints --lib -- \
  staged_tests::managed_graph --test-threads=1
cargo test --locked -p omnigraph-engine -p omnigraph-core -p omnigraph-catalog \
  --features omnigraph-engine/failpoints --lib -- \
  managed_graph::crash_boundaries --ignored --test-threads=1
```

The ignored `small_graph_edit` and `large_graph_edit` tests upload
64 MiB and 10 GiB, publish and read through a fresh graph handle.
The `complete_delivery` pair verifies the entire JSONL stream against
an independent encoder and requests a full fingerprint. The
`replacements` pair writes independent objects with identical content
and requires an empty change block after comparing both payloads.
Loopback RustFS and Azurite also passed the 33 MiB plus 3 byte graph
receipt and cold-read case. This leaves real provider failure, GCS,
cross-process retention and concurrent overload unqualified.

### Sharing an object across assignments

Keep the exact range selected from one accepted version. A sidecar can
contain several values of equal length. Its path and size alone cannot
identify a value. First match each destination row to the selected path,
offset and length. Only then combine the required ends for each path,
taking their maximum. One live byte keeps the whole object alive.

In `selected_blob_lives_through_its_last_assignment`, two destinations
selected the same 33 MiB plus 3 byte value. Substituting a different
object of the same length failed before publication. Successful writes
issued one HEAD each on the payload store. Neither fetched nor wrote
payload bytes. Clear the source, reselect the resulting null for each
destination in turn and run cleanup after every step. A cold reader
could still read the last destination until that cell was cleared.

Even an I/O tracker changes the experiment. With a storage wrapper,
the local directory could no longer prove direct ownership and the
last aged object remained. Reopening the same disposable graph through
its unwrapped owner reclaimed that object and kept the other one.
The wrapped run checks the requests and the conservative refusal.
The unwrapped run checks reclamation. Neither authorizes collection
of an arbitrary storage prefix.

The fixture binds selected cells to the native keyed update. It does
not implement the [query language's selection and conflict rules](#keep-payloads-out-of-row-execution).
That path must repeat selection on retry and compare competing values
by content when their physical placements differ.

### Selecting cells in a query

The GQ 3 experiment combines
[decebf3ca](https://github.com/ModernRelay/omnigraph/tree/decebf3cab8657193f59cc0c838d2fde5ba2b2b0)
and [f04ccf054](https://github.com/lance-format/lance/tree/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9)
in a separate test build. Run `selected_assignment_keeps_the_chosen_ranges`
through the normal mutation entry point. Two source rows each have a
33 MiB plus 3 byte value. Two other rows each choose one of them with
`if` and `coalesce` while also setting a caption. The first run refused
descriptor kind 4. Decoding that kind alone left the copy charging
69,206,022 payload bytes against the 33,554,432 byte write budget.

Keep `write:1`, `write:3` and `E4`. Share the existing choice of cell
between the literal and reference paths. For a single update of an
owned table, keep each destination key and its choice of source
column and stable row. An omitted sibling selects its own cell. Resolve
the distinct selected rows in groups on the same table version. Check
their keys, convert each group with `preserve_managed_descriptors` and
interleave the results in destination order. Verify every written range
against its selected cell before graph publication. Constants, external
references, other tables, constraints on Blob columns and multiple
writes to the same table need their own admission and ownership checks.

Run `small_selected_assignment` and `large_selected_assignment` in
fresh test processes. Each update made two HEAD requests and zero
payload GETs or PUTs. Clear both sources, collect, reopen and compare
all the bytes at both destinations. The peaks and times include
writing the original inputs and checking the final values.

| Value in each source | Peak KiB | Total seconds |
|---|---:|---:|
| 64 MiB | 455,552 | 0.574 |
| 10 GiB | 465,624 | 18.816 |

In `selected_assignment_checks_conflicts_and_reorders_siblings`,
two different values of the same length failed with `E4` after
reading the first 2 MiB from each. Equal bytes in two distinct objects
required a complete comparison. The same test moved inline, packed,
dedicated and independent values between columns. The two packed
values had equal lengths and distinct offsets. Null and empty stayed
distinct on a cold read.

**Replacement during staging.** Run
`selected_assignment_reselects_after_replacement_and_cleanup` alone
with failpoints. Park the writer after staging and its early head
probe. Replace the source, optionally collect the aged object and
then release the writer. The two sessions either shared their
coordinator or opened the graph separately.

| Writer's view | Old bytes | Result |
|---|---|---|
| Same handle | Reclaimed | One new attempt used the replacement. |
| Same handle, original head required | Reclaimed | `PreconditionFailed` named the old and current heads. No retry. |
| Independent handle | Present | The exact publisher refused the stale attempt. One new attempt used the replacement. |
| Independent handle | Reclaimed | Verification stopped before the publisher with `StagedObjectExpired` and `Unpublished`. No automatic retry. |

The last case disproves the assumption that every lost race reaches
the graph compare-and-swap. Keep the existing distinction between
changed authority and a missing object. Automatically retrying every
missing object could hide a broken retained reference. In both refusal
cases the winner remained the head. A fresh, unconditional request
then copied the replacement. Every successful copy had the winner as
its parent. Clearing the source, collecting and reopening preserved the
replacement at the destination.

**Prove the replacement.** A successful detached rewrite can place the
right Blob in the new row and still leave its predecessor live. In
`graph_rejects_incomplete_or_expired_handoffs_before_moving_the_head`
and `selected_assignment_requires_the_original_row_to_leave`, stage
a legitimate update, then remove the predecessor change from the
transaction before committing it. Both early versions of the verifier
allowed a graph commit.

On the **target** version, take the keys of the written stable IDs
with `MissingRowPolicy::Error` and the row address. A source branch
can have assigned the same native ID to a different graph key. Check
each key, collect the distinct old addresses and require exactly those
positions to disappear. For a whole fragment compare its live count.
For a changed deletion file check that every prior deletion remains,
each expected offset was added and the count increased by exactly that
many. Unchanged masks need no reads. A strict insert gets fresh IDs
and removes no rows. Both tests now get `Unpublished` and see the
original head on reopen.

**A compaction can move just the source.** In
`assignment_reselects_after_compaction_of_other_rows`, exclude the
destination fragment from Lance's plan and compact the other two
fragments while the writer is parked after staging. Lance allowed
the staged transaction to move to the new pin in all three cases.
A PUT then failed its snapshot check. A query copying an inline cell
succeeded while the previous files existed and failed with
`NotFound` after cleanup removed them both.

The graph must keep the transaction and the evidence that justified
it together. Refuse to rebase a proof that reads a source from an
earlier snapshot. Return through the existing pre-effect retry gate
and reselect there. All three executions then succeeded with one
retry and no carried transaction. The receipt named the compaction
as its parent and a fresh reader saw the intended value.

**Two matches for one destination.** `E4` compares values. Distinct
coordinates on the same pin can denote equal values. Conversely,
`_blobs/` object identity without the byte range would silently accept
two different packed values. Reuse exact range identity only after
resolving both cells against that pin. For an ambiguous pair, compare
bounded ranges and remember a successful result by the unordered
pair of stable rows and fields. Charge the set to the selection pool
and drop it before staging. A different attempt starts with an empty set.

Use the same conflict test above with two equal, independently uploaded
33 MiB plus 3 byte values feeding three destinations. Repeating the
comparison for every destination read 207,618,066 bytes. Sharing the
proof read 69,206,022. Selecting the very same range read zero.
The first version also succeeded with a `read_work_limit` of 10,000
despite reading both objects. Charge one unit per pair of bytes before
each read and reserve both windows together. The same limit then
refused the update before reading any payload. A limit of 2,107,152
allowed one 2 MiB window from each side and refused the next pair.
A 3 MiB query pool refused the first pair. All refusals left the
original graph head in place.

**Edge target.** Recheck against the [updated query
revision](https://github.com/ModernRelay/omnigraph/tree/9b0a3f9fcbfd4d72a1eaad62954c2d4445b361a9).
`selected_assignment_preserves_edge_endpoints_and_siblings` activates
only the edge table. Copy the incoming edge's value onto the outgoing
edge of a two-hop path. The update affected one edge and zero nodes.
The only two requests to Blob objects were HEADs. Clear the source,
collect, reopen and check both pairs of endpoints and every byte of
the selected value and the destination's unassigned sibling.

**Admit distinct targets before comparing values.** In
`selected_assignment_bounds_distinct_targets_before_comparing_values`,
link two sources to the same 8,193 destinations. Each source has its
own equal 256 KiB object. The extra target puts the update over the
8,192-row keyed limit. Previously it read both objects, 524,288 bytes,
before refusing. Count the distinct keys already selected for scalar
updates, check them against the table's pending rows and only then
select Blob values. The refusal identified the same resource, limit
and count with zero payload reads and an unchanged graph head. Charging
the 16,386 match rows would overcount destinations. A delete can chunk
its matches and keeps its own bound.

**Keep the source in the row budget through conversion.** In
`selected_assignment_charges_the_source_while_preparing_its_descriptor`,
give one source a 32 KiB key and a 256 KiB Managed value. Copy it
onto a row with a short key. The first implementation checked the
source and the converted array separately. After refusing a 16 KiB
budget it accepted the reported 33,990 bytes. The source was still
alive when Lance returned the array.

Count scalar arrays as the other keyed writes do. For each Blob
column, count the source until conversion finishes and the prepared
arrays until interleave finishes. Include the null placeholder when
present. Only the output column carries forward. Account for inline
bytes separately at their logical lengths, including repeated values.
On this build the first refusal reported 34,126 bytes. At that limit
the combined arrays needed 35,075 bytes. Both refusals left the head
unchanged. That last allowance admitted exactly one update. The test
derives the sizes from the running Arrow build. These are retained
batch charges, separate from process memory.

Repeat the two-source assignment after that change. The 64 MiB and
10 GiB cases each issued two HEADs and no other requests to the Blob
objects during the update. The full processes peaked at 414,064 and
428,324 KiB. Both cleared the sources, ran cleanup and checked every
byte after reopening. This repeat ran alongside other builds and took
1.519 and 129.627 seconds. Use the request counts to assess reuse.
The elapsed times include creating and verifying both input values.

**Separate readback from the update.** The 14,260 KiB increase above
exceeded the two-part target of 10,240 KiB. Repeat the selection with
the isolated reader from the [merge measurement](#separating-readback-from-request-history).
Use the same test binary and the same two trackers. Sample both
histories every 256 readback ranges or keep both until EOF. Alternate
which pair runs first. Each process ran one assignment and verified
both destinations from a cold handle. With two 64 MiB values the
reader checked 512 ranges. With two 10 GiB values it checked 81,920.
The update itself still issued just two HEAD requests to Blob objects.

| Change in peak KiB from 64 MiB to 10 GiB per source | Trial 1 | Trial 2 | Trial 3 |
|---|---:|---:|---:|
| After assignment, sample every 256 | +6,572 | +6,604 | +6,488 |
| After assignment, retain to EOF | +6,932 | +6,220 | +6,168 |
| After collection, sample every 256 | +6,756 | +6,756 | +6,824 |
| After collection, retain to EOF | +7,244 | +7,088 | +6,908 |
| Whole process, sample every 256 | +7,752 | +7,684 | +7,980 |
| Whole process, retain to EOF | +26,708 | +25,464 | +26,016 |

All six pairs were within target before readback. Retaining the two
request histories pushed all three of those pairs over it during
verification. The earlier run used a different reader. These controls
demonstrate the effect of retention without attributing every byte
of that run to tracing.

Check the resolved features of `lance-io` with `cargo tree`. The
engine, core and catalog test selection includes `test-util`. The
normal and build dependencies of the CLI and server omit it on both
experimental revisions and the release path. On the experimental
revisions, [the tracker](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-io/src/utils/tracking_store.rs#L239-L264)
records paths and ranges with that feature and keeps counters
otherwise. This single-writer check leaves concurrency and provider
memory open.

### Merging selected rows

Keep `merge:1` and the single graph publication. When source and target
changed different rows of one table, adopting either table drops an
edit. The general merge already classifies source rows. Let each scratch
table retain its source version and store one native row ID beside the
ordinary fields of each selected row. Reuse the existing chunk limits.
This adds a lookup on the protected source per chunk and keeps payload
size out of scratch. A row ID has meaning only within that selection.

In `divergent_merge_keeps_the_selected_ranges`, take the ID column,
all Blob descriptors and physical addresses together. Check the keys
against the scratch rows. Use the [native batch
rewrite](#native-staged-transactions) to prepare all Blob columns.
Charge inline bytes. Require the
same incarnation, schema, storage handle and root. Legitimate branch
sessions here had different caches. Bind the written values by graph
key and column, never by a native ID from the other branch. Check
removals against the old deletion masks before relying on unchanged
files. Reject unsupported origins.

- Withhold one of two incoming objects. The detached preparation failed
  with unpublished evidence and a cold reader saw the original head.
  Restoration and retry cost two payload HEADs, zero payload reads and
  zero payload writes. Delete the source branch, sweep, reopen and check
  both values and the target's independent edit byte for byte.
- `divergent_merge_chains_inserts_updates_and_deletes` also inserted
  a row with the ordinary key absence check and deleted another row.
  One graph commit published all three effects. A reader kept the
  deleted object alive past branch removal. Its final release let the
  exclusive fixture owner reclaim that object.
- `divergent_merges_compare_competing_uploads_by_value` exercised
  competing edits to the same key. Equal bytes in different objects
  converged without replacing the target version. Equal lengths with
  different bytes conflicted.
- A proposal is also a root. Delete its source, reopen and sweep in
  `proposed_merge_keeps_a_deleted_source_until_settlement`. Compare
  dropping the proposal, advancing the target and publishing it.
  A published row owns the bytes until its last retained reference
  disappears.

In `divergent_merge_carries_mixed_columns_by_key`, two 96 KiB cells in
each of two columns shared one file. The
[rolling pack](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/blob/write.rs#L640-L688)
is shared across fields with the same pack threshold. Four different
values started at 0, 96, 192 and 288 KiB. One additional object held a
dedicated value. The merge made two HEAD requests. Verify the captions,
each column's path and offset, all bytes, nulls and empty values after
a cold open. Clearing three packed cells and sweeping after each left
the fourth value intact. Clearing the last one allowed reclamation.

### Activating a mixed table

An accepted table can already hold several placements. Test the existing
rows in `metadata_activation_and_compaction_keep_a_shared_sidecar_range`.
Start with a null, an empty value, two 17-byte values, two 96 KiB
values sharing a packed file, and a dedicated 5 MiB plus 5 byte object.
Check the actual Lance kinds before running the migration.

- Withhold the packed file, then truncate it just short of the later
  value. Both attempts failed with unpublished evidence. A cold open
  returned the original head and table version. Restoration allowed
  metadata activation without rewriting a fragment.
- Assign the later range to another row. Replacing its evidence with
  the earlier range was rejected. Substituting the wrong 17-byte value
  also failed. Lance copies inline bytes into a different data file,
  where the same offset and length can describe different contents.
  Compare those bytes exactly. Preserve empty and null separately.
- Compact, clear the two original packed rows and run cleanup. The
  remaining destination still read its selected range at the original
  nonzero offset. The dedicated and inline values were intact. After
  clearing the last destination the old pack could be removed. Repeat
  cleanup to check that the result is stable.

This proof covers local, top-level fields on owned tables. Before
resolving a column, validate every descriptor. The
[native locator](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/blob/locate.rs#L242-L264)
can ask for an external object's size. This migration refuses such
columns before resolution. It also refuses overlays and borrowed
bases. Keep external policy, origin validation and the memory charge
for inline copies in the graph adapter.

Request the stable row ID and physical row address in the descriptor
scan. The ID connects the old and new logical rows. Each address
belongs to one scanned version. Resolve the values through
[`Dataset::locate_blobs`](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance/src/dataset.rs#L2004-L2039)
using the addresses from that same batch. Resolve any siblings of
an edited row in a single take. This avoids a second lookup by stable
ID for every projected descriptor column.

For the mixed-table fixture run the same test three times in fresh
processes with `--nocapture`. From the first activation attempt through
optimization, the tracker counted 71 data-file ranges and 100,886
requested bytes per run using repeated row selection. Using the scanned
addresses reduced that to 62 ranges and 86,133 bytes in each run.
Sidecars received seven or eight HEAD requests including the failed
activation attempts. A refusal can cancel other in-flight probes.
These counts describe one local layout and include the fixture's
verification reads.

### Compaction through a graph commit

On an owned, activated V2_2 table the [native rewrite](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/optimize/execution.rs#L610-L653)
can [carry a Managed range](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/blob/managed.rs#L1322-L1429)
while still copying inline bytes. A reference to a large object would
otherwise force one row per batch. Charge the entire logical size against
the operator's ceiling. Count only the bytes a task can materialize
when sizing its batches. Keep conservative sizing for other placements
and formats.

In `optimize_preserves_the_ranges_of_reordered_live_rows`, update two
different keys with equal lengths of 33 MiB plus 3 bytes in reverse order.
Keep a null row, age both objects and run these controls.

- A ceiling one byte below the sum deferred the table before a data file
  was written. Withholding one object at the exact ceiling produced an
  unpublished failure and left the cold graph head unchanged.
- Restoring it allowed the rewrite. The task's batch allowance went
  from one row to Lance's 8,192-row default. The trace contained two
  object HEADs and no payload reads or writes. Compaction reduced the
  number of fragments. The resulting change block was empty. After
  cleanup, a fresh reader checked the start and end of both objects.
  Clearing the null row remained a no-op.

Before accepting a rewrite, compare the old and new streams of live
stable IDs and complete descriptors for each rewrite group. Compare
slices across batch boundaries, consume both streams to the end and
check untouched fragments. Check each surviving range against storage,
coalescing by object within a batch only after matching the cells.
Keep the ordinary staged data and index checks. The experiment refuses
external values, overlays and borrowed bases. Verify any [copied
inline values](#activating-a-mixed-table) by their bytes. This adds two descriptor
scans for the affected groups inside the publication path. Measure that
cost before extending the proof to production.

### Refusing old graph clients

Table flags cannot gate a graph upgrade. An unmodified Omnigraph
[0.18.1 binary](https://github.com/ModernRelay/omnigraph/commit/d0d3d7ea56faafbd8ec3edf9993180b1239fc961)
opened the schema of the temporary v20 graph both before and after
one table published a Managed value. A table feature can only protect
an operation that checks that table.

Rehearse a future graph stamp on that disposable graph. On v21 the same
binary refused schema inspection, Blob stat on main and a retained branch,
branch creation, Blob clear and confirmed cleanup. The commands that
accept a shallow clone also refused it through a fresh overlay. The
offline upgrade check reported a newer format. The catalog version and
object contents stayed unchanged. Run
`previous_cli_refuses_a_future_manifest_before_graph_work` with
`--ignored --nocapture` and the release CLI on PATH. Its subprocess
uses an empty home and explicit local targets.

The `future_manifest_refuses_publication_and_collection_on_an_open_handle`
test also held an engine session open across the stamp change.
Cleanup planning, cleanup, branch creation, Blob clear and a cold open
all refused. An immutable snapshot captured beforehand still returned
the original bytes. The manifest version did not advance.

This is a compatibility test with one older binary. No format version
was allocated. The internal schema stamp must also exclude stale handles
that were already open, historical reads, restore and native maintenance.
Prove that across the supported versions before adopting it as the
activation mechanism. Keep this separate from per-table feature flags
and the Lance file version.

### Native staged transactions

[Staged merge-insert](https://github.com/lance-format/lance/pull/12955)
combines several edits and scans of one table. A graph write needs a
different output. It must start at the table version the graph selected,
keep the result detached and publish all participating table pins in
one graph commit. The same path must work when the selected version
was itself detached.

On [Lance 024687025](https://github.com/lance-format/lance/blob/0246870257516ae0b2831b7cff917d0905dc567b/rust/lance/src/dataset/staged.rs#L216-L225),
`begin_experimental_transaction` rejects that input. Its
[commit builder](https://github.com/lance-format/lance/blob/0246870257516ae0b2831b7cff917d0905dc567b/rust/lance/src/dataset/staged.rs#L488-L511)
publishes the table. Keep `execute_uncommitted`, validate the operation
and its affected rows, commit detached and let the graph own visibility.
Test the next edit against the version accepted by the previous one.
A test that starts only at a native table head misses this requirement.

For rewrites within a table, use
[`prepare_blob_descriptors_for_target`](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance/src/dataset/blob/managed.rs#L356-L373)
on a projected descriptor batch with physical row addresses. The
[base mapping](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/blob/managed.rs#L1063-L1174)
answers the storage question. The graph must still prove which source
was selected and keep it alive. The field-level helper remains useful
for assigning a single cell.

A logical copy returns each locally stored value as bytes. The
[updated scan](https://github.com/lance-format/lance/blob/0246870257516ae0b2831b7cff917d0905dc567b/rust/lance/src/dataset/scanner/plan.rs#L462-L546)
splits at a 64 MiB target. Its
[splitter](https://github.com/lance-format/lance/blob/0246870257516ae0b2831b7cff917d0905dc567b/rust/lance-table-runtime/src/blob/rewrite.rs#L1136-L1161)
always admits one row. In
`logical_copy_and_prepared_rewrite_disagree_on_payload_cost`, use a
single Managed value of 67,108,867 bytes. On both revisions the logical
scan issued five payload requests totaling 67,108,867 bytes. The prepared
rewrite issued none. Its Arrow batch occupied about 1.2 KiB. This is
a per-batch measure. Only the range reader bounds work within one value.

Keep automatic table cleanup disabled. Even though [upstream
cleanup](https://github.com/lance-format/lance/pull/12533) can now run
asynchronously, the [native cleanup entry point](https://github.com/lance-format/lance/blob/0246870257516ae0b2831b7cff917d0905dc567b/rust/lance/src/dataset/cleanup.rs#L894-L902)
refuses a detached version. Forward the [new manifest
hooks](https://github.com/lance-format/lance/pull/13687) through
storage adapters. They protect table identity on replacement. They
cannot enumerate the graph's roots.

### Compatibility and cost replay

The [initial migration failures](#lance-migration-review) preceded this
adapter. The follow-up reran the catalog, core, engine, write and
failpoint suites with the API and Lance surface guards. It checked
relocated roots, packed nulls, branch sessions, detached physical
parents, concurrent updates, a zero-training-row vector index and
cancelled CPU work. The validation kept graph publication and Managed
activation separate.

The deterministic storage scenario compared two traces per revision.
The 290 operation and action pairs totaled 5,861 calls on released Lance
and 5,496 on the isolated port. This is a fixture count. It does not
predict latency. The port traded fewer manifest and branch HEADs for
some additional range reads.

- A warm fingerprint read 15 objects or ranges in the first port. A
  fresh 1 MiB metadata cache scoped to the comparison let Lance reuse
  the transaction from the manifest while preserving the exact pin
  checks. The count reached 7, versus 9 on the released build. Choose
  the historical schema sample in a stable order. Picking the first
  table in a randomized map changed the replay count.
- `Optimize` went from 49 to 91 reads and 50 to 61 writes. The new
  index coverage receipts cost 11 reads and writes and the index
  files added 26 HEADs. The remaining five reads were the net change
  in manifest requests. Merge also recorded ref intents and additional
  scratch writes. The new cost table belongs only to the isolated port.

Run `cargo test --locked --test scenarios dst_bench_cost_count_golden -- --exact`
from `crates/omnigraph-dst`. Compare the counts before changing the
golden. The cost of a lookup and the cost of preserving every retained
version both matter for this workload.

One pair out of 45 on the port also differed between replays. The
`_audit` step recorded 503 and 505 reads. The extra requests read the
same 639-byte B-tree page file in the world and history checks.
Instrument that read and yield twice after the store returns it.
The [speculative read](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-index/src/scalar/btree.rs#L2286-L2329)
can still be pending when [the lookup consumes the result](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-index/src/scalar/btree.rs#L2385-L2398).
The same file then took a second read through the ordinary page opener.
Across the two runs of the scenario, this file went from 14 requests
to 28. Disabling parallel I/O suppressed the extra reads and changed
six other costs. Keep the exact guard and treat this variability as
unresolved. Changing global parallelism would change the workload.

### Replaying the next Lance revision

On [024687025](https://github.com/lance-format/lance/tree/0246870257516ae0b2831b7cff917d0905dc567b),
run the same storage scenario against the isolated cost table. Seven
rows changed. Six repeats produced the same differences. Also run
`durable_head_lookup_cost` and `checkpoint_retention_cost` with their
original scan settings. Both controls failed their cost checks. The
compacted local cases below start at depth 20. Object calls include
metadata. Each head lookup returned ten results. The list returned three.

| Cold scan | Calls on `f04ccf054` | Calls on `024687025` | Bytes before | Bytes after |
|---|---:|---:|---:|---:|
| Head, one uncovered fragment | 13 | 18 | 53,298 | 52,274 |
| Head, eight uncovered fragments | 28 | 40 | 77,808 | 103,160 |
| List, bounded tail | 26 | 29 | 72,289 | 86,849 |

The head lookup with eight uncovered fragments scanned nine fragments
on the earlier revision and eighteen on the later one. A separate
control requested `MaterializationStyle::AllEarly` in both fixtures,
as the catalog already does for narrow rows. The original assertions
passed. Keep the default-plan failures visible when assessing a new
pin. A second pass for a narrow row carries a different cost from a
deferred read of a large property.

### Rechecking the query revision

With Lance 15 the [local baseline](https://github.com/ModernRelay/omnigraph/tree/c77b3876339439890b20b7ca5376adad0d65dcd6)
and the [mainline baseline](https://github.com/ModernRelay/omnigraph/tree/388dfbe93c00d52298bdf86c22e3ab99ae30c39a)
change the same five counts. The scalar-only patches
(`UpdatePatchBlob16K`, `UpdatePatchBlob128K`, `UpdatePatchBlob1M`)
and the fallback to a patch (`UpdateRowsOverBudget`) each lose one
`l.list`. The new file carries no Blob column. The whole-row rewrite
(`UpdateRowsBlob1M`) adds one `l.get` to inspect its descriptor.
This takes the two fixtures from 5,415 to 5,412 calls across 249 counts
and from 5,864 to 5,861 across 290. The query revision adds other
operations with their own expectations.

Treat language behavior and storage cost as independent gates. On
[GQ 3](https://github.com/ModernRelay/omnigraph/tree/decebf3cab8657193f59cc0c838d2fde5ba2b2b0)
with the released dependency, trace `dst_bench_cost_count_golden` twice
each before and after adding Blob verification. The four exact traces
had 340 operation and action pairs apiece. Twenty-one counts changed.
Ten extra table data range reads and eleven fewer table data lists
took the total from 6,158 to 6,157. The extra reads inspect staged
descriptors. A table listing cannot prove the end of a selected range.
Two uninstrumented invocations then passed with the new expectations.
Use this branch's own table when evaluating the query change.

Repeat on the [later GQ 3 revision](https://github.com/ModernRelay/omnigraph/tree/9b0a3f9fcbfd4d72a1eaad62954c2d4445b361a9)
with Lance 15. The first layer passed all 728 cases in
`gq_logic_tests` and both counting passes against that same 340-row
table. This run preceded the separate correction to when a materializing
writer returns its frame to the input stream.

On the isolated `f04ccf054` port the counting passes agreed with each
other and failed the released reference. Of 340 counts, 112 changed.
The total fell from 6,157 to 5,889. There were 313 fewer `l.get` calls
(including HEAD), 36 more `l.put`, five more `l.list` and four more
`l.delete`. `Optimize` alone went from 58 to 102 reads and from 56 to
68 writes. Keep the released table. The dependency change has a cost
profile of its own.

Trace each call at the cost ledger, then repeat the same binary four
more times. Eight of the ten passes matched the uninstrumented counts
exactly. Across these passes, the net savings included 349 fewer HEADs
on table manifests and 202 fewer on branch refs. During `Optimize`,
24 more B-tree HEADs, two more B-tree range reads, 12 reads of staged
index coverage and six net manifest reads accounted for all 44 extra
reads. The 12 additional writes recorded staged coverage.

Three traced runs failed the reference check. Two failed replay first.
In the latter runs a node B-tree page in `ExistsBlockFewKeys` was read
twice and once, and an edge B-tree page during verification was read
nine times and eight. Both byte ranges were `0..639`. Keep these
observations separate from the 112 differences that appeared with
and without tracing.

On the isolated `f04ccf054` port, the same query revision failed three
full-text checks. The dependency audit caught the version change. The
native builder and the measured fingerprints exposed a change in word
boundaries. For example, the native guard fed the standard profile
an `e`, a combining acute accent and `tude`. It expected two tokens,
`e` and `tude`. The port returned one, including the accent. The
original and later delivery builds failed on that same input.
Across 97 probes per path the native token sequences changed
in 8, 4 and 5 cases for standard, folded and English. The normalized
analyzer changed in two cases per profile.

A diagnostic kept the same filters and used
[`SimpleTokenizer::alphanumeric_only`](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-tokenizer/src/simple_tokenizer.rs)
for both paths. All six historical fingerprints matched again.
[The native builder](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-index/src/scalar/inverted/tokenizer.rs#L1266-L1279)
uses those boundaries when reopening old unpartitioned indexes.
[Its ordinary simple tokenizer](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-index/src/scalar/inverted/tokenizer.rs#L1368-L1377)
uses the new default.

### Replaying the same text query

The [GQ 3 lexical scan](https://github.com/ModernRelay/omnigraph/blob/9b0a3f9fcbfd4d72a1eaad62954c2d4445b361a9/crates/omnigraph/src/engine/lexical.rs)
evaluates every `match_terms` call directly. It uses the profile's
Lance tokenizer even when the field has no full-text index. A
dependency upgrade can therefore change rows on a read-only graph.

To reproduce, make a node with a keyed slug, a nullable Blob and
four string fields. Use plain `@index` on the first string. Give
each other string a full-text index with one of `standard_v1`,
`standard_folded_v1` and `english_v1`. Put the same text in every
string on a row. Use five rows with the following values.

| Slug | Text | Code points |
|---|---|---|
| bare | क | U+0915 |
| decomposed | क़ | U+0915 U+093C |
| precomposed | क़ | U+0958 |
| other | ख | U+0916 |
| latin | base | ASCII |

Write with the Lance 15 build. At the same accepted graph commit,
query each field with `match_terms($d.body, terms($q, mode: any))`
substituting the field for `body`. Run both readers after load,
after a full-text rebuild and after a Blob PUT on the decomposed row.
Index status reported 0, 5 and 4 of 5 rows covered on each declared
full-text index. The plain field had none. Within each reader, the
answers stayed the same across all four fields and three states.

| Search term | Lance 15 build | Port at `f04ccf054` |
|---|---|---|
| क | bare, decomposed, precomposed | bare |
| Either spelling with the mark | bare, decomposed, precomposed | decomposed, precomposed |
| base | latin | latin |

The [profile analyzer](https://github.com/ModernRelay/omnigraph/blob/9b0a3f9fcbfd4d72a1eaad62954c2d4445b361a9/crates/omnigraph-core/src/fts_analysis.rs)
normalizes to NFC before tokenizing. Here NFC represents U+0958 as
U+0915 followed by U+093C. Preserving the combining mark separates
both marked strings from the bare letter. Rebuilding an index cannot
change this scan.

In a separate copy of `lance-index`, expose its existing alphanumeric
tokenizer as a selectable option. Use it for both analysis and index
construction. The 97 probes on each of six paths recovered their
historical results, as did the queries on the Lance 15 graph. The
dependency audit and the check on the stored tokenizer name still
failed. Keep both checks.

Build a native index per profile on these raw strings, close the
dataset, reopen it and check the `MatchQuery` plan. With the new
default, each of the first three queries found only its own row.
With the trial option, the bare and decomposed queries found the
first two rows. U+0958 still found only itself. The [word filter](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-index/src/scalar/inverted/tokenizer.rs#L1337-L1351)
can compose marks within a token when folding is on. Native indexing
lacks the scan's NFC step before tokenization. Neither configuration
can supply all candidates for these exact queries. Filtering a
partial set cannot recover a
missing match. Keep the scan and require compatibility for each
accepted profile before changing its tokenizer or using its postings.

Control the order of normalization explicitly. Add an ordinal to
each row so equivalent strings still have distinct identities.
Repeat the same four queries over a freshly reopened index for
each profile and tokenizer. Normalize with NFC before constructing
the index, before looking up a term, on both inputs or on neither.
Compare the returned ordinals with each reader's own exact scan.

| Inputs normalized before tokenization | Default, disagreements in 12 | Trial, disagreements in 12 |
|---|---:|---:|
| Neither | 6 | 9 |
| Search text only | 6 | 9 |
| Indexed text only | 3 | 3 |
| Both | 0 | 0 |

For example, normalizing only the indexed strings left a lookup for
U+0958 with no hits in either build. Normalizing both inputs recovered
two hits with the default and three with the trial. The two builds
still disagree on the profile. This fixture establishes why matching
the tokenizer alone is insufficient. Keep original property values
intact and test any proposed indexing path against the exact scan.

### Reading table pins across builds

Write a disposable graph with each GQ 3 CLI in turn. In both readers,
open a snapshot, list the latest commit, read all five slugs and search
for the Latin control. Check the empty graph first. Repeat after load,
after rebuilding the indexes and after the Blob PUT. The Lance 15 reader
could open snapshots and list commits on the port's graph at every step.
Both queries succeeded on the empty graph. They returned an internal
version and transaction mismatch at each populated step, starting with
the load before the first Blob PUT. The port read these rows on the
Lance 15 graph.

Repeat with a third reader that observes the port's cold pin check
without changing its decision. Compare the same graph commit and, on
each error, require the reported version to be the one observed.
For all six populated pins the physical version and the transaction
record's UUID matched the graph registration. The
[older parser](https://github.com/ModernRelay/omnigraph/blob/9b0a3f9fcbfd4d72a1eaad62954c2d4445b361a9/crates/omnigraph-core/src/staging.rs#L39-L50)
accepted all six filenames and recovered the right read version.
It recovered the transaction UUID only on the three Lance 15 pins.
The [new writer](https://github.com/lance-format/lance/blob/f04ccf054cf7016f40ab64b6fde3d2ba4afd00a9/rust/lance-table-runtime/src/commit/publish.rs#L323-L329)
uses a fresh ID for the filename. The port checks the transaction
record and the version together.

A useful rollback test must read a populated table. Qualify this change
before any graph can publish new Managed references. Keep the version
and transaction checks at every open.

### Replaying B-tree page reads

The `024687025` replay also produced 509 and 508 `_audit` reads on two
passes over the same scenario. The differing request in a path trace
was a second GET of bytes 0 through 638 of one edge B-tree page during
the history check. Inject two or four scheduler yields after the test
store returns a 639-byte page. Across both passes the unmodified
reader issued 24 such reads against 13 without extra yields. Retaining
the pending opener until the first request for a page reduced that
to 18 against 12. An index rebuilt from
[shared lookup state](https://github.com/lance-format/lance/blob/0246870257516ae0b2831b7cff917d0905dc567b/rust/lance-index/src/scalar/btree/cache_state.rs)
constructs a fresh lazy reader. A pending read attached only to the
original index cannot survive that step. Keep diagnostic changes out
of the dependency pin and the cost table.

To distinguish discarded work from repeated demand, run a second
control on the same revision. Keep the pending reader in both cases.
On a cache miss, let only the caller that opened the index keep it
when the returned state shares that exact page lookup. Waiters and
cache hits still [reconstruct from the shared state](https://github.com/lance-format/lance/blob/0246870257516ae0b2831b7cff917d0905dc567b/rust/lance-index/src/scalar/registry.rs).
No reader goes into the shared state.

| Two passes of the audit | No extra yield | Two yields | Four yields |
|---|---:|---:|---:|
| Reconstruct for every caller, 639-byte page GETs | 12 | 18 | 18 |
| Keep the opening caller's reader, 639-byte page GETs | 12 | 12 | 12 |
| Keep the opening caller's reader, all GETs | 1,016 | 1,016 | 1,016 |

Each of the world, session and read-only checks lost one duplicate
per pass with two or four yields. The history check stayed at three
per pass. Count calls per object and phase across runs. Serialized
manifest lengths can vary independently. All three runs that reused
the opening reader still differed from the earlier golden in the same
seven rows. This isolates one cause of variation in this fixture.
Reader sharing across storage handles and the migration remain open.

Keep the replay check on the beta revision as well.
At `f04ccf054` one invocation differed on one of 290 counts between
passes. It counted 1,311 and 1,312 `l.get` calls under `_verify`. Three more
invocations of that same test binary immediately agreed with the
golden. This failure involved verification during the run. The
`_audit` discrepancy above involved the final reopen. Without a
request trace for that first failure its exact cause is unknown.

**Which verification read changed?** Use the same compiled scenario
for each row. In the test store, after fetching a 639-byte
`page_data.lance` file and before handing the result to Lance, yield
once for the specified tables. Count the `l.get` calls per pass. A
HEAD counts toward the total. The page columns count only GETs for
the range `0..639`.

| Yield once on | Verification calls | Node pages | Edge pages | Final audit calls | Audit pages |
|---|---:|---:|---:|---:|---:|
| Neither | 1,311 | 1 | 8 | 503 | 6 |
| Nodes | 1,312 | 2 | 8 | 503 | 6 |
| Edges | 1,319 | 1 | 16 | 509 | 12 |
| Both | 1,320 | 2 | 16 | 509 | 12 |

Both passes agreed in each row. The node page was read in the
membership query at step 20. This experiment also changed calls made
by other operations, including the two `ExistsBlock` cases. Two yields
on nodes gave 1,312 and 1,313 verification calls. Both passes fetched
the node page twice. The extra fetch on the second pass was of the
same edge page during the session check at step 26, where no yield
had been requested. The other 289 counts agreed. A total alone
cannot identify the operation responsible for a repeated read.

Restrict the yield to the `get_person` verification query on nodes.
In separate processes using the same binary, select pass A, B, both or
neither for the yield. The two passes use separate in-memory graphs.
The test still compares their counts before checking the reference.

| One yield on the membership page | Pass A | Pass B | Check that failed |
|---|---:|---:|---|
| Neither | 1,311 | 1,311 | None |
| B, two separate runs | 1,311 | 1,312 | Replay |
| A | 1,312 | 1,311 | Replay |
| Both | 1,312 | 1,312 | Reference |

In each selected pass the trace showed a second GET for the identical
node index path and byte range at step 20. All other counts agreed.
Two yields in B gave 1,311 and 1,313. The session check at step 26
again reread the edge page. Two passes can repeat the same extra
work. Keep both checks.

### Checking Lance 17 beta.6

Repeat the pin, search and storage fixtures on
[GQ 3](https://github.com/ModernRelay/omnigraph/tree/b0587e6c084989e2cafa81f9b136fd493c51d2d6)
with streaming PUT and prepared change pages. Compare Lance 15 with
the same build using
[recorded transaction identities](https://github.com/ModernRelay/omnigraph/commit/ef8ff0edb718e39a90fe6522a0f8e0eacc14e913)
and the isolated [beta.6 port](https://github.com/lance-format/lance/tree/12ba70b58b8041983e4ce27bb6cecef4bc023106).
Keep the raw PUT ceiling. None of these fixtures qualifies a provider.

**Read a populated table before accepting a writer.** The original
reader listed beta commits and rejected all six populated queries.
Checking the physical version and recorded UUID passed all 64 cross
reads involving the revised Lance 15 build. Run all four operations
at each of the four stages, pairing the revised build with the other
two in both directions. Also alternate four writes of 4 MiB plus 131
bytes, matching each replacement against the preceding ETag. After
each write both readers checked the current bytes and read 182 bytes
starting 83 bytes before the 4 MiB boundary on every commit so far.
All 32 full reads and 80 pinned ranges matched.

**Check the query results separately.** The two Lance 15 builds
agreed on all 48 searches. The revised reader and beta disagreed on
36 of 48 in each direction, including on the field without a full-text
index. Even after normalizing documents and queries to NFC, nine of
twelve native searches differed across the reopened indexes. Rebuilding
an index cannot repair a change in the exact scan.

**Carry the configured handler through cleanup.** For `reclaim:1`,
extend the handler fixture in `lance_clone` with a staged version 3.
List that one version, resolve the tip and an explicit version 4 at
the staging path, and return a distinct registered path as the record
backing version 3. The wrapper used the default cleanup listing and
returned no entry. Forwarding all three
[cleanup methods](https://github.com/lance-format/lance/blob/12ba70b58b8041983e4ce27bb6cecef4bc023106/rust/lance-table/src/io/commit.rs#L1284-L1340)
passed the same test. Discovery and lookup must leave staging in place.
An ordinary checkout can repair a commit. Never use that side effect
to establish what collection may delete.

**Keep both storage checks.** Of 340 counts, 113 changed between the
original Lance 15 build and beta. Total calls fell from 6,157 to 5,893
while `Optimize` added 44 reads and 12 writes. One of twelve beta
runs replayed at 5,894 calls. The extra read was in `ExistsBlockFewKeys`.
Run that scenario alone 128 times per build with `arm_with_paths`.
Both Lance 15 builds made 23 reads every time. Beta made 18 reads
126 times and 19 twice. Both longer traces fetched the same node
index page range `0..639` twice within one run. The earlier replay
had no path trace. We cannot identify the extra object in that run.

### Comparison and delivery at scale

The comparison must hold two slices to test exact equality. It can issue
their reads together or in sequence. To distinguish bytes returned from
resident memory, fix the upload configuration at two 5 MiB parts, create
two independent equal objects, reopen the graph and require an empty diff.
Use the same Linux test executable within a configuration. Alternate fresh
64 MiB and 10 GiB processes three times. The figures below are the changes
in peak resident KiB in each pair. The target is at most 10,240 KiB.

| Requests for one pair | Trial 1 | Trial 2 | Trial 3 |
|---|---:|---:|---:|
| Concurrent, 4 MiB each | +43,568 | +14,468 | +31,056 |
| Sequential, 4 MiB each | +10,664 | −2,220 | +6,540 |
| Concurrent, 2 MiB each | +14,544 | +20,912 | +25,532 |
| Sequential, 2 MiB each | +6,492 | +3,884 | +3,292 |

Concurrent reads exceeded the target even when their two buffers fit
in 4 MiB. The sampled peaks came during reads. These measurements include
the allocator and worker threads and do not identify the cause of retained
memory. Choose one outstanding request and share one range budget between
the two sides. This doubles the request count for a full comparison
against 4 MiB reads. The timings varied substantially on this shared
machine. Measure latency on the target providers before tuning further.

For the `change_delivery` pair, first reject the first output chunk,
then retry and compare every byte of both images with an independent
encoder. At 10 GiB per side this checked 28,633,115,557 bytes of SDK
change JSON including the newline. Growth over the corresponding 64 MiB
process was +2,152, +2,140 and −2,080 KiB. This test exercises a commit
reader and an awaited sink in the isolated build. It does not measure
a production HTTP response or a client decoding one.

The `feed_delivery` pair repeated the two-image check through the
change-feed enumerator. It delivered the same number of bytes. The
three peak changes were +1,328, +1,480 and +996 KiB.
`paused_feed_only_protects_unfinished_images_until_cancellation`
stopped the sink on its first output chunk. A second handle replaced
the value and ran cleanup while the feed was paused. Both images
survived. Cancelling the reader released both pins. After collection
the old cursor returned `ChangeFeedGap`. A saved cursor or cached
plan alone must never serve as a retention root.

### Separating readback from request history

Use `small_merge_delivery` and `large_merge_delivery` to repeat the
[divergent merge](#merging-selected-rows). Vary one incoming value from
64 MiB to 10 GiB. Keep both other edits near 33 MiB. The successful
merge checked the two incoming objects with HEAD and transferred no
payload. A cold reader subsequently verified every byte in 256 KiB
ranges after source deletion and collection.

Lance's test instrumentation retains a record for every request even
after the merge probe is gone. Sample `io_stats_incremental` every
256 readback ranges and again at EOF. As a control, use the
`merge_traced` pair to sample only at EOF. Record the range count and
check the byte total in both configurations. The following table gives the
difference in peak resident KiB between fresh processes. Each row
used one binary. Alternate the two controls for three repetitions.

| Lance revision | Request history | Trial 1 | Trial 2 | Trial 3 |
|---|---|---:|---:|---:|
| `f04ccf054` | Sample every 256 | −252 | −16 | −384 |
| `f04ccf054` | Retain to EOF | +7,096 | +12,592 | +10,544 |
| `024687025` | Sample every 256 | −1,516 | −164 | −984 |
| `024687025` | Retain to EOF | +5,476 | +7,160 | +5,140 |

Retaining the trace crossed the 10 MiB growth target twice. All six
incremental runs met it. The negative differences are small compared
with the process baseline. This bounds the observed growth for this
fixture. Admission under concurrency still needs a separate measurement.

A full parallel run exposed a second measurement error. Two readers
used the same local backend. One test drained a request log containing
152,829,965 bytes when it expected 103,809,034. Give the cold reader
its own `QueryIoProbes` wrapper, count the ranges at the storage layer,
and drain both logs together. Assert the exact request count as well
as the bytes. The 64 MiB case read 522 ranges totaling 136,314,887
bytes and the 10 GiB case read 41,226 ranges totaling 10,806,624,263
bytes. With this isolation, three pairs on `f04ccf054` measured
−600, −872 and +1,312 KiB. Keeping both histories until EOF cost
+15,492, +15,700 and +15,072 KiB in the same binary. Include neither
form of request logging in a production memory budget without measuring
its lifetime.

### Delivering a page with two large images

The follow-up build keeps `read:5–7` and `read:12` for Sync. Its input
is one change whose before and after images can each exceed every buffer
on the route. The collecting SDK stays available to callers that can own
the result. An additional prepared page has a fixed selection, a fallible
writer and a continuation that the writer returns only after success.
A sink that fails partway must discard the partial page and use the prior
position. A client may lose the last response after consuming it, so this
still provides at-least-once delivery.

**Selection.** Apply the operation filter at the ordered merge and
at the pruned candidate scan. Equal keys can only yield an update.
With an insert-only filter, the equal-length replacement test went from
two payload reads to zero. An admitted update needs an exact comparison
when physical identity and lengths are inconclusive. Even a full page
can need such a comparison. Its token promises a further change. In
`commit_changes_suppress_unchanged_blob_rows_and_physical_only_commits`,
rewrite two rows, change a scalar in the first and ask for one row.
Relocate the second row's one-byte Blob, first keeping the byte and then
changing it. Both runs read two images of the first row and compared two
values of the second. Only the second run issued a token. Speculative
tokens would force a caller to fetch an empty page to learn it was done.

**Retention.** A feed holds the capture gate while acquiring protection
for the first pair of snapshots. Keep the child as the next parent,
reacquire the gate to protect the next child on the same cut, and release
it before comparison. Each completed block retains only pins for
outstanding image reads. This lets collection proceed while storage or
the caller is slow. Holding one gate across the poll blocked collection
for the entire 15-second test deadline. With the handoff,
`change_feed_releases_capture_before_opening_blob_images` completed
collection while selection was parked and delivered the original bytes.
The last outstanding reader still protects its ranges. This proof uses
the cooperating runtime's retention mechanism.

**Wire format.** The API writer splits the ordinary typed envelope at
its empty array and each image at its properties field. Locate fields
structurally in the serializer's own output. A value or key can contain
the same text as a marker. Respect map order for `branch diff` rows,
which carry the type name, and DTO order for `GET /diff`, which also
carries the type ID. The test
`commit_changes_and_change_feed_stream_the_collecting_dtos` compares
every response byte with the collecting API on both pages. The initial
GQ route exceeded the frame limit despite `limit 1`. The shared writer
passed for both endpoint forms.

Reserve the existing export queue only for deferred pages. The producer
is polled by its body. A failure before headers takes the usual error
path. A later failure must interrupt the body. Drop cancels the producer
and releases read pins, while a retained frame still owns its allocation
credit. The queue covers three frames and one pending chunk at 64 KiB
each. Eight such reservations fit the process limit. A ninth waits up to
250 ms. A connected reader that never polls again can still hold a
reservation. A timeout checked only inside the producer cannot wake an
unpolled body. Measure idle connection handling at the serving boundary
before treating this as a service-wide bound.

The wait can expire because of other readers. That is a retryable
admission refusal. In `served_export_process_queue_budget_refuses_then_releases`,
hold eight export responses open. A 49,152-byte Blob fits in one base64
chunk and its change page succeeds. At 49,153 bytes the page needs a
reservation. Expect HTTP 429 with `Retry-After`, no effects and a retry
action for that page, a baseline and an export. Release one held body
and repeat the poll with its original cursor. Verify the full image
and the next cursor. A genuine request size violation still gets 413.

On `f04ccf054` run the `small_` and `large_` pairs of `change_delivery`,
`feed_delivery` and `diff_delivery` individually in the engine test
binary. Each rejects a chunk, retries at the same position and verifies
the full update. The larger case delivered 28,633,115,557 bytes in the
SDK change representation. In one pair per surface, peak process
memory grew by 9,700, 5,156 and 9,744 KiB respectively between two
64 MiB images and two 10 GiB images. These are single-process
observations on a local filesystem.

### Collecting a prepared page within a byte limit

A page can admit one change larger than its packing target. A Rust
caller deciding how much to collect needs a separate limit. Keep
`read:5`, `read:6` and `read:12`. In the delivery experiment,
`collect_with_limit` checks the complete selection before it materializes
the first deferred image. Count the same serialized `GraphEntityChange`
bytes used for packing, including both images. Record the computed
`u64` once on each pending change. Reusing it costs at most 64 KiB
of counters at the 8,192-change ceiling. Re-encoding the selected
rows would repeat serialization of ordinary fields. Subtracting the
remaining budget from the initial budget would undercount a solo
oversized change.

Run `change_page_packs_the_exact_wire_length_before_reading_the_next_large_value`.
Insert a document with an escaped key and another with a Blob of
8,388,610 bytes. Resume the second row with a one-byte packing target,
diff both documents together, then clear the Blob and poll across both
commits. Measure each selection against the SDK's complete serialized
changes. Drain the storage observations after selection to isolate
the reads performed while collecting. The same range appears in both
feed blocks.

| Selection on `024687025` | Exact limit in bytes | Payload bytes at the limit | Payload bytes one byte below |
|---|---:|---:|---:|
| Resumed commit | 11,184,996 | 8,388,610 | 0 |
| Two-row diff | 11,185,183 | 8,388,610 | 0 |
| Two-block poll | 22,370,232 | 16,777,220 | 0 |

Ordinary `collect` read the same payload bytes as the exact-limit
runs. A smaller limit returned `ResourceLimitExceeded` for
`collected_change_bytes` with the full required count. Retrying the
original position at the exact limit returned every change. A
caught-up feed accepted zero. The check excludes headers, continuations,
allocation overhead and any comparisons needed to select the page.
Use `write_to` when the caller cannot hold the result. Existing SDK
calls that collect without a limit still need memory for the complete
page. A mandatory limit for these calls would change their contract.

### What the compiled CLI has to retain

A reader that prints a row immediately can leave downstream consumers
with part of a failed update. The CLI experiment instead waits for a
complete typed page, including the feed's mutually exclusive checkpoint
and continuation. Store large base64 suffixes in an anonymous file.
Restore unrelated strings such as IDs before deserializing. The managed
metadata and error limits stay at 8 MiB. An oversized ordinary field
can still fail. MCP keeps its own result bound. A raw file read using
`blob get` needs neither the JSON image nor the temporary page.

On `024687025`, create two values in the disposable graph with
`delivery_fixture`. Run a fresh compiled CLI for each size and route.
A separate process generates the expected bytes in complete base64
triples, compares both entire values and checks the remaining JSON.
The initial CLI refused even a 4 MiB Managed value, because only the
engine test binary knew how to read kind 4. Compile the validated
unborrowed-table reader into the measurement client and server. This
does not enable general Managed writes.

The first 32 MiB pair passed for embedded diff and served commit
changes. The test with two 33 MiB plus three byte images covered
all six combinations of embedded or loopback HTTP with commit, feed
or diff. Each hit the receiver's scratch ceiling. In a separate
instrument give the receiver a per-page `--max-spool-bytes` argument.
The total for these two fields is `8 × ceil(34603011 / 3)`. All six
passed at 92,274,696 bytes. At one byte less each returned an error and
neither output rows nor a continuation. The switch belongs to this
experiment. Reducing a future upload allowance must leave the operator
a way to deliver previously accepted data.

Then compare two 64 MiB images with two 10 GiB images. Set the spool
allowance to 28,633,115,312 bytes, the two larger base64 suffixes.
Measure the CLI with `wait4` and the live server's high water mark
in `/proc`. The third process checking the bytes is outside both.

| Route | Output bytes for the larger change | 64 MiB peak KiB | 10 GiB peak KiB | 10 GiB seconds |
|---|---:|---:|---:|---:|
| Embedded diff | 28,633,115,921 | 422,928 | 424,160 | 366 |
| Served feed, CLI | 28,633,116,820 | 410,096 | 409,788 | 664 |
| Served feed, server | Same request | 421,924 | 422,444 | Same request |

These single runs include process startup, local filesystem work and
output verification time. The first served transfer exceeded the test
gateway's 90 seconds. The CLI returned an error without advancing the
cursor. Raise only this fixture's deadline to 2,400 seconds and repeat
both feed sizes. The complete update and the expected cursor arrived.
The temporary data alone takes 26⅔ GiB at the larger size. Check the
destination's disk budget independently of RAM and page count.

This is an anonymous loopback test. Repeat with the managed transport's
own deadlines and traffic limits. The specialized change commands can
check the typed suffixes. A general query result still needs an explicit
bound when its consumer collects arbitrary JSON. Keep the transport
supplement separate from the released-dependency range reader.

**Several small values on one page.** Keep `read:5`, `read:6`,
`read:7` and `read:12` for Sync. In the separate delivery build,
run `change_page_counts_all_encoded_bytes_before_reporting_progress`.
Use a 4 KiB metadata allowance and two 3 KiB encoded fields.
The first reader left both in memory because each was shorter than
its 64 KiB I/O buffer. It refused the page even with 6 KiB of scratch.

Decide whether to spool by total page size. Once over the threshold,
recognize a candidate at its prefix, check canonical base64 and use
the parsed image to locate each field. Buffer small writes together.
Keep ordinary fields in the metadata limit. Compare the printed JSON
byte for byte with the collecting formatter and withhold the next
position until the whole page passes.

Repeat at the 8 MiB managed threshold with 129 properties per image.
Each encoded suffix was 32 KiB. The same 8,459,550-byte fixture failed
before the change and passed with a scratch allowance of 8,454,144
bytes. The file length matched the sum of the suffixes. One byte less
refused the page. A page that fits in memory uses no scratch.


**Refusing a page.** Keep `E4`, `E5`, `read:5` and `read:12`. A scratch
allowance applies to one page of one command. On the delivery port of
`024687025`, change the last byte of a 4 MiB plus one byte value. Both
images require 11,184,816 encoded bytes together. Set the allowance
one byte short. In `parity_blob_change_pages_preserve_both_images`,
run `diff`, `commit changes` and `changes poll` on the embedded and
served paths. A successful read at the exact size must agree byte for
byte with each image.

The first CLI test looked for a message on stderr. A JSON failure
before output belongs on stdout. Parsing the result revealed a second
problem. The CLI suggested refreshing the graph. The same page would
need the same scratch on every attempt. Use `ResourceLimitExceeded`
to report `payload_too_large`, the local limit and the bytes observed
so far. Both paths now exit 1 with `effects` set to `none` and `action`
set to `fix`. No rows or continuation accompany the failure.

Then upsert two rows in one local commit. Put a three-byte update first
and the same pair of large images second. Ask for one change at a time.
With the short allowance, stdout contained the first update inside an
unfinished document. The error went to stderr. Neither stream contained
a cursor. Retrying from the old position at the exact size returned both
changes once, including through `branch diff`. A poll using the resulting
cursor returned no blocks. Discard partial JSON even if a complete row
is visible in it.


**Delivery at the PUT limit.** Repeat the same parity fixture on
`024687025` with two ordinary raw PUTs at `BLOB_WRITE_MAX_BYTES`.
Change only the last byte. For each of the six combinations of command
and transport, compare the returned graph commit and every encoded
byte of both 32 MiB images. The default allowance and an explicit
89,478,488 bytes both passed. An allowance of 89,478,487 bytes
returned the typed refusal on every route. The larger feed response
occupied 89,480,105 bytes of CLI output, including its envelope.
The scratch budget counts the encoded suffixes. The
fixture uses the existing file-relative writer. No graph activation
or increase in the PUT limit was needed.

### Raw PUT through the compiled CLI

Keep E5, `write:3` and `write:7` for Acquire. A request reserves an
ingress slot and bytes before the service reads input. Charging the
maximum for every request can disable small writes. In the disposable
build, a 64 KiB file with a 10 GiB PUT ceiling received 429 against the
default 256 MiB ingress budget. The service tried to reserve 10 GiB.

The same problem occurs at today's ceiling. In
`blob_put_raw_body_bounds_media_type_length_and_deadline`, hold all but
one byte of the ingress budget. The one-byte PUT initially got 429.
Classify the declared size once at ingress. Charge that size against
both ingress and operation budgets. Charge the maximum for an unknown
length. Keep the slot through settlement. After the fix, one byte fit,
a two-byte declaration and an unknown length got 429, and invalid and
oversized declarations kept their 400 and 413. Only the successful
request polled the body and published. Keep enforcing the declared
length while reading, including the last byte. This change needs no
new storage primitives.

For the separate transport trial on `024687025`, build a debug CLI and
server that can attach a sealed upload to the disposable graph created
by `delivery_fixture`. Keep activation, other graph handoffs and
independent object deletion in the engine tests. Start with a 1,027-byte
value, take its ETag, then conditionally replace it with a generated
file. Check the parent commit, length, new ETag, one new object, final
byte and full byte stream. Retry with the stale ETag, check the object
set again and reopen after stopping the server. Use a fresh directory
and process per case. Read the regular file directly and spool stdin
before dispatch.

Embedded and served file and stdin transfers passed with zero bytes,
one byte, 32 MiB and 33 MiB plus three bytes. An empty value remained a
value. The default client refused 32 MiB plus one byte. At the higher
test ceiling, one byte over again left the cell and object set unchanged.

For the size comparison, set the test ceiling, ingress, per-actor and
global operation byte budgets to 10 GiB, the body timeout to 1,800
seconds, and Lance's part configuration to two concurrent 5 MiB parts
on a constant-size handle. Use the local filesystem. Sample server
high water immediately after each PUT, before GET. Measure the CLI
process with `wait4`.

| PUT | 64 MiB peak KiB | 10 GiB peak KiB | Increase KiB | 10 GiB seconds |
|---|---:|---:|---:|---:|
| Embedded CLI | 406,772 | 411,476 | 4,704 | 21.407 |
| Loopback CLI | 402,632 | 403,836 | 1,204 | 21.770 |
| Loopback service | 416,740 | 417,812 | 1,072 | Same request |

Both 10 GiB reads matched every byte. The served read took 160.686
seconds including the client and verification. These are single runs
on one machine. A direct local file can avoid multipart storage. The
size comparison does not establish a bound on a provider's queues or
on many concurrent transfers. The larger budgets allocate capacity for
the entire request and are unsuitable as default memory settings. The
[writer window](#multipart-admission-and-lost-replies) and durable
storage quota must remain separate.

### Settlement of incomplete input

Keep `E4` and `write:7`. The server takes ownership before it pulls the
first chunk. An error delivered by the input stream proves that this
write never received a complete value. Losing the reply proves nothing
about the write. Only the first case lets the server tell a caller it
changed nothing.

The regression in
`blob_put_streams_chunks_and_publishes_nothing_on_a_failed_body` first
reported `unknown` and `reconcile` for a short body. The handler had
replaced the engine error with the original HTTP error and lost the
evidence that publication was impossible. Keep that evidence on the
recorded transport error. Both the current writer and the experimental
writer returned `none` and `fix` for a short, long or interrupted body.
A body timeout returned `none` and `retry`. A received 413 still included
the byte counts.

Use the same server route with a disposable activated table. Stop after
6 MiB of a declared 6,291,457-byte PUT. Both admission layers charged
6,291,457 bytes. Without a length each charged 34,603,011 bytes, the
test ceiling. A second input that would put ingress one byte over its
budget received 429 without a poll. Each failed body left both earlier
objects, the commit count, ETag and bytes unchanged. The next upload
without a declared length succeeded at the exact ceiling. Read back
every frame, releasing each before asking for another. A collector
that retains all frames until EOF stops making progress when those
frames own every available byte credit.

**One available input frame.** Keep `E5`. A pull-based stream can
lend its consumer a buffer and wait for that buffer to return. In
`materialization_returns_each_frame_before_requesting_more`, give a
producer one permit. Each frame owns it until the last copy drops.
The producer also needs the permit to check for EOF. Use one and two
bytes with and without a declared length. The source has no delay.

The first implementation kept the first frame while polling for
another so it could adopt a single frame without copying. Even one
byte stalled. Only `BlobBody::from_bytes` proves that the caller
already has the complete value. Keep that allocation. For a stream,
copy each frame into the bounded buffer and release it before polling
again. All four cases completed in one poll. The pointer check for
an already complete value still passed.

**Client and server limits.** Set the test client's limit higher than
the service's limit. A 4,094-byte body sent to a service accepting
4,093 bytes got the expected 413. With a 33 MiB plus four byte body
and a limit one byte lower, the server rejected the declaration, but
the real CLI lost the response while sending. A new read found the
old value and no new object. The CLI itself could not determine that.
It must not replay a write on a connection error.

Try an optional limit on the existing discovery response. A matching
hint avoided sending both oversized file and stdin bodies. A stale
low hint rejected a valid file without attempting the PUT. A stale
high hint still required enforcement on the server. An advisory limit
cannot be the authority for refusal. Keep the experiment out of the
protocol. If preflight is required, bind it to the actual PUT admission
or use a transport that can wait for permission to send the body.

**Temporary files.** The direct local
[writer](https://github.com/lance-format/lance/blob/0246870257516ae0b2831b7cff917d0905dc567b/rust/lance-io/src/storage.rs#L2341-L2382)
places a named temporary file in the destination directory. A normal
drop removed it on every refused input above. Run the same paused
transfer in a separate process and exit before destructors run. Two
exits at 6 MiB left two files of 6,029,312 bytes each. After both
restarts, the old value and its validator still matched. A subsequent
successful 34,603,011-byte write left all 12,058,624 temporary bytes.
A census of completed `.blob` objects alone misses this storage.

**Ownership before finalization.** On a private Linux filesystem,
give the experimental writer a separate scratch directory beside the
graph. Only the parent process owns it. Every child acquires a shared
file lock on the directory before allocating storage. The parent must
acquire that same lock exclusively to retire scratch files. A busy
lock leaves everything in place. This experiment assumes cooperating
processes on one local mount. The graph collector never uses this lock
to decide whether it can delete a table object.

Use Lance's `ManagedBlobWriter` in a private temporary root on the
same store. Require one finished primary range, exact length and the
writer's own relative path. Install the object at that relative path
under the destination table with `Storage::copy_if_not_exists`. Check
the source and destination file identity. On the tested direct local
backend, both names had the same device and inode. It was a hard
link. The second create was refused. Release the scratch link and
hand the finished range to normal graph verification.

| Stop the process | Recovery under the exclusive scratch lock | Table state on reopen |
|---|---|---|
| Paused at 6 MiB, twice | While live, takeover failed. After exit, retired 6,029,312 bytes each time. | Two original objects and the old value. |
| After finish, before installation | Retired the sealed 34,603,011-byte scratch file. | Same two objects and value. |
| After installation, before graph publication | Retired one link. The other link retained the bytes. | Three objects and the old value. |
| Subsequent successful PUT | No scratch files remained. | Four objects including the earlier unpublished upload. One new commit. |

Every repeat sweep found empty scratch. A separate temporary file in
the table directory survived throughout. Recovery must count the
installed but unpublished object until the normal graph sweep can
reclaim it. Two names for one inode do not consume twice its storage.
The experiment covers process death, not power loss, directory sync
settings, remote providers, shared mounts or production ownership.
The trade is an extra metadata operation per successful local write
and exclusive recovery of private scratch. It removes the need to
infer ownership from a temporary filename.

The same installation path ran ten positive cases. Run file input
in-process and served stdin for 0 bytes, 1 byte and 33 MiB plus 3 bytes.
Then run files both ways at 64 MiB and 10 GiB. Every case left one
new object with one link, no scratch files and a valid receipt. Read
back every byte, retry with the previous validator and reopen cold.
Every stale retry failed without writing another object.

| Local scratch experiment | 64 MiB PUT peak KiB | 10 GiB PUT peak KiB | Growth KiB | 10 GiB PUT seconds |
|---|---:|---:|---:|---:|
| Embedded CLI | 405,052 | 407,080 | 2,028 | 11.290 |
| Served CLI | 402,444 | 403,548 | 1,104 | 18.669 |
| Served process | 416,588 | 419,768 | 3,180 | same transfer |

These are single observations in a shared development box. The 10 GiB
served GET took 124.126 seconds. The local installation demonstrates
the handoff and the storage it leaves after a crash. Neither throughput
nor provider durability follows from these figures.

### Acceptance tests

Extend the [existing test owners](../dev/test-ownership.md) in this order.

1. Lance surface guards and staged table tests. Replace one row at both
   ends of small and large fragments with index coverage and a deleted
   neighbor. Require zero carried payload GET bytes and PUT bytes, one
   updated stable ID, unchanged neighbors and no fragment-wide column
   rewrite. Compare against a normal update under identical conflicts.
2. Engine Blob and collector tests plus DST. Inject failure at every boundary
   from upload completion through CAS and sweep. Race cleanup with a fresh
   upload, an old shared reference, branch deletion and a rebase. Require
   zero missing live bytes and reclamation after the last root and grace
   period. Update the storage-cost golden for changed operations.
3. CLI and server data routes. Test both sides of each ceiling, missing or
   false length, zero bytes, stale If-Match, denied access, cancellation,
   slow consumers and restart. Require one publication on success and none
   on definite failure. Compare direct and served receipts and bytes.
4. Run the same lifecycle on local, S3, Azure and GCS. At fixed concurrency
   and part size, increasing 64 MiB to 10 GiB must add at most two part
   buffers to peak resident application memory after warmup. Measure
   transport and SDK allocations, scratch, orphan bytes and object calls.
   Require one durable payload write absent retries, bounded overload
   refusal and complete feed, export, merge and fingerprint round trips.

## Rollout

1. **Keep the existing graph format.** Stream input under the current
   cap, verify staged ranges and retain exact references during collection.
   These changes work with the released writer. It still needs a
   contiguous value.
2. **Bound change delivery independently.** Exercise the prepared writer
   with two full images. Verify a failed sink or a short scratch allowance
   cannot advance the caller's position. Keep a streaming path for
   callers that cannot hold a page.
3. **Qualify the dependency before activation.** Compare actual table
   reads in both directions, including ordinary writes with no new Blob
   objects. Require the accepted query profiles, storage costs, dependency
   sources and retained history to pass review. An older client's ability
   to list commits alone gives no rollback guarantee.
4. **Enable the format explicitly.** Require keyed staging, provider
   lifecycle tests and refusal by old readers, writers and collectors.
   Only then offer the separate raw PUT ceiling, initially with the
   current default. Update the HTTP contract, generated OpenAPI, CLI
   skill, limits and release notes together. Raising the default needs
   concurrent production-shaped measurements.

## Unresolved questions

Which released Lance build passes the graph's compatibility checks? Can
existing graph capabilities exclude all old collectors? What limit can existing
SDK methods use by default on an activated graph while preserving
their compatibility obligations? These decisions precede acceptance.

## Decision log

2026-12-21. Local experiments ruled out automatic payload reuse on keyed
edits and automatic reclamation of registered uploads. Selected native
Managed objects for investigation, contingent on the gates above.

2026-12-21. Retained the existing scalar patch after the keyed controls.
Rejected full-column replacement for single-cell writes because it
restamps neighbors. Split the upstream keyed writer gate into carrying
old references and accepting verified new ones.

2026-12-22. A local Lance prototype preserved carried values and attached
new ones in keyed updates. Keep the released-interface gate open. The
experiment does not settle graph-level collection, crash recovery or
multi-base ownership.

2026-12-22. Replaced experimental binary indices with typed, attempt-local
key binding. Requiring one match per key closes the duplicate and missing
key case that aggregate counts missed.

2026-12-22. Stock Lance passed the local keyed tests with graph-owned
objects in ordinary struct fields. Test this path in the graph before
requiring an upstream change. Keep the activation gates unchanged.

2026-12-26. Prefer native references on V2_2 for the graph experiment.
The merged keyed primitives preserve an omitted range and attach a
streamed value in one detached edit. Keep the graph's retention proof
and publication gate. A detached commit can still name a missing file.
Keep descriptor scans authoritative for deleted rows and the existing
upload ceiling until the full lifecycle passes.

2026-12-26. Keep comparisons exact with one outstanding range and honor
backpressure within an exported value. The graph experiment also
checked attachment, retries, abandoned objects and retention during
collection. A second replay covered divergent merges, shared packs and
backpressure. Keep these independent from enabling a persistent writer.

2026-12-27. Reserve declared PUT bytes from the start. Keep the current
limit while qualifying provider admission, graph compatibility and the
lifetime of completed objects. The 10 GiB CLI runs used a disposable
graph and separate build.

2026-12-27. Keep the proof of each selected cell on one pinned
snapshot. Prove which old rows disappeared as well as which new
cells arrived. Bound distinct targets before comparing values and
count each comparison against the operation's work limit.

2026-12-27. Separate qualification of the storage dependency from
activation of Managed writes. The port affected an ordinary table pin
and the results of a text scan before any large Blob was written.
Keep the raw PUT ceiling and the existing compatibility checks.

2026-12-28. The [beta.6 trial](#checking-lance-17-beta6) separated the
reader fix from search and storage qualification. Require read-only
cleanup discovery through the configured handler, including staged
versions absent from ordinary listings.

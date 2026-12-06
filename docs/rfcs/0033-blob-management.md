---
rfc: "0033"
title: "Blob management"
track: maintainer
status: accepted
implementation: partial
authors:
  - OmniGraph maintainers
created: 2026-08-09
updated: 2026-12-03
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC 0033: Blob management

**Depends on:** RFC 0022 unified writes, RFC 0023 exact `id` fencing,
RFC 0028 stable schema identity, internal manifest schema v6, and Lance 10.0.0
blob-v2 (`lance.blob.v2`) on file format V2_2.
Phase 3 and the served-route lifecycle additionally depend on the accepted
[Server runtime and online deployment](2026-09-29-server-runtime-and-online-deployment.md)
contracts for operation ownership, coherent serving views, and completion.
**Surveyed:** OmniGraph `db23f58a5d97`; Lance 9.0.0 as the defect baseline;
and Lance 10.0.0 as the required implementation substrate.
**Audience:** engine, compiler, server, CLI, security, storage, maintenance,
and documentation maintainers.
**Current rollout:** Phases 0, 1, 2A (HTTP read delivery), and 2B (CLI read
delivery) are implemented on the v0.10 development line. Phase 3 (mutation:
put and clear through the engine, HTTP and the CLI) is implemented for v0.13.1,
with its decisions in the 2026-10-08 and 2026-10-10 decision-log entries.
Phase 4 (measured optimization) and the production delivery telemetry named in
§11 remain open.

This RFC is the required successor to an earlier reverted blob-delivery
experiment. The relevant evidence and decisions are restated here; no untracked
internal note is part of the contract, and nothing from the experiment is
restored merely by accepting this RFC.

---

## 0. Decision summary

OmniGraph will manage a Blob as one property cell on an existing node or edge.
The cell has three logical states: null, a managed byte sequence, or an external
reference. A managed byte sequence may be empty; null and zero bytes are never
interchangeable. Lance owns whether managed bytes are inline, packed, or in a
dedicated sidecar. OmniGraph owns graph identity, authorization, snapshot
selection, transport, boundedness, and atomic publication.

This RFC makes the following decisions:

1. Add one engine-owned, descriptor-first Blob facade. Public APIs do not expose
   `lance::dataset::BlobFile`, prepared blob structs, physical paths, or placement
   kinds.
2. Address both node and edge Blob cells by an explicit typed selector. Reads
   accept the existing branch-or-snapshot `ReadTarget`; writes target one public
   branch.
3. Add `GET` and `HEAD` delivery, bounded single-range reads, and strong
   validators for managed bytes. Add raw-byte `PUT` replacement and nullable-cell
   `DELETE` clear. Both writes are update-only and compose the existing Mutation
   staging/publication tail, return its exact commit receipt, and never add a
   Blob-specific recovery path. Served writes become cancellation-independent
   owned operations; served reads pin one runtime generation through response
   completion.
4. Add CLI parity through `blob get`, `blob stat`, `blob put`, and `blob clear`.
5. Make external-reference ingress an explicit trust decision. It is denied by
   default, allowed only beneath normalized configured bases, and never enabled
   merely by allowing a URI scheme. Server mode never accepts `file://` external
   inputs. Existing stored references remain readable.
6. Never proxy an external object through the HTTP server. A Blob read classifies
   the stored descriptor without opening the referenced store; HTTP returns a
   redirect and CLI reports the reference.
7. Reject Blob projection in `.gq` until the query result model has a real Blob
   descriptor value. The current behavior that substitutes null is silent data
   corruption at the API boundary and is removed.
8. Fix all OmniGraph empty-vs-null classification to use Arrow validity. The
   Lance 10.0.0 migration must land with an exact positive compaction guard for
   null, empty, non-empty, and neighboring payloads before this RFC is
   implemented. No production compaction skip ships. A future Lance bump whose
   guard is red is blocked unless that same change carries a fix or a tested,
   typed per-table skip. Correctness takes precedence over compaction throughput.
9. Do not add schema annotations for inline, packed, or dedicated thresholds.
   Those are physical derived state and the current Lance defaults are not an
   OmniGraph compatibility promise.

The design is deliberately a facade over Lance Blob v2, not a new blob store,
object catalog, lifecycle database, content-addressed layer, or garbage
collector.

## 1. Motivation

Blob is already an accepted schema type, but it is not currently a coherent
product capability. The write paths can ingest bytes and URIs and the export
path can reproduce them, while ordinary queries, embedded reads, server APIs,
CLI commands, maintenance, and trust boundaries disagree about what a Blob is.
The result is more dangerous than a missing feature because several existing
surfaces return plausible but false answers.

### 1.1 Current behavior

At the surveyed commit:

| Area | Current behavior |
|---|---|
| Logical schema | The compiler represents `Blob` as a `LargeBinary` placeholder. The engine replaces it with a Blob-v2 physical field when it builds a table schema. |
| Input | A `base64:` string becomes managed bytes. Every other string is treated as an external URI. |
| Overwrite | Lance `WriteParams` preserves external references with `allow_external_blob_outside_bases = true`. |
| Keyed insert/upsert and merge | Because `MergeInsertBuilder` has no `WriteParams` hook, OmniGraph sizes and materializes external payloads under the 32 MiB keyed-write ceiling. |
| Mutation update | Matching rows are rebuilt and all of their Blob payloads may be read and rewritten, including Blob properties the statement did not change. |
| Embedded read | `read_blob(type, id, property)` is node-only, current-branch-only, builds a SQL string for the `id` filter, and returns Lance's `BlobFile` directly. |
| `.gq` node projection | Blob columns are omitted from the Lance scan and reintroduced as nullable Utf8 columns containing null for every row. |
| `.gq` edge projection | Blob properties are excluded and typechecking rejects their use. |
| Export | Internal bytes are materialized and emitted as base64; external references are emitted as URIs. One row's full Blob set is indivisible scratch. |
| HTTP / CLI | There is no Blob delivery, stat, upload, or clear surface. |
| Maintenance | On the pre-migration Lance 9.0.0 baseline, `optimize` compacted Blob-v2 tables through the reachable empty-Blob defect described in §8.5. The OmniGraph 0.10 development line now pins Lance 10.0.0 and the exact fixed behavior. |

The public schema documentation also calls Blob storage `LargeBinary`. That is
only the compiler's logical placeholder. OmniGraph-created data tables use the
Blob-v2 extension struct on Lance V2_2; the documentation must distinguish
logical type from physical encoding.

### 1.2 Correctness gaps

Four defects require a design decision, not isolated patches:

1. **False null query results.** A valid non-null node Blob projected by `.gq`
   is currently returned as null. This violates the loud-integrity rule.
2. **Empty is classified as null.** Two OmniGraph descriptor helpers infer null
   from inline `position = 0`, `size = 0`, and empty URI. That is also the valid
   descriptor of a zero-length managed Blob. The mistake reaches export,
   updates, merges, and schema apply.
3. **Pinned-Lance compaction exposure.** Lance issue #7965 records an empty Blob
   being classified as null during compaction, with an additional Blob-v1 case
   that can damage neighboring payloads. `omnigraph optimize` reaches the Blob-v2
   path. Existing compaction tests contain only non-empty payloads and therefore
   do not close this case.
4. **Constraint validation is split.** Property-level `@unique` rejects Blob,
   but body-level `@unique(blob_property)` is accepted and fails only when the
   writer attempts to canonicalize the value.

### 1.3 Security and operability gaps

Treating every non-`base64:` string as an unrestricted URI lets a remote writer
ask a server to access `file://` paths or any object-store location available to
the server's credentials. Keyed modes actually read that object. This is a
server-side file/object read primitive, even if the bytes are later stored only
inside the caller's authorized graph.

Base64 is also a poor large-payload transport. It adds about one third to the
payload before JSON overhead, so a raw file that fits the 32 MiB write envelope
may not fit the served JSON body limit. There is no range delivery, no stat
operation, and no optimistic concurrency token for replacing one cell.

The long-run liability is the absence of one owner. Each new caller currently
has to rediscover descriptor validity, snapshot selection, external-reference
behavior, size accounting, and publication. This RFC centralizes those decisions
at the engine boundary and makes HTTP, CLI, export, schema apply, merge, and
maintenance consume the same meanings.

## 2. Goals and non-goals

### 2.1 Goals

- Correctly distinguish null, empty managed bytes, non-empty managed bytes, and
  external references across every engine path.
- Provide constant-memory delivery and byte-range access without exposing Lance
  types.
- Support current, branch, and historical snapshot reads with one coherent
  pinned view.
- Support node and edge Blob cells symmetrically.
- Replace or clear one existing cell through the ordinary graph commit,
  authorization, recovery, and audit mechanisms.
- Bound upload memory, download buffering, external probes, and any materialized
  row rewrite before a durable effect.
- Make the external-object trust boundary explicit and deny unsafe defaults.
- Preserve existing graph format and stored Blob-v2 data.

### 2.2 Non-goals

- A second object store, custom WAL, reference-count table, or Blob garbage
  collector.
- Upload sessions, multipart-resume tokens, or acknowledgement before graph
  publication.
- Automatic deletion, retention, replication, checksumming, or immutability of
  caller-owned external objects.
- MIME sniffing or persisted content-type metadata. V1 serves managed bytes as
  `application/octet-stream`.
- Blob comparison, search, indexing, keys, uniqueness, ordering, or ordinary
  query projection.
- User control over Lance's inline, packed-sidecar, dedicated-file, or pack-file
  thresholds.
- A public batch-Blob endpoint. Engine internals may use Lance's batched read
  APIs where doing so preserves the facade.
- Creating a missing node or edge as a side effect of uploading bytes.

## 3. Logical contract

### 3.1 Blob states

For one accepted-schema Blob property and one existing entity row:

```text
BlobCellState = Null
              | Managed { length: u64 }
              | External { uri: AbsoluteUri, offset: u64, length: Option<u64> }
```

The following rules are normative:

- `Managed { length: 0 }` is valid and is not `Null`.
- A null cell has no payload, size, range, redirect, or entity tag.
- Managed bytes are owned by the Lance dataset version. Lance may represent them
  inline, in a packed `.blob` sidecar, or in a dedicated `.blob` object without
  changing the logical state.
- An external object is owned by the URI's operator. OmniGraph stores a
  reference, does not include the object in graph cleanup, and cannot promise
  that its bytes remain stable.
- The public surface never reveals Lance's managed placement kind or physical
  path.
- V1 ingress creates whole-object external references only (`offset = 0`,
  unknown persisted length). The descriptor model carries a range so existing
  or future Lance values can be represented without changing the facade, but no
  public V1 command accepts an external offset/length.
- An external descriptor with `offset > 0` and a persisted size of 0 is not a
  valid `External` state. The central decoder refuses it as a Blob integrity
  error: Lance's external reader substitutes the object size for a size of 0
  but keeps the position, so reading it would run past the object's end. Only
  a writer outside OmniGraph can persist it.

Null detection uses only the parent struct's Arrow validity. A non-null struct
with a zero length is a non-null empty value. Field-value heuristics are
forbidden.

### 3.2 Cell selector

All Blob operations use one selector:

```rust
pub enum EntityKind {
    Node,
    Edge,
}

pub struct BlobCell {
    pub entity: EntityKind,
    pub type_name: String,
    pub id: String,
    pub property: String,
}
```

`type_name` and `property` are public graph vocabulary. They are resolved through
the accepted catalog captured with the read view; under the accepted
[serving-view contract](2026-09-29-server-runtime-and-online-deployment.md#serving-views)
that catalog, the schema token, Cedar policy, and external-Blob policy all come from the same
immutable runtime generation. The engine then carries stable table identity,
incarnation identity, and stable property identity internally.
A rename keeps those identities; drop/re-add mints a new lifetime. `table_key`,
alias, physical path, field position, and Lance version are not identity
substitutes.

Responses echo only the logical node/edge selector. They never expose a table
key, stable table/incarnation/property ID, Lance version, stable row ID, native
branch identifier, or dataset path.

Phase 1 resolves selector aliases against the handle's **current accepted
catalog**, even when the requested target is historical. After a pure type
rename, the current type alias can still select pre-rename table history because
the engine binds that alias to the selected snapshot by stable
table/incarnation identity. The previous type alias is not retained as a
compatibility alias and returns typed `BadRequest`. This is the table-identity
resolution rule; the property-name, property-lifetime, and native-branch
incarnation fences below still apply independently.

Phase 1 does **not** bridge the current property alias to a differently named
physical field in a pre-rename table version. The supplied property must be a
Blob in the current catalog and must exist under that spelling in the selected
physical schema. A target from before that property rename therefore returns
typed `BadRequest`; supplying the previous property alias is also rejected by
the current catalog. A future slice may add explicit stable-property-ID
crossing, but Phase 1 never guesses from field position or silently substitutes
the other spelling.

Physical user fields newly initialized, added, or schema-rebuilt by 0.10
persist their authoritative graph property lifetime as decimal metadata under
`omnigraph.stable_property_id`. A Blob read compares that value with the stable
property ID from the current accepted catalog. A mismatch is typed `BadRequest`:
an identically spelled field from a soft-drop/same-name-re-add is a different
property lifetime. A malformed marker is `BlobIntegrity`. Lance field IDs,
positions, and names are never graph identity.

Pre-0.10 v6 fields have no marker and are not rewritten in place. A
schema-preserving `LoadMode::Append`, `LoadMode::Merge`, or mutation write after
upgrade retains that unmarked schema. A full-table `LoadMode::Overwrite`
instead carries the 0.10 catalog schema and adopts the marker on its replacement
physical fields; it does not rewrite older versions. The compatibility exception
is deliberately narrow: a missing-marker read is allowed only when the selected
snapshot points at the exact current physical table entry. An older snapshot
fails `BadRequest` with `no persisted property-lifetime witness`, even when the
spelling matches, because it cannot prove that the property did not cross a
drop/re-add lifetime. The refusal also applies when no rename occurred. This
restriction needs no manifest-format bump or graph rebuild; a later 0.10 field
initialization, addition, schema rebuild, or full-table Overwrite carries the
marker for that new physical version.

All OmniGraph physical entity IDs are exact non-null Utf8. Lookup uses a typed
`col("id").eq(lit(id))` expression and the stable row ID selected from that
snapshot. Caller text is never flattened into SQL.

### 3.3 Read target and snapshot isolation

`read_blob_at` takes the same `ReadTarget` as query/export: exactly one branch or
snapshot, with the normal default to `main` at transport boundaries. It resolves
one manifest view and one exact table version. Catalog validation, row lookup,
descriptor classification, and payload access all use that immutable selected
view. Compatibility admission may read current branch authority only as a
comparison witness for the two fail-closed cases below; it never sources data
from that live view or retargets the selected table.

The exact physical manifest incarnation must also be provable. Resolving an
explicit snapshot reopens its persisted `(manifest branch, version)`; because a
deleted branch can reuse both, the reopened manifest's exact graph-head row must
still name the resolved graph commit. This first fence applies independently of
where the selected table is stored, so a named graph snapshot cannot retarget
through an inherited-main table. Genuine inherited-main history remains
eligible when that graph-snapshot proof succeeds.

A persisted object-store table-manifest e-tag is also compared at open, but it
is a coherence check, not a native table-branch-incarnation witness. V6
historical entries do not carry Lance's native `BranchIdentifier`. Phase 1
therefore bypasses the held table-handle cache for a named-native-branch table,
then cold-proves that the selected graph ref's effective current head still
equals the captured graph commit. The effective head is exact after the branch
owns a commit and inherited on a fresh fork. The comparison uses the zero-cache
control session rather than trusting the handle's warm read coordinator. A
concurrent ordinary advance may therefore make a branch-owned read fail loudly
rather than retarget, and an older explicit snapshot of a branch-owned table
fails typed `BadRequest` (`no persisted native-branch incarnation witness`).
Main table versions remain eligible after the independent graph-snapshot proof;
the property and schema fences still apply.

A returned reader keeps the snapshot/table handle needed to finish the read.
Advancing a branch after the reader is opened does not switch the payload under
that reader. Branch deletion and its physical tree reclamation are destructive
boundaries, just like `cleanup`: Phase 1 adds
no durable reader lease or cross-process live-reader registry. Callers that
require an opened reader to finish must quiesce it before deleting that branch,
running version GC, or performing an offline operation that removes a ref/path.
The [server runtime decision](2026-09-29-server-runtime-and-online-deployment.md)
drains affected reads during deployment. Independent historical availability
and its stronger reader-retention protocol require a separate proposal; neither
changes the quiescence rule above. Ordinary detached writes need no compensation.
A reader never retargets, but if reclamation removes an immutable
object it has not yet cached, a later range read may fail loudly with a
storage/integrity error. It never switches to branch HEAD, another table version,
or plausible partial bytes.

### 3.4 Managed validator

Managed content receives a strong quoted ETag derived in the engine from:

```text
stable_table_id: u64_be
table_incarnation_id: u64_be
stable_property_id: u64_be
exact_table_version: u64_be
stable_row_id: u64_be
manifest_transaction_file_utf8_byte_length: u64_be
manifest_transaction_file_utf8: [u8; manifest_transaction_file_utf8_byte_length]
```

The hash input is exactly the ASCII domain separator
`omnigraph/blob-etag/v1\0`, followed without delimiters by the five identity and
version values above in that order, each encoded as one unsigned 64-bit
**big-endian** integer. Those five fixed-width values are followed by one more
big-endian `u64`: the UTF-8 byte length of the exact non-empty
`transaction_file` identity stored in the immutable opened Lance manifest. The
identity's exact UTF-8 bytes follow with no normalization, terminator, or
delimiter. The token is the lowercase hex of the first 16 bytes of SHA-256 over
that complete byte sequence, wrapped in double quotes. A single engine function
owns the encoding and a literal golden vector pins it; later server and CLI
phases delegate to that function rather than reconstructing it.

The normative golden vector is the five-`u64` tuple `(1, 2, 3, 4, 5)` plus the
exact transaction-file string `6-00000000000000000000000000000007.txn`. Its
UTF-8 byte length is 38 and its token is
`"f0e89bc86388accc9a7877df658a1f1c"`.

This validator is deliberately table-version-granular. An unrelated write to
the same table may invalidate a client's token even when the selected bytes did
not change. It is still a strong validator: equal tokens identify the same
immutable cell representation at an exact table version and immutable manifest
incarnation. The exact numeric table version plus the manifest's
transaction-file identity prevents a token from surviving native-branch
delete/recreate ABA without widening it to graph-snapshot granularity. A missing
or empty identity is `BlobIntegrity { reason }`; the engine never emits a weaker
token. The coarser table-granular behavior is documented rather than hidden.

External references receive no ETag. A stored URI descriptor does not prove the
current bytes of a mutable external object, and calling it a strong payload
validator would be false. HTTP redirects include `Cache-Control: no-store`.

## 4. Engine facade

The exact Rust names may move during implementation, but this capability split
and ownership boundary are normative:

```rust
pub const BLOB_READ_RANGE_MAX_BYTES: u64 = 4 * 1024 * 1024;

pub struct BlobRead {
    pub cell: BlobCell,
    pub resolved_target: ResolvedTarget,
    pub content: BlobContent,
}

pub enum BlobContent {
    Managed {
        length: u64,
        etag: BlobEtag,
        reader: BlobReader,
    },
    External(ExternalBlobRef),
}

pub struct ExternalBlobRef {
    pub uri: String,
    pub offset: u64,
    pub length: Option<u64>,
}

pub enum BlobWriteOutcome {
    Managed {
        length: u64,
        etag: BlobEtag,
        commit: GraphCommit,
    },
    Null {
        commit: Option<GraphCommit>,
    },
}

impl Omnigraph {
    pub async fn read_blob_at(
        &self,
        target: impl Into<ReadTarget>,
        cell: BlobCell,
    ) -> Result<BlobRead>;
}

impl Session {
    pub async fn put_blob_at_as(
        &self,
        branch: &str,
        cell: BlobCell,
        bytes: bytes::Bytes,
        precondition: Option<BlobPrecondition>,
        actor_id: Option<&str>,
    ) -> Result<BlobWriteOutcome>;

    pub async fn clear_blob_at_as(
        &self,
        branch: &str,
        cell: BlobCell,
        precondition: Option<BlobPrecondition>,
        actor_id: Option<&str>,
    ) -> Result<BlobWriteOutcome>;
}
```

Phase 1 implements the read types and `read_blob_at` only. The PUT/clear types
and methods shown above remain the normative Phase 3 shape; they are not exposed
early merely to reserve names. The write methods belong to `Session`, beside
`mutate_as`, `load_as` and `branch_merge_as`: every door that publishes graph
lineage takes its history-release and staging settings from the session.

`BlobReader` is an engine-owned `Send + Sync` abstraction with `len()` and
bounded `read_range(Range<u64>)`. Ranges are half-open and valid exactly when
`start <= end <= len`. Empty ranges are valid at every in-bounds position,
including `len..len`, and return empty bytes without payload I/O. A reversed or
out-of-bounds range returns typed
`BlobRangeNotSatisfiable { start, end, length }`. One successful call returns at
most `BLOB_READ_RANGE_MAX_BYTES` (4 MiB); a wider otherwise-valid range returns
`ResourceLimitExceeded` for resource `Blob read range bytes`, limit
`BLOB_READ_RANGE_MAX_BYTES`, before payload I/O. Callers read a larger managed
value through consecutive bounded ranges; there is no unbounded `read_all`
escape hatch.

An implementation may wrap Lance `read_blob_ranges`, `read_blobs`, or
`take_blobs`, but Lance types do not appear in public signatures.
Every complete-payload read uses Lance's batched `read_blobs` API on managed
rows with an explicit I/O buffer, through one engine helper: a carried update or
merge cell and the bounded rewrite stream each pass one batch's managed stable
row ids to one streamed call. Export and the
change-feed baseline do the same for each batch of rows they walk, one call per
Blob column, and consume the stream row by row, so one row's values and each
call's bounded I/O buffer are resident however many rows the batch holds.
Change-feed images and entity reads materialize one row, so their call carries
that row's id: the change feed admits one change at a time against its page
budget, and a continuation sentinel reads no payload. The API shipped in Lance
9.0.0 with row-id, row-index, and row-address selectors; Lance 10.0.0 is
required for its null-preserving, request-cardinality behavior. Only the
single-cell read facade keeps `take_blobs`, for bounded ranges of one value.
The hard rule is the anti-pattern: it must not build a thread pool around one
`BlobFile::read()` per row.

### 4.1 Descriptor-first classification

The read path fetches the persisted descriptor and classifies it before opening
any payload reader. An external reference must be returned with zero I/O to the
referenced object store. In particular, the engine must not call a Lance helper
that creates an external store client or issues `HEAD` merely to determine
whether the value is external.

Descriptor decoding is one internal module used by read, export, mutation
rewrite, merge, schema apply, and maintenance tests. Duplicate
`blob_description_is_null` functions are removed. Unknown descriptor versions,
invalid child types, illegal base-relative references, arithmetic overflow, and
out-of-bounds descriptor ranges fail as typed `BlobIntegrity { reason }`, never
as `NotFound`, null, or an opaque Lance display string.

### 4.2 Read errors

- Unknown type/property or known non-Blob property: typed `BadRequest`.
- Unknown entity ID or null cell: typed `NotFound`.
- A persisted stable-property marker that names another lifetime, or a
  pre-0.10 historical field with no authoritative marker: typed `BadRequest`.
- An explicit snapshot whose reopened named manifest no longer carries the
  resolved graph commit: typed `BadRequest`, even when its selected table is
  inherited from main.
- A named-native-branch table whose selected graph ref no longer has the
  captured effective head when the post-open proof runs: typed `BadRequest`,
  even when a manifest e-tag exists. Genuine inherited-main table history
  remains eligible after the graph-snapshot proof; other property/schema checks
  may still refuse the read.
- A malformed persisted stable-property marker: `BlobIntegrity { reason }`.
- A Blob property whose descriptor is malformed:
  `BlobIntegrity { reason }`, never `NotFound` and never a null substitute.
- A managed table version whose immutable manifest has no non-empty
  `transaction_file` identity: `BlobIntegrity { reason }`; no validator or
  managed reader is returned.
- A range that violates `start <= end <= length`:
  `BlobRangeNotSatisfiable { start, end, length }`.
- An otherwise-valid range wider than 4 MiB: `ResourceLimitExceeded` for
  `Blob read range bytes`, before payload I/O.
- An empty in-bounds range, including `length..length`, returns empty bytes
  without payload I/O. Reading the full zero-length Blob as `0..0` succeeds.

### 4.3 Write semantics

`put_blob_at_as` replaces exactly one cell with managed bytes. `clear_blob_at_as`
sets exactly one nullable cell to null. Both require an existing entity row; they
never insert a row. Clear on a non-nullable property is `BadRequest`.
A `.gq` `update` that assigns null to a nullable Blob clears the cell the same
way, and an `update` never reads the old value of a Blob it assigns. A null
assigned to a non-nullable Blob is refused before the update opens its table.

These methods require an exact-ID, update-only preparation path; they are not
implemented by synthesizing a `.gq` update. The implementation may be a focused
adapter or a refactored shared Mutation primitive, but it must supply the target
managed value/null directly, materialize only untouched sibling Blob cells, and
support node and edge cells with identical semantics. The target value is built
from the caller's bytes without a `base64:` round trip. An edge row keeps its
`__src` and `__dst`, so the upsert-by-id validation of endpoints and
cardinality runs and cannot change its answer; `.gq` keeps refusing an edge
`update` (T16), and this adapter does not lift that refusal.

Lance 11 cannot rewrite one Blob cell of a row on its own. `UpdateBuilder`
refuses a Blob v2 column, a `RewriteColumns` merge-insert refuses a source that
holds one, `DataReplacement` replaces a whole column of a fragment, and a stored
descriptor names a sidecar or inline buffer of its own data file, so it cannot
be moved into a new one. The write therefore replaces the whole row through the
keyed update path, with a full-schema source and the whole-row merge-insert, and
carries every untouched Blob cell by value under the rule a `.gq` `update`
already follows. A managed sibling is re-materialized byte-identical through the
one batched `read_blobs` call. An external sibling keeps its descriptor and is
never authorized, probed or read, whatever the graph's current external-Blob
policy: the keyed writer hands its stored URI back to Lance's merge-insert,
which Lance 15 lets the engine build with `WriteParams`
(`MergeInsertBuilder::with_params`, `allow_external_blob_outside_bases`), so
it stores the same descriptor. That merge-insert cannot store a range in the
column (it stores the whole object), so a write that would carry a ranged
external sibling is refused, naming it; a `merge` load of the whole row
replaces it without reading its stored cells, and for a node so does a `.gq`
`update` that assigns it, while an edge has no `.gq` `update` (T16).

The raw managed payload limit is the session's `write_max_bytes` (32 MiB by
default, at most 32 MiB), inclusive, counted in payload bytes. The engine
rejects a larger value before it opens the table, so before any staged
fragment, transaction, manifest update, or lineage row. The carried siblings'
payload bytes, by declared logical length, are charged with the target to the
same operation-wide pre-effect payload budget. Therefore a near-limit
target can be refused when the row has other large Blob cells. This is an
explicit V1 limitation, not hidden behavior.

Payload bytes and the batch around them have separate budgets. Every keyed
write (load, `.gq` mutation, branch merge and these methods) charges each
managed Blob value's logical length to the payload budget and every other byte
of its batches, the Blob columns' offsets, validity and descriptor framing
included, to the existing keyed-write byte ceilings in Arrow memory. One shared
accounting function applies both, and both budgets are the operation's
`write_max_bytes`, captured once from the effective session settings. A single budget cannot keep the inclusive
promise: a one-row batch holding a 33,554,432-byte value and an `id` measures
33,555,112 bytes in Arrow memory (arrow 58.3), so the old combined ceiling
refused every exact-limit value, from `blob put`, an embedded `.gq` parameter, a
carried cell or a load alike. The bound per operation is the sum of the two
budgets.

The boundaries in front of the batch keep their own units. The compatibility
loader (`load`) parses a stream with no line limit and forecasts each keyed row
before decoding it (`account_keyed_json_row`), charging a `base64:` value by its
decoded length; that forecast is the pre-Arrow owner of the same budgets and
splits the same way, so it admits an exact-limit value. The strict NDJSON loader
(`load_graph_batch`) bounds each encoded line at 32 MiB, and a 32 MiB value is
44,739,244 bytes of `base64:` text, so that loader keeps a smaller effective
payload, about 24 MiB. HTTP bodies stay bounded in encoded bytes: §5.2 for PUT,
and each load route by its own limit. The inclusive guarantee therefore covers
`blob put`, embedded `.gq` parameters, carried cells and the compatibility
loader.

The target cell's old payload is not read or charged before replacement. A
predicate `.gq` update is not replayed after a pre-effect `ReadSetChanged`,
because its read-modify-write plan would rebase; these methods are, because the
target value is the caller's, not a function of the read. A replacement or clear
therefore re-prepares within the bounded attempt count of an insert-only
mutation: each attempt captures a fresh base, re-locates the row, re-evaluates
the precondition, and re-carries the siblings from that base. It continues only
while the branch incarnation and accepted-schema identity equal the first
attempt's; an incarnation/schema change fails closed rather than retargeting a
stale plan.

A clear whose fresh base already holds null stages nothing and returns
`Null { commit: None }`. With a precondition it fails instead, because a null
cell satisfies neither form below.

`BlobPrecondition` is transport-neutral:

```rust
pub enum BlobPrecondition {
    AnyExisting,
    Tags(Vec<BlobEtag>),
}
```

`AnyExisting` means that a non-null Blob representation exists at the pinned
write base; either managed or external satisfies it. An existing entity row with
a null Blob cell does not. `Tags` uses strong comparison and matches only the
managed token at the pinned write base. A null or external cell has no token and
cannot match a tag.
`BlobWritePreconditionFailed { current_etag: Option<BlobEtag> }` is a distinct
typed terminal decision mapped to HTTP 412. It does not reuse the graph-head
`PreconditionFailed { branch, expected, actual }` error or its
`precondition_failure` wire detail.

After the exact table effect and before graph publication, a successful managed
write gathers all fallible evidence needed for its validator: table version,
immutable-manifest `transaction_file`, and resulting row ID. The table version is
the detached version the pin stages, which is the version a read at the returned
snapshot opens, not the pin's published linear version. Both it and the
`transaction_file` come from the dataset the detached commit returns, and the row
ID is read back from that dataset by id; Lance keeps a merge-insert-updated row's
stable row id, and a surface guard pins that. It retains that request-local
evidence across the manifest CAS; after a successful CAS, forming the outcome
performs no storage read. The publisher returns the exact
`GraphCommit`, and the ETag equals a GET at that snapshot. Neither value may be
reconstructed from branch HEAD, so a later write cannot change the first result.

### 4.4 Publication and recovery

Blob replacement and clear are not new writer kinds. The dedicated adapter uses
Mutation's validation, detached per-table transactions, graph lineage, and one
manifest CAS. The shared publish tail remains one call site. Unpublished table
effects remain unreachable; published pins are final, with no recovery sidecar
or table promotion. See [the write contract](../dev/writes.md).

The accepted [authority and completion contract](2026-09-29-server-runtime-and-online-deployment.md#authority-and-completion)
owns the server's use of engine publication evidence and control
completion. A served Blob operation never heals inline or replays after an
unknown outcome. It preserves exact evidence and notifies the designated owner;
runtime candidates are built without completion effects.

The engine write itself uses one coherent accepted view from its handle. A
served caller additionally binds that handle to one serving generation and
checks its schema token before entering the engine. The engine write:

1. normalizes and rejects internal branch names;
2. enforces Cedar `change` for the supplied actor identity and branch;
3. respects remaining control obligations and captures one fresh write base
   with its complete accepted schema contract;
4. resolves stable schema/table/property identity and exact row ID;
5. evaluates the precondition and prepares one-row replacement state under the
   normal row/byte ceilings;
6. stages through the shared Mutation path and publishes once; and
7. returns the exact commit plus same-publication Blob state, preserving exact
   publication evidence and explicitly reporting an unknown outcome when it
   cannot establish one; uncertainty never permits replay.

Cedar evaluates the normalized logical branch name. Every refusal raised before
an effect carries the before-effect classification that the server's owned
operation runtime reads, so a refused Blob write is never counted as an
uncertain outcome that closes admission.

No per-table publish, direct Lance commit, server-only writer, or Blob-specific
recovery record is permitted. `forbidden_apis.rs` classifies the public Blob
write methods as the existing Mutation protocol and keeps durable calls in the
shared helper.

## 5. HTTP surface

The server adds one multi-graph route:

```text
/graphs/{graph_id}/blob
```

All methods require query parameters:

```text
entity=node|edge&type=<type>&id=<id>&property=<property>
```

### 5.1 `GET` and `HEAD`

Reads additionally accept `branch=<name>` or `snapshot=<commit>`, never both;
the transport default is `branch=main`. Authorization uses the existing `read`
action and the same snapshot-to-policy-branch resolution as `/read`.

Under the accepted [operation ownership contract](2026-09-29-server-runtime-and-online-deployment.md#operation-ownership)
the route first captures one exact served generation and a read-lifetime permit
before target observation. The generation supplies the engine, catalog, policy,
external-Blob policy, and cache namespace. HEAD and an
external redirect retain the capture through response completion; a managed GET
retains it through body/scoped-producer EOF, error, or drop. Disconnect cancels
the read normally and releases the permit only after producer settlement. A
closed lane fails before target work with the shared lifecycle 503; a fresh
schema-token mismatch returns the shared stale-generation outcome and notifies
the designated owner. It neither retries the request nor initiates inline repair.
Middleware never reloads the registry and silently switches generations.
The capture is implemented: routing takes the `GraphRequest` lease, and the
response body holds it through EOF, error, or drop. No route, `/mutate`
included, checks a schema token yet, and no shared stale-generation outcome
exists. Blob routes inherit that check when the runtime adds it for every
route; this RFC adds no Blob-specific stale outcome.

For managed content:

- `200 OK` with `Content-Type: application/octet-stream`, exact
  `Content-Length`, `Accept-Ranges: bytes`, the strong `ETag`, and
  `Omnigraph-Snapshot-Id` naming the exact resolved graph snapshot;
- one RFC 9110 byte range (`start-end`, `start-`, or `-suffix`) returns `206`
  with `Content-Range`;
- an unsatisfiable range returns `416` with `Content-Range: bytes */N`;
- multiple ranges, malformed syntax, and unknown range units are not
  implemented in V1 and cause Range to be ignored, so the complete
  representation is returned;
- `If-Match` uses strong comparison over an entity-tag list and supports `*`;
  it is evaluated first, and failure returns 412 with the current managed ETag
  before any payload read;
- `If-None-Match` uses weak comparison over an entity-tag list and supports `*`;
- `If-Range` accepts one strong validator; mismatch ignores Range and serves the
  complete representation; and
- HEAD ignores `Range` and `If-Range`, honors `If-Match` and
  `If-None-Match`, and returns the
  full representation's status and headers without reading payload bytes. A
  Range that would be partial or unsatisfiable on GET therefore does not produce
  206 or 416 on HEAD.

An explicit byte range against a valid zero-length managed Blob is
unsatisfiable: for example, `bytes=0-0` returns 416 and records the attempted
normalized half-open range as `{ start: 0, end: 1, length: 0 }`. HTTP has no
syntax for the engine's valid empty `0..0` range; a full GET remains 200 with a
zero-length body.

Payload chunks are at most 4 MiB and are pulled under transport backpressure.
At most two chunks / 8 MiB are retained for one response. Disconnect drops the
reader, snapshot pin, and read-observer capture promptly after producer
settlement. The transport's chunk/byte permits are memory backpressure, not the
generation-lifetime permit. No implementation may call `read_all()` before
starting a response.

For external content, GET and HEAD return `302 Found`, the stored absolute URI
in `Location`, `Cache-Control: no-store`, and the exact resolved
`Omnigraph-Snapshot-Id`. The server performs no `HEAD`, GET, credential lookup,
signing, proxying, MIME sniffing, or range translation against that URI. There
is no ETag or asserted external-object length; `Content-Length: 0` may describe
the empty redirect response body. A client that needs a managed copy uploads
the bytes through `PUT`; V1 does not add a server-side copy-from-URI endpoint.
Phase 2A redirects only a whole-object external descriptor (`offset = 0`, no
logical length); a persisted ranged external descriptor fails loudly with 500
rather than widening its logical bytes to the complete target object.

Unknown entity/null maps to 404; non-Blob property or invalid target maps to
400; authorization retains the existing 401/403 behavior; a failed managed
`If-Match` maps to 412; range failure maps to 416 with
`Content-Range: bytes */N` and additive
`blob_range { start, end, length }` details; recovery/integrity failures retain
their existing typed mappings.

### 5.2 `PUT`

PUT accepts a branch only (default `main`); `snapshot` is invalid. The body is
raw `application/octet-stream`, not JSON or base64. Its route-specific body
limit is 32 MiB inclusive. PUT is a raw ingress route, like `/load/ndjson`:
another `Content-Type` returns 415, a declared `Content-Length` above the limit
returns 413 before any body byte is read, and the body is collected
incrementally into a buffer sized from a bounded `Content-Length`, after which
the ingress reservation shrinks to the received size. The route and the engine
adapter add no payload copy of their own: Arrow's `Buffer` adopts the collected
`bytes::Bytes`, and any copy inside the shared keyed-write staging is the one
every keyed write makes, under the same budgets. The body
deadline and the per-request ingress reservation are the shared ones, so an
upload holds its generation lease while it arrives, as a `/load` body does, and
an expired deadline returns 408.

After effect-free authentication, bounded parsing, and preliminary
authorization of Cedar `change` on the branch, which runs before the body is
read, the request prepares the bytes, selector, precondition, server-resolved
actor, exact generation, and workload guard. It then admits the actor's
workload and submits the engine call as an owned write, registered before it is
spawned and on the same generation, with no I/O/await gap, as `/mutate` does.
Oversize input fails before handoff/effect; afterward a disconnect loses
delivery only and never cancels or replays the write.

`If-Match` is optional. The boundary parses `*` as `AnyExisting` and a comma-
separated entity-tag list as `Tags`; weak tags do not participate in strong
comparison. Header syntax stays in API-types/server code, not in the engine.

Success returns `200`, the new ETag header, and `BlobWriteOutput` containing the
logical selector, branch, `kind=managed`, size, ETag, server-resolved actor ID,
and `commit: Option<CommitOutput>` (always present for PUT). Its separate
`BlobWriteStateOutput` is `managed | null`; it does not add `null` to the
existing stat/content enum. The commit is the exact receipt from the same
manifest CAS, not a branch-head reconstruction. Missing row returns 404, invalid
property/target returns 400, Blob precondition failure returns 412 with the
current managed ETag header when one exists and additive
`blob_precondition_failure { current_etag }`; admission saturation returns 429.
`ErrorCode` is a closed set, so the Blob 412 is an additive detail on the
existing conflict code, and the handler sets the `ETag` header itself.

### 5.3 `DELETE`

DELETE has the same selector, branch, authorization, admission, and optional
`If-Match` semantics and owned-execution lifetime as PUT. It clears a nullable
cell and returns `200` with the same `BlobWriteOutput`, `kind=null`, and no size
or ETag. Effectful clear carries its exact `CommitOutput`; clearing an
already-null cell is idempotent, produces no graph commit, and returns
`commit: null`. A matching entity row is still required. A non-nullable Blob
returns 400. A successful clear of managed content makes the previous ETag
stale. With `If-Match`, an already-null cell fails with 412 instead, because a
null cell satisfies neither precondition form.

The server OpenAPI describes the binary PUT body, all query parameters,
redirect, range, conditional, exact receipt, Blob-precondition detail, shared
lifecycle 503, 412, 413, and 416 responses. The checked-in `openapi.json` is
regenerated in the implementing change.

## 6. CLI surface

The CLI adds:

```text
omnigraph blob get   ENTITY TYPE ID PROPERTY [--branch NAME | --snapshot ID]
                     [--offset N] [--length N] [--out PATH]
omnigraph blob stat  ENTITY TYPE ID PROPERTY [--branch NAME | --snapshot ID] [--json]
omnigraph blob put   ENTITY TYPE ID PROPERTY [--branch] [--file PATH] [--if-match TAG] [--json]
omnigraph blob clear ENTITY TYPE ID PROPERTY [--branch] [--if-match TAG] [--json]
```

`ENTITY` is `node` or `edge`. Blob commands use the ordinary Data/Any scope:
`--store`, `--server` plus `--graph`, a store- or server-bound `--profile`, or
the corresponding operator default. Their positional arguments are the cell
selector, so they do not accept a positional graph URI. They do not accept
`--cluster`; cluster-bound profiles are likewise the wrong plane for this data
operation. The read-only `get`/`stat` commands also reject `--as` rather than
silently ignoring a client-supplied actor.

- `get` writes raw bytes to stdout unless `--out` is supplied; it never wraps
  the payload in JSON or base64. `--offset N --length M` selects that range,
  `--offset N` reads from `N` to the end, and `--length M` reads the first `M`
  bytes. As with an HTTP byte range, an end beyond the representation is
  clamped to the end; a start at or beyond a non-empty representation's end is
  unsatisfiable. A requested length of zero and arithmetic overflow fail before
  graph/server resolution; every unsatisfiable range fails before payload
  transfer. A full get of a valid empty managed Blob still succeeds with zero
  output bytes. The embedded arm uses consecutive bounded `read_range` calls;
  the remote arm streams the existing HTTP route.
  If a storage or transport error occurs after streaming starts, the command
  exits nonzero but bytes already written to stdout cannot be recalled and an
  `--out` file may contain the successfully delivered prefix. Callers that need
  atomic replacement write to a temporary path and rename it only after a zero
  exit status. A failure before the first payload byte leaves an existing
  `--out` path untouched.
- `stat` performs descriptor work only and never reads payload bytes. Managed
  output carries the selector, `kind=managed`, size, ETag, and requested plus
  exactly resolved target. Whole-object external output carries the selector,
  `kind=external`, URI, and target, while omitting size and ETag. A ranged
  external descriptor is refused rather than widened to its whole target
  object. Null is a typed not-found result. In JSON those shared fields are
  `selector`, `kind`, and `target`; `target.resolved_snapshot` is always present
  while `target.branch` or `target.snapshot` echoes only an explicit request.
  The resolved value is an opaque exact graph-view witness, not necessarily a
  commit ULID: live branches use a synthetic manifest witness whose ETag suffix
  may differ across copied stores. An explicit snapshot request remains
  separately and exactly echoed in `target.snapshot`.
- `put` reads one file or stdin, never both. Input is retained only within the
  32 MiB envelope and passed as raw bytes. It never base64-encodes the payload.
  Without `--file` it reads stdin and refuses an interactive terminal rather than
  waiting on one. An oversize or malformed input is refused before scope
  resolution, so neither arm starts. Its structured result carries the exact
  commit and managed ETag.
- `clear` is not gated by a confirmation prompt. The CLI's destructive-operation
  rules gate overwrite `load`, `branch delete` and `cleanup`; an ordinary
  mutation that deletes rows or sets a property to null is not gated, and
  `clear` is that kind of audited mutation, not physical GC. Structured output
  distinguishes an effectful clear from an already-null no-op through the exact
  commit versus `commit: null`.
- `put` and `clear` accept `--as` for an embedded write and refuse it for a
  served one, as every other write does; the server resolves the actor. `get`
  and `stat` keep refusing `--as`. The CLI's outcome classification treats a
  Blob 412 as it treats a graph-head precondition failure, and both verbs are
  submit-once: an unknown remote outcome is reported, never resent.
- One `If-Match` parser and formatter lives in the API types and serves the
  CLI and the server's GET, HEAD, PUT and DELETE: `*` is `AnyExisting`, a list
  is strong `Tags` with weak tags excluded, and malformed input is refused.

The remote client disables automatic redirects for Blob calls. `stat` reports a
whole-object external URI without following it. `get` refuses that external
value, exits nonzero, includes the URI and a `blob stat` suggestion in the
diagnostic, and performs no target-object I/O. Both verbs refuse a ranged
external descriptor rather than silently widening it. The client must not
unexpectedly download a caller-owned object or try to follow
`s3://`/`file://` redirect schemes.

Embedded and remote arms share API output types, If-Match parsing, validator
formatting, range rules, exact receipts, structured lifecycle/precondition
errors, and error text. The parity matrix covers managed full
and range reads, stat, snapshot reads, external references, zero bytes, and
missing rows in Phase 2B; Phase 3 extends it with PUT, clear, stale
preconditions, and oversize refusal. No Blob-specific known divergence is
accepted.

Phase 2B implements `get` and `stat`. `put` and `clear` remain the normative
Phase 3 surface and are not exposed early merely to reserve command names.

## 7. External-reference policy

External references are useful for large existing object collections, but they
cross a credential boundary. The following policy applies to every input path:
load, ingest, mutation parameters, export/rebuild import, embedded SDK, CLI, and
HTTP.

### 7.1 Default and configuration

New external-reference ingress is denied unless the graph is opened with an
explicit policy:

```rust
pub enum ExternalBlobPolicy {
    Deny,
    Allow { bases: Vec<ExternalBlobBase> },
}
```

Cluster configuration exposes the same policy per graph. The default is
`deny`. An allowed base contains an absolute URI prefix and an execution scope:
server-safe or embedded-only. Configuration validation normalizes it once,
rejects URI user-info and query/fragment credentials, rejects overlapping or
ambiguous encodings, and rejects a base that overlaps OmniGraph storage: the
cluster storage root, and with it every graph root and the cluster ledger, at
config validation and serve boot, and the handle's own graph root at engine
policy install. Ingress reads with the process's storage principal, so such a
base would let an authorized writer copy graph or ledger bytes into a managed
cell readable past Cedar.

Every raw configured base and input URI is capped at 64 KiB inclusive before
trimming, URL parsing, percent decoding, or filesystem resolution. This bounds
normalizer scratch independently of the operation-wide retained-metadata
budget; a one-over value returns the typed `external Blob URI bytes` resource
limit without source I/O.

Containment compares normalized scheme, authority, and path components; it is
not string `starts_with`. A scheme allowlist without a base is insufficient.
Server-safe bases may use only storage schemes supported by the shared object-
store registry and may never use `file://`. Embedded-only bases may opt into an
exact local directory because the process principal and caller are the same
trust domain.

The engine receives the policy with handle construction, so correctness and
security do not depend on HTTP code. Embedded operations consume that
handle/builder-bound policy. Under the proposed serving-view contract, served
operations consume it from the same immutable generation as the engine facade, catalog, schema token,
and Cedar policy. Neither path rereads desired configuration or offers a
per-request escape hatch. Cedar still decides who may change the graph;
external-base policy decides which resources an authorized writer may reference.
Both gates must pass.

Phase 0B exposes allow-policy authority through applied cluster state and the
embedded builder, not through a direct-store CLI flag. A direct CLI graph open
therefore remains default-Deny. CLI ingestion of an external reference targets a
cluster-served graph with configured bases; rebuild tooling with direct storage
can import managed `base64:` values, while a rebuild containing external URIs
must use that served route or an embedded handle with the graph policy installed.
This is a deliberate trust-boundary choice, not a temporary per-request bypass.
Future direct-store Blob writes are a separate writer process under the
[writer-authority boundary](2026-09-29-server-runtime-and-online-deployment.md#authority-and-completion): an
operator must quiesce a serving writer or use the served CLI path instead.

### 7.2 Ingest behavior

The current accepted JSON spelling remains compatible:

- `base64:<payload>` means managed bytes;
- any other string requests an external URI and is rejected unless the external
  policy allows its normalized base.

This RFC does not add a second persisted logical struct. The canonical logical
input into Lance remains exactly `{ data: LargeBinary, uri: Utf8 }`. Prepared
`{ kind, position, size, ... }` descriptors are storage-internal and rejected at
OmniGraph input boundaries. Persisting an alternate child shape previously
poisoned later keyed writes; the boundary assertion remains mandatory.

New logical Mutation/Load input and every row-writing BranchMerge build one
operation-wide source-admission plan before the first durable effect. Probes use
the graph's shared object-store registry, deduplicate identical normalized URIs,
and run with at most eight concurrent metadata requests. Scalar table
preparation may precede this plan; admission still completes before any external
payload read, recovery arm, target HEAD or branch-ref movement, or graph-visible
effect. A predicate mutation that carries an existing persisted external
descriptor neither admits, probes nor reads it (§4.3). A malformed, disallowed, missing, or unreadable object fails
loudly before its batch can stage a payload-bearing effect. Cost tests include
external references so the implementation cannot regress to a new registry and
sequential HEAD per row.

All new logical Mutation/Load modes, including Overwrite, refuse more than
8,192 external-reference cells across the complete multi-table graph operation.
This is an external-source admission bound, not the keyed-write row ceiling:
Overwrite may contain more than 8,192 logical rows when no more than 8,192 of
their Blob cells are external. The admission plan also refuses more than 32 MiB
of retained raw/normalized URI metadata before issuing a HEAD.

BranchMerge's descriptor-only first pass refuses more than 8,192 selected
external-reference cells or more than 32 MiB of retained raw/normalized URI
metadata before issuing a HEAD. It preserves each descriptor's offset and
length, then charges exact selected ranges together with managed Blob lengths
against one 32 MiB carried-payload budget. It never retains an operation-wide
payload cache.

Storage semantics remain explicit while Lance lacks a keyed-write `WriteParams`
hook:

- overwrite preserves an allowed external reference under the exact normalized
  URI proven by preflight; embedded `file://` symlink spellings are replaced by
  their admitted canonical regular-file target before persistence, so
  retargeting the discarded alias cannot change the cell. The retained URI is
  still a pathname, not an inode lease: embedded callers opt into a trusted,
  stable local namespace, and replacing the canonical leaf or an ancestor can
  redirect a later read under that same process principal;
- strict insert, upsert, load append/merge, mutation update, and a
  HEAD-advancing branch merge that writes selected rows pre-size and copy the
  allowed bytes into managed Blob storage under the operation's 32 MiB
  aggregate ceiling;
- a pointer-only branch fast-forward writes no row and preserves the existing
  descriptor without policy approval or source I/O.

The URI therefore names a source; write mode determines whether the resulting
cell remains a reference. This is existing observable behavior and remains
documented. If Lance later lets keyed writes preserve external references, a
separate RFC must decide whether changing this contract is worth the migration
and parity cost.

### 7.3 Existing references and disclosure

The new ingress policy does not make existing graphs unreadable. Stored external
references can be opened and inspected even when new ingress is denied, and a
reference that names its whole object can also be exported and redirected; a
ranged descriptor is refused by those surfaces (§5.1, §8.3). This separation permits an operator to freeze reference
creation without losing access to historical data.

Read authorization permits observing the selected Blob cell, including its
stored URI. Operators who consider bucket/key names or paths sensitive must
apply policy at the graph/branch boundary accordingly. The server never dereferences
the URI on behalf of a reader.

OmniGraph never deletes an external target during update, clear, entity delete,
branch delete, optimize, cleanup, or graph removal. It owns only the stored
descriptor.

## 8. Query, schema, export, and maintenance behavior

### 8.1 Query language

V1 `.gq` cannot return or aggregate a Blob-valued expression. Typechecking
rejects direct projection, ordering, every aggregate whose argument is Blob
(including `count`, because nullness is part of its answer), and edge-property
projection with the stable `T24` diagnostic that points to the Blob management
surface. Existing comparison, match, and mutation-predicate diagnostics also
reject Blob operands. No rejected shape may execute and substitute null.

Blob assignment from a string remains available only through existing mutation
semantics and the external-reference policy. Raw bytes use `blob put`; there is
no base64 requirement in `.gq` added by this RFC.

A future query-level descriptor such as `blob_meta($n.payload)` would be a new IR
concept and requires its own design. It must not arrive as another physical
struct or Utf8 side channel.

### 8.2 Schema constraints

Blob remains ineligible for `@key`, `@unique`, `@index`, and `@embed`, whether
the annotation is property-level or body-level and whether the property belongs
to a node or edge. New-schema validation rejects the constraint before catalog
acceptance. A narrow accepted-contract parser still recognizes a body-level
Blob `@unique` already persisted by an older v6 binary so the graph can open for
inspection and export; it does not admit that shape through init/schema apply or
make the constraint executable. No schema-format bump is required; this closes
a parser/validator hole without stranding a historical root.

### 8.3 Export and rebuild

Export uses the central decoder. Null emits JSON null, managed zero bytes emits
`base64:` with an empty payload, non-empty managed content emits base64, and an
external reference that names its whole object emits its URI. A ranged
external descriptor is refused: a bare URI reloads as the whole object, so
emitting it would widen the cell. Change-feed images, entity reads and the
change-feed baseline share the decoder but describe a ranged descriptor
exactly as `{"uri", "offset", "length"}` without reading the object. Images and
entity reads are not reloaded, so a feed cursor passes the commit that holds
one. The baseline is the exact state a feed consumer starts from, so a
refusal there would leave the graph with no baseline; a baseline holding a
ranged descriptor does not reload with `load`. Export's current one-row indivisible Blob
scratch and chunked transport limits remain documented; the Blob GET endpoint is
the preferred way to move a single large payload without base64 expansion.

Export/rebuild continues to preserve external references because the documented
rebuild loads with overwrite. The target's external policy must allow those
references. A denied reference fails the new target before effect rather than
silently materializing or dropping it.

### 8.4 Mutation, merge, and schema apply

Every path that carries an existing Blob cell uses the central descriptor
decoder and accounts `BlobReader::len()` before payload allocation. Zero-length
managed values participate as values. A nullable cell alone is skipped.

Schema apply never rewrites a Blob cell. Adding, renaming or dropping a
property is a metadata-only Lance commit that keeps every data file, so managed
values of every placement, null and valid-empty cells and external descriptors,
whole-object or ranged, stay exactly as stored, and an added Blob property reads
as null in every existing row. Schema apply reads no payload and probes no
external target, so it needs no Blob byte budget and cannot widen a range.

The materializing rewrite of mutation and merge carries is a V1
implementation, not an ideal physical plan, and stays under its operation
budget (§10). A future optimization may carry immutable
prepared descriptors for unchanged cells only after a Lance surface guard proves
that references cannot escape their source dataset/incarnation and recovery can
account for every file. Correctness and ownership proof come before avoiding the
copy. Lance 10's `merge_insert` support for sources that omit Blob columns
(upstream #7615) removes a schema-level blocker for that shape but does not by
itself avoid the rewrite: Lance's merge path still materializes and re-writes
target Blob values when rows move, so the unchanged-cell optimization still
requires a descriptor-preserving or column-patching proof.

### 8.5 Optimize and cleanup

The Lance 9.0.0 line contains a reachable empty-Blob compaction gap
(lance#7965): `is_inline_null_blob` classifies a prepared inline descriptor
with `position = 0, size = 0` as null, which is also the valid descriptor of a
zero-length managed Blob that leads its fragment. The exact reproducer —
non-empty bytes and null in one fragment, then a valid empty Blob *leading* a
second fragment followed by non-empty bytes; compact; verify value, nullness
(via Arrow validity, since the 9.0.0 selection APIs omit null selections rather
than returning one result per request), and neighbor payloads — was run as
scratch decision evidence on 2026-08-10: **red on Lance 9.0.0** (the empty Blob
is nullified; non-null count drops 3 → 2) and **green on Lance 10.0.0**. This
dated scratch result is not acceptance evidence; the checked-in guard required
below is authoritative. The nullifying shape is reachable through
`omnigraph optimize` when a Blob-v2 table contains that valid-empty fragment
layout and those fragments are compacted.

The OmniGraph 0.10 development line implements the Lance 10.0.0 prerequisite.
The migration promotes the exact reproducer into
`lance_surface_guards.rs::compact_files_succeeds_on_blob_columns` as the
positive pin for empty/non-empty/null/neighbor preservation through
`compact_files`; no production compaction skip ships. A future Lance bump that
turns the guard red must not land until that same change either carries a
proven fix or introduces a tested per-table skip that leaves the Blob table
HEAD unchanged and reports a typed reason. The v10 fix covers Lance's
compaction and zero-length read implementation, not OmniGraph's independently
duplicated descriptor heuristics. Those still misclassify inline
`0/0/empty-uri` as null, so the §4.1 central Arrow-validity decoder work remains
required in full.

Cleanup is OmniGraph's tracing collector under the manifest/ref/recovery
floors; stock `cleanup_old_versions` is never called on a graph table. The
collector marks every file reachable from retained graph snapshots, tags and
selected merge bases, Blob sidecars included, so a managed sidecar is kept or
reclaimed with the data file that references it. It never interprets or deletes
external URIs.

## 9. Physical layout and Lance alignment

OmniGraph uses Blob-v2 fields only on V2_2 datasets. The canonical logical input
and prepared physical descriptor are distinct contracts. Append/schema evolution
must retain the exact extension metadata Lance assigned at table creation.

In the surveyed Lance 9.0.0 and 10.0.0 Rust implementations, the defaults are
64 KiB inline, 4 MiB dedicated, and 1 GiB per packed sidecar. Later versions may
use different defaults. OmniGraph does not expose or restate these as user
promises. A graph stores the chosen field metadata, and Lance rejects
incompatible metadata on later appends.

No `.pg` annotation is added for these thresholds. Exposing them now would turn
physical tuning into persisted accepted-schema behavior and would require
schema-planner, rename, migration, export/import, and compatibility rules without
evidence that users need the control. If production metrics later show placement
as a material cost term, a follow-up RFC can propose an annotation with migration
semantics and a comparative benchmark.

Materializing rewrites, export, change images and entity reads read complete
managed payloads with `Dataset::read_blobs` (§4); lazy single-cell reads use
`take_blobs` behind the engine facade. Logical row IDs are preferred within an exact snapshot.
Physical row addresses never become public stable identity.

## 10. Security and resource model

| Risk | Required control |
|---|---|
| Server-side file/object read through URI input | Default-deny engine policy, exact normalized bases, no server `file://`, no per-request override |
| Graph/ledger bytes copied through an ingress base | Base/root disjointness at config, serve and engine |
| URI credential disclosure | Reject user-info/query/fragment credentials at config and input; return URI only to an authorized Blob reader |
| URI parser amplification | Reject a raw configured or input URI above 64 KiB before trimming, parsing, decoding, or filesystem resolution |
| External SSRF during read | Descriptor-first classification; redirect only; no proxy or validation on GET/HEAD |
| Oversize upload | Route and engine `write_max_bytes` (32 MiB by default, at most 32 MiB) inclusive limits in payload bytes, separate from the row-data budget (§4.3); refusal before effect, and before reading past the limit on the route |
| Rewrite amplification | New logical input and row-writing branch merge pre-size all carried Blob payloads under one 32 MiB operation budget before read; predicate mutation carry applies the same cumulative byte ceiling while materializing bounded scan batches. Schema apply reads no Blob payload: its column changes are metadata-only (§8.4) |
| Compaction memory | Optimize sets the compaction scanner batch from the planned fragments' largest row, summing that row's Blob columns: as many rows (1 to 8,192) as fit 32 MiB of managed payload at that row's size, so one batch materializes at most 32 MiB of managed payload. A row whose Blob values together exceed 32 MiB is compacted in a batch of its own and materialized whole. This bounds payload per batch, not heap: Lance's writer copies inline payloads into its prepared arrays while it holds the batch (see the operator guide's optimize section). External descriptors are carried unread |
| External-source planning | Row-writing branch merge admits at most 8,192 external-reference cells and 32 MiB of retained URI metadata before HEAD; probes are bounded and normalized aliases deduplicate within the applicable operation or scan-batch envelope |
| Engine read memory | `BlobReader::read_range` returns at most `BLOB_READ_RANGE_MAX_BYTES` (4 MiB); larger values require consecutive calls and there is no unbounded full-read method |
| Delivery memory | Phase 2A adds a two-chunk queue, backpressure, and prompt cancellation without weakening the engine's 4 MiB per-call bound |
| Runtime replacement | Proposed read/write lifetime permits bind the exact serving generation through producer and operation settlement; closed/stale admission fails before target work |
| Range arithmetic | Half-open `start <= end <= length`; empty-at-end is valid; reversed/out-of-bounds ranges are typed and carry the logical length |
| Stale overwrite | Optional strong `If-Match`, evaluated at each freshly pinned attempt |
| Actor spoofing | Existing server-resolved actor and engine-wide Cedar enforcement |
| Partial graph visibility | Detached Mutation effects and one manifest publication door |
| External-object deletion | Never performed by OmniGraph |

The proposed lifecycle permit is mandatory and is not a workload-throttling
control: GET/HEAD retain read ownership, while PUT/DELETE retain write ownership.
The existing two-chunk semaphore bounds retained payload bytes independently. If measurements
show that long-lived Blob streams can starve ordinary reads, a separate workload
permit may be added without changing byte, snapshot, or generation semantics;
it still needs a cost/latency test before becoming a default.

### 10.1 Beyond the 32 MiB envelope

The 32 MiB ceilings are a resource envelope, not a limit of the data model.
They exist for three reasons:

- Lance's merge-insert runs its join with an unbounded memory pool, so a
  transaction's memory is bounded only by bounding its input (RFC 0023);
- a mutation or load holds its batches in memory until its one publication;
- Lance writes a Blob value from an in-memory Arrow array.

A setting cannot raise the ceilings: `write_max_bytes` (§4.3) only lowers them,
for a session or a process, and 32 MiB is its maximum. The evidence behind the figure is
[RFC 0023's cost gate](0023-key-conflict-fencing.md#114-cost-gate): paired
peak-RSS overhead of bounded fenced transactions under the old combined 32 MiB
accounting, for the workloads that gate names. It is not a workload-independent
process-memory bound, and it does not qualify the split envelope of §4.3, up to
32 MiB of payload plus 32 MiB of framing; qualifying that remains open work for
the same gate. A setting that raised the ceilings without such a measured
multiplier would promise a bound it cannot keep. Going beyond the ceilings means keeping large data out of
the write path's memory. There are three separate limits, each with its own dependency
and trigger:

1. **Large objects by reference.** An external reference has no size limit, and
   reads redirect without touching it. Today only an overwrite load keeps a
   source-supplied reference; every incremental write copies the object, because
   Lance's merge-insert writes with default `WriteParams` and refuses a reference
   outside the dataset's bases. The missing piece is a merge-insert that accepts
   write parameters ([lance#6426](https://github.com/lance-format/lance/issues/6426),
   implemented by the open [lance#7969](https://github.com/lance-format/lance/pull/7969)).
   [lance#9532](https://github.com/lance-format/lance/pull/9532), merged for
   Lance 13, already keeps a reference that merge-insert carries for a Blob
   column the source omits. Whether that carry bounds the payload of a managed
   column it also carries must be checked before OmniGraph relies on it. Once
   both are available:
   - incremental writes can store a source-supplied reference without copying it;
   - updates and `blob put` can carry a sibling's reference instead of reading
     it, which also removes the denying-policy case in §4.3.

   Trigger: the Lance release that ships the write parameters.
2. **Managed values above 32 MiB.** The pinned Lance 11 already exports a
   streaming `DedicatedBlobWriter`, which takes a value in successive chunks and
   returns its descriptor, and writer-prepared descriptor columns
   (`BlobDescriptorArrayBuilder`), so a value can be written without holding it
   in memory. But a dedicated sidecar's path is bound to the data file it belongs
   to, and merge-insert names its own data files. Using it therefore means a
   single-row replacement that writes its own data file outside the key-fenced
   merge-insert RFC 0023 requires for keyed writes, and that replacement must
   compose with conflict checks, detached staging, publication and collection.
   That design, not a Lance version, is the blocker, and it needs its own RFC.
   The PUT wire shape, a raw body, already allows a higher limit without change.
3. **Atomic operations above 32 MiB.** Mutation and load would stage a bounded
   chain of Lance transactions under one publication, as branch merge does, and
   validation would have to stream. Deferred until a workload needs an atomic
   write larger than the envelope; until then a large load is split into several
   commits, or replaces whole types with an overwrite load.

## 11. Error and observability contract

New errors use existing structured families where possible. The public contract
depends on typed code and fields, not an opaque Lance string.

| Condition | Engine class | HTTP |
|---|---|---|
| Unknown type/entity or null cell | `not_found` | 404 |
| Non-Blob property, invalid selector, non-nullable clear | `bad_request` | 400 |
| Branch and snapshot together / snapshot on write | `bad_request` | 400 |
| Disallowed or malformed external URI | `bad_request` with policy reason | 400 |
| Row rewrite would carry a stored ranged external reference, which merge-insert would widen | `bad_request`, naming type, id, and property | 400 |
| External source missing/unreadable | typed external source error | 424 Failed Dependency; never generic 500 |
| Upload/rewrite budget exceeded | `resource_limit` with limit/observed | 413 |
| PUT body is not `application/octet-stream` | route refusal before the body is read | 415 |
| PUT body deadline expired before the body arrived | shared ingress deadline | 408, not started |
| Managed HTTP range exceeds 4 MiB | consecutive bounded engine reads | 200/206; the 4 MiB ceiling bounds each payload read, not the requested representation |
| Valid but unsatisfiable HTTP range | `BlobRangeNotSatisfiable { start, end, length }` details | 416 plus `Content-Range: bytes */N` and `blob_range` |
| Blob write If-Match failed | `BlobWritePreconditionFailed { current_etag }` | 412 plus `blob_precondition_failure`; never graph `precondition_failure` |
| Generation lane closed before operation | shared proposed lifecycle detail | 503, not started |
| Captured generation schema token is stale | shared stale-generation outcome, once the runtime checks it on every route (§5.1) | shared refusal and designated-owner notification; no Blob-specific error or inline repair |
| Publication or control completion uncertain | exact engine outcome and retained publication evidence | existing mapping; never permission to replay |
| Owned write panics or has no knowable terminal outcome | shared proposed unknown-outcome class | 500; never success or replay |
| Persisted table/Blob integrity contradiction | `BlobIntegrity { reason }` | exhaustive server mapping is 5xx |

Phase 0 implements deterministic test probes for admitted external cells,
actual metadata-probe attempts, and successful external payload reads. Phase 2A
adds deterministic transport probes for zero-read HEAD, retained chunk/byte
bounds, backpressure, and disconnect cancellation. These are structural
acceptance evidence, not production telemetry.

Production delivery telemetry remains required before RFC 0033 is complete. It
must record operation, entity kind, managed/external/null classification,
requested and served byte count, range/full mode, precondition result, and
time-to-first-byte. It must never log payload bytes, bearer tokens, URI
credentials, or complete sensitive URIs. URI metrics use scheme plus a
keyed/irreversible base identifier. Phase 2A deliberately does not add a new
metrics backend merely to claim this box; the telemetry ships in a focused
follow-up against the repository's eventual production observability owner.
The [server runtime decision](2026-09-29-server-runtime-and-online-deployment.md#availability-and-supervision)
specifies bounded lifecycle status. Production telemetry stays with the
observability owner above; this RFC adds Blob classification, range, payload-byte,
validator, and delivery timing dimensions.

## 12. Test and acceptance plan

The implementation extends existing owners before creating new fixtures, per
`docs/dev/testing.md`.

### 12.1 Compiler

- Extend parser/typecheck tests to reject body-level `@unique` containing a Blob
  on nodes and edges.
- Extend query typecheck tests to reject direct and aggregate Blob projection
  instead of producing a result schema.
- Keep existing key/index/embed/comparison/match refusals green.

### 12.2 Engine

- Phase 1 extends `end_to_end.rs`'s existing Blob fixture rather than creating a
  second graph: managed node and edge reads; null versus valid-empty versus
  non-empty; exact-ID metacharacters; full, sub-, empty, reversed, out-of-bounds,
  exact-4-MiB, and one-over range requests; typed missing/non-Blob,
  `BlobRangeNotSatisfiable`, and exact-resource limit errors; current-branch
  freshness; and external descriptor classification after the target object is
  unavailable.
- `blob_read_on_upgraded_unmarked_v6_table_fails_closed_for_old_snapshots`
  pins the compatibility transition: schema-preserving Append retains the
  unmarked schema and makes the prior entry ineligible, while full-table
  Overwrite adopts the 0.10 catalog marker on its replacement fields.
- The `src/blob.rs` owner pins the ETag byte grammar with a literal golden vector,
  `BlobReader: Send + Sync`, typed `BlobIntegrity` for a missing/empty immutable
  manifest transaction-file witness, and the existing malformed-descriptor
  matrix.
  Integration coverage proves repeating the same exact table-manifest/cell read
  means the same token, an unrelated write to that table changes it, and a
  historical exact manifest admitted by the independent fences keeps its
  original token; range coverage owns the inclusive 4 MiB boundary.
- Phase 1 extends `branching.rs` for explicit named-branch/snapshot reads and a
  reader that stays on its captured bytes after branch advance or logical row
  deletion. Branch deletion/reclamation remains a destructive boundary: no test
  or API promise requires an uncached later range to survive it. The same owner
  pins the v6 boundary: a warm-bound fresh child is admitted through its
  inherited effective head; a recreated named-native table cannot reuse a held
  local handle; an older branch-owned snapshot fails `BadRequest`; and genuine
  inherited-main history survives ordinary advance while a same-version graph
  ref recreation is refused during snapshot authentication. A manifest e-tag is
  not an exception. The failpoint suite parks a live branch read after graph
  capture, replaces the branch, and proves the same refusal.
  `schema_apply.rs` proves a current renamed type/property selector on the
  current target and the Phase 1 `BadRequest` boundary at its pre-property-
  rename snapshot. Its existing soft-drop fixture additionally drops and
  re-adds the same Blob property name, then proves the old snapshot is refused
  as a different stable-property lifetime.
- Phase 1 migrates `export.rs`'s four-way null/empty/non-empty/external fixture to
  the facade. External classification stays descriptor-first while the target is
  unavailable; bulk export reads each batch's managed cells through one
  batched read per Blob column and must not loop over the single-cell API.
- `forbidden_apis.rs` removes the old `read_blob -> BlobFile` surface, classifies
  `read_blob_at` as read-only, and proves no durable call site was added.
- The canonical-input owner presents Lance's prepared four-child Blob struct to
  the shared logical Mutation/Load admission boundary, including
  `LoadMode::Overwrite`, requires typed refusal before table or manifest
  movement, and then proves a canonical retained external reference does not
  poison the following keyed write.
- Destructive-reclamation acceptance remains in `maintenance.rs`: readers never
  retarget, operators quiesce them before cleanup, branch deletion, or other
  destructive offline work, and a reclamation race may only fail loudly.
- Phase 3 extends the same `end_to_end.rs` fixture with update-only PUT, nullable
  clear, exact commit receipts, no-op clear `commit: null`, returned-ETag
  equality, and fresh/stale/`*` preconditions, including `If-Match: *` failing
  for a null cell. The exact-cell path is exercised for node and edge rows; a
  generic `.gq` wrapper is forbidden.
- `writes.rs`: inclusive and +1-byte PUT bounds; aggregate carried-row bound;
  and a two-Blob-column replacement whose old target is an unavailable external
  reference, proving that target payload is not read while the untouched sibling
  remains byte-identical. Every refusal proves table HEAD, manifest, lineage,
  and accepted state unchanged.
- The payload/row split (§4.3) is owned by the `write_max_bytes` owners: the
  `write_max_bytes*.gqt` and `load_write_max_bytes_*.gqt` cases (an exact
  payload beside its row, one more byte refused, a value carried by an update),
  `consistency.rs` and `merge_fast_forward.rs`. `writes.rs` owns the put's
  bound: an exact-limit put is accepted at the default and under a lowered
  `write_max_bytes`, one more byte is refused as `Blob write payload bytes`, and
  a carried managed sibling shares the payload allowance. It owns the sibling
  carry rule too: an external sibling keeps its descriptor unread under an
  admitting and a denying policy, its object deleted, for a node and for an
  edge, and a `merge` load of the whole row and a `.gq` update assigning both
  cells replace both without reading them.
- Phase 3 extends the existing Mutation rendezvous owner: a competing write
  forces fresh If-Match evaluation and a re-carry of the siblings from the fresh
  base within the bounded attempt count, a post-publication write cannot alter
  the first receipt/ETag, and branch ABA or an accepted-schema change between
  attempts fails closed. The proposed serving-view owner
  adds a Blob representative for stale-schema refusal and wholly-G1 execution.
- Later merge/mutation work in `branching.rs` retains merge preservation of
  empty bytes, operation-wide managed-plus-exact-range accounting, the 8,192
  external-cell and 32 MiB URI-metadata admission bounds, normalized probe
  deduplication, chunk-bounded payload reuse, and pointer-only no-I/O adoption.
- Existing schema-apply coverage gains an empty Blob and a neighboring non-empty
  Blob rather than adding a duplicate initialization fixture.
- `detached_commit_matrix.rs`: extend the existing writer × window × fault ×
  recovery-actor matrix with Blob PUT and clear, stopped after detached effects
  but before publication. Prove no visible Blob effect and the exact expected
  graph state/publication census, accounting for an admitted competing writer.
  Return-fault cells must resume writes on the same live handle
  once faults stop, without reopening; fresh-handle/read-only actors retain
  their independent state checks. Reuse the matrix's fixture and oracle.
- `failpoints.rs`: extend the post-publication lost-acknowledgment owners with
  Blob PUT and clear. Prove exact published state, no duplicate commit and
  same-handle write progress once faults stop, as well as fresh-read agreement.
  A published PUT has exact bytes and an ETag equal to a fresh read; a published
  clear has null/NotFound, no ETag, and rejects the old ETag. The injected call
  never invents a successful outcome; the proposed completion owner preserves
  evidence and later progress.
- Phase 3 registers new writes under Mutation in `forbidden_apis.rs`; no new
  durable call site appears.

### 12.3 Lance and maintenance guards

- The Lance 10.0.0 migration owns an exact `lance_surface_guards.rs` reproducer:
  non-empty and null in one fragment; valid empty leading the next fragment and
  followed by a non-empty neighbor; `compact_files`; then exact Arrow validity,
  bytes, cardinality, and neighbor integrity. The dependency bump may not land
  without this green guard.
- For every Lance selection API the implementation actually uses (`take_blobs`,
  `read_blobs`, or `read_blob_ranges`), surface guards pin request order and
  duplicates, one logical result per request, null as `None`, valid empty as a
  non-null empty result, and typed failure for an unknown or deleted stable row
  ID. An unused API need not become part of OmniGraph's contract.
- Extend the existing `maintenance.rs` Blob optimize test with the same
  empty-leading-fragment layout. Assert exact payloads and Arrow validity plus
  one atomic graph publication for the Blob and plain tables; row count alone is
  insufficient.
- `cleanup` retains a managed sidecar reachable from a snapshot/ref and never
  attempts deletion of an external URI. A process-local `BlobReader` is not a
  durable ref and does not widen cleanup's cross-process contract: readers must
  be quiesced before destructive GC; a raced read may return its captured bytes
  or fail loudly, but never switch versions.
- Phase 3 adds two surface guards. One pins that a whole-row merge-insert update
  on a stable-row-id table keeps the updated row's stable row id, which the
  write's ETag evidence reads back (§4.3). The other pins that the merge-insert
  writer refuses an external URI outside the dataset's bases, because it writes
  with default `WriteParams`; it goes red when merge-insert stores such a
  reference, which reopens carrying a sibling's reference (§4.3, Phase 4). A
  Lance release that lets a caller pass `WriteParams` to merge-insert reopens it
  too, through the dependency bump review.

### 12.4 Server, CLI, parity, and cost

- Phase 2A extends `data_routes.rs` with GET/HEAD headers; empty 200; ranges and
  conditionals; external 302 with zero external I/O; branch/snapshot validation;
  node and edge selectors; and authorization. A payload-read probe remains at
  zero for managed HEAD on both empty and near-limit values. The server runtime
  decision extends the same route owner with exact-generation read ownership and shared
  lifecycle 503s. Phase 3 extends it with owned PUT/DELETE, exact receipts,
  no-op clear `commit: null`, distinct Blob 412 details, 413, and actor
  attribution.
- `openapi.rs`: regenerate and compare each phase's binary request/response
  surface. The server runtime decision adds GET/HEAD lifecycle responses;
  Phase 3 pins write lifecycle, the exact receipt, and the distinct Blob precondition without
  exposing storage identity.
- Phase 2B's pure `crates/omnigraph-cli/src/blob_cli.rs` units own range
  validation and clamping, whole-object external URI admission versus the
  ranged-descriptor fail-closed behavior shared by `get` and `stat`, and
  embedded/remote target-change diagnostic parity.
- Phase 2B extends `cli_data.rs` with raw stdout and file GET, full/offset/
  length/ranged reads, null versus valid empty, node and edge selectors,
  black-box refusal of positional graph-URI, `--cluster`, and unconsumed `--as`,
  branches and snapshots, managed/whole-object-external stat, external GET
  no-follow, zero/overflow pre-resolution refusal, unsatisfiable-start
  pre-transfer refusal, end-at-EOF clamping, JSON output, and stable failure
  text. The user-facing docs explicitly record that an
  environmental mid-stream failure exits nonzero but may leave a partial output
  prefix. Phase 3 adds stdin/file PUT, clear, exact receipts, and structured
  lifecycle/precondition failures to the same owner.
- Phase 2B extends `parity_matrix.rs` with byte-identical managed full, range,
  and snapshot reads plus exact structured stat output—including ETag—against
  embedded and served graphs backed by one immutable hard-linked native
  manifest and payload tree. In that identical-physical-tree fixture, the exact
  resolved-view witness and shared failure diagnostics are equal too. This does
  not make the opaque witness a cross-copy identity contract: independently
  copied stores may carry different native manifest ETags. External no-follow
  behavior matches and `KNOWN_DIVERGENCES` remains empty. Phase 3 adds mutation
  receipt and structured-error parity.
- `write_cost.rs` and its S3 owner: fixed external-reference counts prove shared
  registry reuse, URI deduplication, bounded probes, and no per-row cold setup.
  The live S3 cell uses 64 normalized-equivalent references and requires exactly
  64 admitted cells, one metadata request, and one payload read.
- Extend the bounded transport/backpressure owner with a paused-client test that
  records at most two retained chunks and at most 8 MiB of retained payload for a
  near-limit managed Blob. Disconnect must drop the reader, snapshot pin, and
  generation capture after the scoped producer settles. Empty HEAD and external
  redirect paths also release exactly one read-lifetime permit.
  These deterministic counters, rather than a platform-noisy RSS number, are the
  acceptance gate.
- Phase 3 extends `data_routes.rs` for the raw PUT route: a wrong
  `Content-Type` returns 415, a declared `Content-Length` over the limit returns
  413 before any body byte is read, a body of exactly 32 MiB is admitted and one
  more byte refused, an expired body deadline returns 408, and the ingress
  reservation shrinks to the received size. A refusal raised before an effect
  leaves admission open.
- Phase 3 makes the CLI's managed HTTP test proxy carry binary request bodies
  above its current 1 MiB cap and inject faults on PUT and DELETE `/blob`, so the
  `system_remote` lost-delivery matrix covers both verbs. Parity rows normalize
  the ETag, which hashes a transaction file name holding a per-commit UUID, and
  write into copied twins, never the hard-linked read fixture.
- Extend the proposed real HTTP cancellation owner with Blob PUT and DELETE after
  write admission: HTTP/1 disconnect, supported HTTP/2 reset, and request timeout
  may lose delivery but the owned work remains registered through settlement,
  never replays, and notifies its completion owner when convergence is required.

Every phase requires the canonical workspace test graph, its relevant focused
suites from a clean baseline, and `scripts/check-agents-md.sh`. Phase 1 adds no
HTTP route, CLI verb, HTTP wire DTO, or OpenAPI schema: the existing drift test proves
that product-surface absence. Mechanical integration changes are still required:
the server's exhaustive `OmniError` mapping handles the new variants, and
server/CLI fixtures migrate from the removed embedded method to `read_blob_at`.
The live raw PUT → ranged GET → stale If-Match exercise against the cluster
server becomes an acceptance gate only when Phases 2 and 3 expose those
transports.
The object-store cost evidence is explicitly on-demand and is not implied by the
canonical local test graph. Follow the current
[deployment guide](../user/deployment.md),
run `cargo test -p omnigraph-engine --test integration write_cost_s3::` with the documented
bucket, endpoint, and credential environment, and attach the untruncated test log
plus the non-secret endpoint configuration to the implementation PR.

## 13. Rollout

Implementation lands in ordered phases; a later phase may not weaken an earlier
correctness gate.

### Phase 0 — substrate, correctness, and containment

- Land the Lance 10.0.0 migration with the exact positive compaction surface
  guard from §12.3. This is a prerequisite for every following phase; no Blob
  compaction skip is introduced.
- Centralize descriptor decoding and fix empty/null behavior everywhere.
- Reject Blob query projection and body-level unique constraints.
- Add the external-base policy, default deny, and route all existing URI ingress
  through it.
- Correct public docs that describe the physical Blob field as LargeBinary.

### Phase 1 — engine read facade

- Add typed node/edge selector, snapshot-aware descriptor-first read, managed
  reader, external reference, and validator. Range calls are half-open,
  `start <= end <= length`, accept empty-at-end, and return at most
  `BLOB_READ_RANGE_MAX_BYTES` (4 MiB).
- Pin the validator as SHA-256 over the domain, five ordered big-endian `u64`s,
  one big-endian byte length, and the exact non-empty UTF-8 bytes of the opened
  immutable Lance manifest's `transaction_file` identity. Missing identity is
  `BlobIntegrity`; invalid ranges are `BlobRangeNotSatisfiable`.
- Remove the public Lance-returning `read_blob`; internal callers migrate in the
  same release. Because the crate is pre-1.0, no permanent compatibility wrapper
  may continue leaking Lance.
- Resolve selectors through the current accepted catalog. The current type alias
  binds across pure type-rename history by stable table/incarnation identity,
  subject to the independent property and branch fences; the old alias is not
  retained. Defer crossing a historical property rename to its old physical
  field; both a pre-rename target under the current property alias and the
  retired alias fail loudly rather than falling back to field position.
- Persist `omnigraph.stable_property_id` on every physical user field newly
  initialized, added, or schema-rebuilt by 0.10 and compare it on Blob reads.
  Schema-preserving Append, Merge, and mutation writes retain an upgraded
  table's unmarked schema; a full-table Overwrite adopts the current 0.10
  catalog schema and marker on the replacement fields without rewriting older
  versions. Never substitute Lance field ID. For a pre-0.10 v6 field without
  the marker, admit only a snapshot whose table entry is exactly the current
  physical entry; refuse older snapshots as lacking a property-lifetime
  witness. Soft-drop/same-name re-add must refuse the retired lifetime.
- Authenticate every explicit snapshot by requiring its reopened manifest's
  exact graph-head row to name the resolved commit; this closes named graph-ref
  ABA even when the selected table is inherited from main. For a table stored
  on a named native branch, bypass the held-handle cache and cold-recheck the
  selected graph ref's effective head after opening it because v6 persists no
  native `BranchIdentifier`; a table-manifest e-tag is not a substitute.
  Genuine inherited-main history remains eligible after the first proof, while
  older branch-owned snapshots and raced live captures fail loudly. Independent
  property/schema checks still apply. Never infer branch incarnation from name
  and numeric version.
- Preserve the exact captured version across branch advance. Do not add a
  durable live-reader lease: branch deletion/reclamation and destructive cleanup
  require quiesced readers when completion is required. An uncached later range
  may fail loudly after reclamation, but it never returns different bytes.
- Keep the product capability engine-only. Mechanical server error-mapping and
  integration-fixture migrations are allowed, but no HTTP route, CLI verb, HTTP
  wire DTO, or OpenAPI schema is added.

### Phase 2A — HTTP read delivery

- Add HTTP GET/HEAD, ranges and conditionals.
- Keep selectors graph-level and return the exact resolved snapshot header for
  managed and external cells.
- Pin the two-chunk/8-MiB backpressure envelope, zero-read HEAD, and prompt
  disconnect cancellation before adding another carrier.
- Keep the deterministic transport probes as the acceptance owner; add the
  production delivery telemetry specified in §11 as a focused follow-up rather
  than coupling an observability substrate to this route slice.

### Phase 2B — CLI read delivery

- Add graph-level CLI get/stat for node and edge cells through the ordinary
  Data/Any `--store` or `--server` scope; do not add positional graph-URI or
  `--cluster` addressing.
- Stream raw managed bytes to stdout or `--out` in bounded ranges. Support
  offset-plus-length, offset-to-end, and length-from-zero forms; reject zero
  requested length and overflow before resolution, clamp an end beyond EOF,
  and reject an unsatisfiable start before payload transfer. A mid-stream
  failure is loud and may leave a partial output prefix.
- Keep external delivery descriptor-only: stat reports a whole-object URI
  without target I/O and get refuses with the URI and a stat suggestion rather
  than following it; both verbs fail loudly for ranged external descriptors.
- Share the transport-neutral stat DTO and keep embedded/remote parity with no
  accepted Blob-specific divergence.

### Phase 3 — mutation

Implemented: 3A in #908, 3B in #922 and 3C in #928.

- **Served-read prerequisite:** met. The routed `GraphRequest` lease and the
  read observer are held by the GET/HEAD response through EOF; the bounded
  transport tests of §12.4 that assert it for Blob land with 3B. The schema-token
  check of §5.1 is the runtime's, for every route.
- **3-pre — accounting:** done, with the `write_max_bytes` setting: row data
  and logical Blob payloads have independent allowances (§4.3) for every keyed
  writer and for the compatibility loader's pre-decode forecast. The two §12.3
  surface guards land with 3A.
- **3A — engine:** add `Session::put_blob_at_as` and `clear_blob_at_as` through
  the shared Mutation staging/publication tail: a kind-agnostic exact-ID adapter
  generalized from the update path, the publish tail extracted so Mutation keeps
  one publisher call site, `commit_all` returning per-table detached evidence,
  and the bounded re-prepare loop of §4.3. Return the exact commit and
  same-publication Blob evidence; do not heal inline or synthesize `.gq`.
- **3B — HTTP:** add PUT/DELETE through owned execution and pin receipts, the raw
  ingress route of §5.2, distinct Blob preconditions, lifecycle errors, OpenAPI,
  cancellation, and failpoint behavior, with the shared `If-Match` parser in the
  API types.
- **3C — CLI:** add put/clear with embedded/remote exact-receipt and
  structured-error parity.

### Phase 4 — measured optimization

- Batched reads (`read_blobs`) landed for materializing rewrites, export, the
  change-feed baseline, change images and entity reads (§4), and schema apply
  stopped rewriting Blob columns (§8.4). Remaining: benchmark. The active
  benchmark catalog runs GQ operations only, and Blob reads and export are not
  GQ operations, so that benchmark waits for a harness that can drive them;
  until then `export.rs::export_reads_each_batch_of_managed_blobs_in_one_read_per_column`
  pins the read count. Tuning is optional and may not weaken the batched
  contract or change logical behavior.
- Retain the exact empty/null/neighbor compaction guard across every future Lance
  dependency bump.
- Consider descriptor-preserving unchanged-cell updates only with an ownership
  proof and recovery guard.

Existing stored external references need no migration. Operators who require
new URI ingress must add explicit bases before upgrading a workload that writes
them. This intentional secure-default change is called out in release notes and
as a graph-attributed effective-Deny warning in `cluster validate` output.

## 14. Invariants and deny-list check

No architectural invariant is weakened.

- **Respect the substrate:** Lance remains the Blob-v2 store and batched reader.
  OmniGraph adds coordination and transport, not a competing object layer.
- **One publication door / mutation once:** PUT and clear enter the existing
  Mutation transaction and one manifest CAS; disconnect never replays them.
- **One coherent accepted view:** every served operation uses one immutable
  runtime generation. Every read resolves catalog, table version, exact
  immutable-manifest identity, row, descriptor, and bytes from one `ReadTarget`
  within it.
- **One completion authority:** no Blob-specific direct commit or recovery
  protocol is introduced; the shared engine publication contract and proposed
  server completion owner apply, and a Blob entry point never heals inline.
- **Strong consistency:** validators and preconditions are evaluated against the
  captured base; success is returned only after graph publication, with the
  exact commit and ETag derived from that same publication outcome.
- **Physical state is derived:** placement kind and thresholds remain Lance-owned;
  the positive guard protects current optimize. Only a future dependency bump
  may introduce a tested typed skip for unsafe physical work, without failing
  logical reads or writes.
- **Stable schema identity:** ETags and internal selectors use stable table,
  incarnation, and property IDs rather than aliases or paths. ETags additionally
  bind the exact opened Lance manifest's non-empty `transaction_file` identity
  so same-version branch deletion/recreation ABA cannot reuse a token.
- **Loud integrity:** false-null projection is removed, malformed descriptors
  error, and external failures are typed.
- **Typed IR and pushdown:** Blob stays a first-class type, and exact ID lookup is
  a structured expression rather than SQL text.
- **Authorization at the boundary:** engine-wide Cedar applies to embedded,
  server, and CLI writes; external-base policy is handle/builder-bound for
  embedded calls and part of the same applied generation for served calls.
- **Bounded failure:** upload, rewrite, range, probe concurrency, stream buffering,
  operation ownership, and cancellation all have explicit ceilings.
- **One source of truth:** Lance and the manifest remain authoritative; Blob
  metadata is derived descriptor state, not a parallel catalog.

The proposal explicitly avoids the relevant deny-list items: no custom WAL,
job queue, alternate writer, maintained side table, string-flattened filter,
silent fallback, cloud-only fix, or public substrate type. The permanent
positive compaction guard prevents a known physical rewrite defect from becoming
logical byte corruption. If a later dependency bump needs a temporary skip, the
bump itself must add and test that typed behavior before it can land.

## 15. Compatibility and reversibility

### 15.1 Storage format

No manifest, accepted SchemaIR, table path, Blob descriptor, or file-format
change is required. Current V2_2 Blob values need no rewrite; the new
single-cell historical facade applies the conservative incarnation and property-
lifetime witness boundaries in §15.2. This part is highly reversible because
the facade derives from existing state.

### 15.2 Public behavior

GET/HEAD/PUT/DELETE and CLI verbs are additive, but once released their routes,
range rules, validator format, redirect behavior, error codes, and table-version
granularity become observable contracts. The `v1` ETag domain separator permits
a future token format without ambiguous comparison.

Because Phase 3 has not shipped, replacing the draft's DELETE `204` and bare
commit-ID response with the shared exact receipt has no released compatibility
cost.

The Phase 1 Rust facade is observable too. It removes the pre-1.0
`Omnigraph::read_blob` method that returned Lance's `BlobFile` and replaces it
with engine-owned `read_blob_at`, `BlobRead`, `BlobContent`, and `BlobReader`.
There is no compatibility wrapper: retaining one would keep Lance placement and
reader behavior in OmniGraph's public contract. This is a source-incompatible
break for embedded callers but requires no graph rebuild. The exact ETag byte
grammar, half-open range rules, 4 MiB per-call ceiling, and typed error variants
become public contracts in the same release.

Phase 1 accepts selector aliases from the handle's current accepted catalog. A
current type alias remains able to read pre-rename table history because stable
table/incarnation identity crosses the rename; the retired type alias is not a
compatibility spelling. This structural binding remains subject to the
independent property-lifetime, physical-name, and branch-incarnation checks.
Automatic property-field crossing through a historical rename is deferred: a
pre-rename target lacks the current physical field, while
the retired property alias is absent from the current catalog, so both return
`BadRequest` rather than inferring a column. That limitation is reversible and
changes no stored state.

The property-lifetime marker is additive field metadata on physical user fields
newly initialized, added, or schema-rebuilt by 0.10, not a manifest-schema bump.
Schema-preserving Append, Merge, and mutation writes retain an upgraded table's
unmarked schema. A full-table Overwrite adopts the current 0.10 catalog schema
and marker on its replacement physical fields without rewriting older versions.
Pre-0.10 v6 fields remain readable at their exact current physical table entry.
An older selected entry without the marker returns `BadRequest` (`no persisted
property-lifetime witness`) even when no rename occurred, and a marker from a
soft-dropped/re-added same-name property returns `BadRequest` as a different
lifetime. This fail-closed compatibility boundary never treats Lance field IDs
as graph identity.

Named-branch read eligibility has a separate conservative compatibility
boundary. V6 historical entries do not persist Lance's native
`BranchIdentifier`, and a manifest e-tag is not a sufficient substitute. An
explicit snapshot first requires its reopened manifest's exact graph-head row
to name the resolved commit, closing named graph-ref ABA even for an
inherited-main table. A table stored on a named native branch then bypasses the
held-handle cache and is cold-rechecked against the selected graph ref's
effective current head after the open. A live capture whose branch moved before
that proof and an older branch-owned snapshot are refused with `BadRequest`
(`no persisted native-branch incarnation witness`) rather than trusting a
branch name and numeric version that deletion/recreation can reuse. Genuine
main/inherited-main table history remains eligible after the graph-snapshot
proof; the independent property/schema checks still apply. This narrows a read
case without a manifest-format change.

Three deliberate behavior tightenings are not backward-compatible in the loose
sense:

1. a query that returned false null for a Blob now fails typechecking;
2. a body-level Blob `@unique` schema that failed only during writes is rejected
   by new init/schema-apply admission; a historical accepted v6 contract remains
   openable through the compatibility parser for inspection/export; and
3. new external URI ingress is denied without explicit bases.

All three replace unsafe or non-executable behavior. They require release-note
callouts but not a storage migration. Existing external references remain
readable, which keeps rollback and staged policy rollout possible.

The applied allow-list is nevertheless a control-plane compatibility boundary:
v0.10 stores its normalized form in an optional graph-resource field that the
strict v0.9 state parser does not know. A rollback therefore uses v0.10 to
remove `external_blobs` from desired configuration and apply default deny to
convergence before starting v0.9. That transition omits the optional field and
restores the historical graph-resource digest without a manifest or data-table
write. It restores only a v0.9-readable state shape: v0.9 itself has no
external-base policy and admits arbitrary supported external URIs, including
`file://`. Writers must be quiesced and the whole serving/control-plane fleet
cut over together; mixed v0.9/v0.10 writers are not a supported policy rollout.
If the external-ingress boundary is required, rollback to v0.9 is prohibited.
Editing desired YAML alone leaves the applied allow authority in place;
hand-editing the ledger severs the digest binding. Serving and every
state-mutating command refuse that ledger before a recovery sweep can reuse or
re-sign its metadata; restore the ledger from a trusted copy before retrying.

### 15.3 Substrate dependency

The exact positive compaction surface guard is a permanent dependency-bump gate;
the initial implementation contains no skip. No upstream fix is assumed by
version number alone. A future Lance bump must run `lance_surface_guards` and the
full workspace graph and cannot land while the guard is red unless that same
change carries a proven fix or a tested, typed per-table skip.

## 16. Drawbacks and rejected alternatives

### Keep returning `BlobFile`

Rejected. It leaks the substrate, cannot express historical target or external
no-I/O classification safely, and makes every caller own range/error semantics.

### Continue using base64 JSON only

Rejected. It wastes bandwidth and memory, reduces the usable payload beneath
the body envelope, has no range delivery, and encourages callers to materialize
whole values.

### Proxy or sign external objects in the server

Rejected for V1. Proxying turns every graph reader into a consumer of server
credentials and foreign-store availability. Signing is provider-specific and
would falsely imply that OmniGraph owns external-object delivery. The stored URI
is returned to the authorized caller without server-side I/O.

### Permit external URIs by scheme

Rejected. `s3://` or `file://` alone grants far too much authority. Exact
normalized bases are the smallest reviewable unit.

### Copy every external object into managed storage

Rejected as a universal rule. It removes the reason external references exist,
can make overwrite unbounded, and would silently alter export/rebuild behavior.
Keyed modes retain their current bounded copy because the current Lance merge
path cannot preserve the reference.

### Add a graph-level content-addressed Blob store

Rejected. It would create a second authority, reference counting, GC, recovery,
branch/snapshot ownership, encryption, and migration surface for behavior Lance
already supplies. Five more changes would expand this into a database beside the
database.

### Expose placement thresholds in `.pg`

Rejected pending evidence. The annotation would be persisted and migration-
relevant while solving only speculative tuning. Lance defaults and physical
optimization remain the lower-liability choice.

### Compact blob-bearing tables and merely document the empty bug

Rejected. A known reachable corruption case cannot be converted into an
operator caveat. This RFC requires Lance 10.0.0 plus the positive guard before
implementation. A future regression blocks its dependency bump unless that same
change supplies a proven fix or a tested skip; logical bytes are never put at
risk merely to retain compaction throughput.

## 17. Resolved implementation choices

Phase 0 fixed the two spellings that were open when this RFC was drafted:

1. **Configuration spelling.** `graphs.<id>.external_blobs.allow[]` carries
   exact `{ base, scope }` entries. Scope is `server_safe` or `embedded_only`;
   there is no operator- or request-level override.
2. **External dependency error mapping.** A malformed or disallowed URI is a
   typed policy failure and HTTP 400. A configured source that is missing or
   unreadable is a typed external-source failure and HTTP 424 Failed
   Dependency, never an opaque 500 or an unchecked retained reference.

These choices do not change storage semantics, the trust boundary, or the one-
publisher architecture.

## Decision log

- 2026-12-03: A write keeps a stored external reference it does not assign,
  unread, whatever its shape or the graph's policy (#1274): Lance 15's
  `MergeInsertBuilder::with_params` lets every keyed writer store the carried
  URI as the same descriptor. Lance 15's merge-insert stores a range as the
  whole object, so a row rewrite that would carry a ranged reference is
  refused instead; carrying a managed sibling still reads and rewrites it.
  `StoredExternalBlobDenied` is removed. Superseded: §4.3's "An external
  sibling is admitted by the graph's current external-Blob policy, read, and
  stored as managed bytes", its sentences on `StoredExternalBlobDenied` and on a
  row holding two external cells under a denying policy, and its "Keeping a
  sibling's reference needs a Lance merge-insert that accepts … not to Phase
  3."; §7.2's "A predicate mutation that carries an existing persisted
  external descriptor discovers it through bounded materialization scans: …
  probed again in a later batch."; §11's `StoredExternalBlobDenied` row; and
  §12.2's sentence on the sibling carry rule (an external sibling becoming
  managed, or refused under a denying policy).
- 2026-10-11: Phase 3 is implemented: the engine writes (#908), `PUT` and
  `DELETE /blob` (#922) and `blob put` / `blob clear` (#928). The Phase 4
  benchmark waits for a harness that can drive Blob reads and export, which are
  not GQ operations. Superseded: the header's "Phase 3 (mutation) is planned
  against current main in §13"; and §10.1's "The ceilings are not a setting."
  and "A setting without such a measured multiplier would promise a bound it
  cannot keep.", since `write_max_bytes` now lowers the ceilings but cannot
  raise them.
- 2026-10-10: Step 3-pre landed as part of the `write_max_bytes` session
  setting rather than on its own. Row data and logical Blob payloads get
  independent allowances of `write_max_bytes` each, 32 MiB by default and at
  most 32 MiB, captured once per operation, for every keyed writer and the
  compatibility loader's forecast, which classifies a `base64:` value as payload
  only for a declared Blob property. The Blob put checks its value against the
  session's allowance, so a lowered `write_max_bytes` lowers the put's bound too.
  A PUT carries no settings, so the route refuses a body over the server's
  process `write_max_bytes` before reading past it and reserves only that much
  ingress; the CLI keeps its 32 MiB pre-read bound, the setting's maximum,
  because a served caller cannot see the server's value. The payload/row split
  is owned by the `write_max_bytes` owners, so §12.2's `writes.rs` split bullet
  narrows to the put's bound. The two §12.3 surface guards move to 3A. Superseded: §4.3's "The raw
  managed payload limit is 32 MiB inclusive" and "the same operation-wide 32 MiB
  pre-effect payload budget"; §10's "Route and engine 32 MiB inclusive limits in
  payload bytes, separate from the batch framing budget"; and §13's 3-pre
  bullet, including "plus the two §12.3 surface guards. This lands first".
- 2026-10-08: Phase 3 is planned against current main, after checking every
  substrate and code assumption it makes.
  - Payload bytes and batch framing get separate budgets for every keyed writer
    (§4.3). A one-row batch holding a 33,554,432-byte value measures 33,555,112
    bytes in Arrow memory, so the combined 32 MiB ceiling refused every
    exact-limit value from a PUT, an embedded `.gq` parameter, a carried
    cell or a load; the inclusive promise is kept by counting payloads by
    logical length. The compatibility loader's pre-decode forecast splits the
    same way; the strict NDJSON loader keeps its 32 MiB encoded-line limit and
    HTTP bodies their encoded limits, so those paths admit less.
  - Untouched sibling Blob cells are carried by value under the `.gq` update
    rule, including an external sibling becoming managed, or
    `StoredExternalBlobDenied` under a denying policy (§4.3). Lance 11 offers no
    single-cell Blob write, its stored descriptors are bound to their data file,
    and its merge-insert writes with default `WriteParams`; a row with two
    external cells under a denying policy is changed by a `merge` load of the
    whole row, for a node or an edge, or for a node by an update that assigns
    both. Keeping a sibling's reference stays in Phase 4, behind a
    guard that goes red when merge-insert stores an outside-base reference.
  - The write methods are `Session` methods; edges are written by the same
    exact-ID adapter while `.gq` keeps refusing an edge `update`.
  - Put and clear re-prepare after a pre-effect conflict, unlike a predicate
    update, because the target value does not depend on the read; the ETag uses
    the detached version the pin stages, read from the commit's own dataset.
  - PUT is a raw ingress route like `/load/ndjson`, adding 415 and 408, and the
    served-read prerequisite is met; no route checks a schema token yet, so the
    stale-generation outcome stays with the runtime for every route.
  - `clear` is not gated by a CLI confirmation; `If-Match` has one parser in the
    API types.
  - The 32 MiB ceilings stay as the Phase 3 envelope. §10.1 records the three
    paths beyond it (references, streamed managed values, atomic chains), what
    blocks each, and its trigger.

  Superseded: §4's `impl Omnigraph` placement of the write methods; §4.3's "The
  raw managed payload limit is 32 MiB inclusive. The engine rejects a larger
  value before any staged fragment" paragraph and its "A replacement may
  reprepare after an ordinary pre-effect conflict" paragraph; §5.2's "enters the
  proposed atomic write-admission boundary. That operation acquires the
  write-lifetime permit, registers, and spawns on the same generation";
  §6's "`clear` asks for confirmation only according to the CLI's existing
  destructive-operation rules"; and §13's Phase 3 bullets, including "when the
  proposed operation ownership and serving views land".
- 2026-10-04: Schema apply's column changes became metadata-only Lance
  commits: renames and drops as a detached `Project`, additions as a detached
  `Merge` over the unchanged fragments, keeping every data file. The rewrite
  had held every managed payload of a table in memory inside the server's
  deployment path. Superseded sentences: §4's "a carried update or merge cell,
  the bounded rewrite stream and the schema-apply rewrite each pass one
  batch's managed stable row ids to one streamed call" (the schema-apply
  rewrite is gone); §8.4's "Lance's current logical Blob input cannot express
  an existing external offset/length range, so schema apply refuses such a
  valid ranged descriptor before recovery arm or table movement; it never
  silently widens the cell to the whole object.", "Supporting
  descriptor-preserving ranged schema rewrites remains part of the future
  ownership-proof optimization below.", "The current materializing rewrite is
  a V1 implementation, not an ideal physical plan, and the schema-apply
  rewrite is not bounded: it scans the whole table into one batch and holds
  every managed payload of a rewritten Blob column in memory before staging."
  and "A bounded, streamed schema-apply rewrite is required future work."
  (a ranged descriptor is now kept as stored, and no rewrite remains to
  bound); §10's rewrite-amplification sentence "The schema-apply rewrite has
  no byte ceiling yet (§8.4)"; and Phase 4's "make the schema-apply rewrite
  bounded and streamed (§8.4)". A dropped Blob property's managed bytes now
  stay with their data files until the next `optimize`, which rewrites every
  fragment still holding a dropped column without reading it (the
  `compaction_memory.rs` erasure instrument measured 34.1 MiB at its peak on 64
  rows of a kept and a dropped 1 MiB value, under the 42 MiB compaction bound),
  and `cleanup` then deletes them once no retained version names them. The
  `lance_surface_guards.rs` evolution guard pins the Lance facts; the
  `compaction_memory.rs` instrument measured schema apply's peak at 72.1 and
  136.1 MiB on 64 and 128 MiB Blob tables before, and 5.1 MiB on both after.
- 2026-10-08: Export, the change-feed baseline, change-feed images and entity
  reads read managed payloads through the batched `read_blobs` helper the
  materializing rewrites use, closing that Phase 4 item. Export and the
  baseline issue one call per Blob column per batch of rows they walk and
  consume it row by row, so one row's values and each call's bounded I/O
  buffer are resident, not the batch's payloads; descriptor classification of
  the whole batch precedes the call, so a ranged external descriptor is still
  refused or described before any payload I/O. Change images and entity reads
  stay one row per call: the change feed admits one change at a time against
  its page budget, and reading ahead would fetch payloads a closed page
  discards. The storage upgrade no longer reads Blob values, so no production
  path calls `read_blob_ranges`. Superseded: §4's "Upgrade validation reads
  managed bytes through `read_blob_ranges` in bounded windows." and "Export
  and change-feed images still read one row at a time through `take_blobs` and
  `BlobFile::read`, and the single-cell read facade uses `take_blobs`; moving
  export and change images onto batched reads is Phase 4 work."; §9's
  "Materializing rewrites read complete managed payloads with
  `Dataset::read_blobs` and upgrade validation reads ranges with
  `Dataset::read_blob_ranges` (§4); export, change images and lazy single-cell
  reads use `take_blobs` behind the engine facade."; §12.2's "bulk export keeps
  its own `take_blobs` selection"; and Phase 4's "Batched reads landed for
  materializing rewrites (`read_blobs`) and upgrade validation
  (`read_blob_ranges`). Remaining: move export and change images onto batched
  reads and make the schema-apply rewrite bounded and streamed (§8.4)".
- 2026-10-03: Current server-runtime cross-references now name the accepted
  decision; implementation and qualification gates remain with that owner.


- 2026-10-02: §8.3's change-feed baseline describes a ranged external
  descriptor as `{"uri", "offset", "length"}`, as change images do, instead
  of refusing it. The consumer starts from exactly the baseline's state and
  already reads that object in images; a refusal left a graph holding such a
  row with no baseline, and a bare URI would be wrong data. Plain export still
  refuses, because its output is a reloadable backup. §8.3's "Change-feed
  images and entity reads, which are not reloaded, share the decoder but
  describe a ranged descriptor exactly as `{"uri", "offset", "length"}`
  without reading the object, so a feed cursor passes its commit." and the
  2026-09-30 entry's "the change-feed baseline, an export, still refuses." are
  superseded.
- 2026-10-02: §7.3's sentence "Stored external references can be opened,
  exported, inspected, and redirected even when new ingress is denied." is
  superseded by the version that limits export and redirect to a reference
  naming its whole object, as §5.1 and §8.3 already require.
- 2026-10-02: §3.1 adds that an external descriptor with an offset and a
  persisted size of 0 is refused by the decoder as a Blob integrity error,
  because Lance's external reader substitutes the object size for size 0 but
  keeps the position. No earlier sentence is superseded; the rule narrows the
  `External` state.
- 2026-10-02: §11 gains the `StoredExternalBlobDenied` row (HTTP 400, naming
  type, id, and property): an update that must carry a stored external
  reference the graph's policy refuses, kept apart from the policy refusal of
  caller input. No earlier sentence is superseded.
- 2026-10-02: §4.3 adds that a `.gq` `update` assigning null to a nullable Blob
  clears it, that an update never reads the old value of a Blob it assigns,
  and that a null on a non-nullable Blob is refused before the table opens.
  No sentence of this RFC is superseded; an update that kept the old value on
  null was a defect outside it.
- 2026-09-30: §8.3 adds that change-feed images and entity reads describe a
  ranged external descriptor as `{"uri", "offset", "length"}` instead of
  refusing it. Refusing there made a feed page holding such a row fail on
  every poll, so its cursor could never pass the commit. No earlier sentence
  is superseded; the change-feed baseline, an export, still refuses.
- 2026-09-30: Narrowed references to the proposed v0.12 server scope: independent
  historical availability and stronger retention need a separate proposal;
  stale-generation refusal notifies the designated owner, and lifecycle status
  does not introduce a generic metrics owner. Accepted Blob behavior and current
  reader-quiescence requirements are unchanged.
- 2026-09-30: Phase 3 Blob pre-publication coverage extends the detached-commit
  matrix, including its default same-handle liveness actor; post-publication
  acknowledgment loss remains with the failpoint owners. This assigns proposed
  coverage, not implementation evidence.
- 2026-09-29: The server runtime proposal replaces the dependency on RFCs
  0034–0036 in the served lifecycle, authority, and Phase 3 prerequisites.
  The publication and failure-test paragraphs now follow detached Mutation
  effects and final pins, superseding their recovery-v9 sidecar, compensation,
  and recovery-audit requirements. Blob behavior and this RFC's acceptance are
  unchanged; the replacement server contracts remain proposed.
- 2026-09-29: External Blob bases must be disjoint from OmniGraph storage. A
  base over a graph or cluster root let a keyed write copy manifest, table, or
  ledger bytes into a managed cell served past Cedar. §7.1's sentence
  "Configuration validation normalizes it once, rejects URI user-info and
  query/fragment credentials, and rejects overlapping or ambiguous encodings."
  is superseded by the version that also rejects a base overlapping the cluster
  storage root (config validation, serve boot) or the handle's own graph root
  (engine policy install); §10 gains the matching risk row.
- 2026-09-29: §8.3 now refuses a ranged external descriptor on export,
  superseding "an external reference emits its URI", which widened the range
  to the whole object on reload. The redirect, CLI delivery and schema rewrite
  already refused it; export now shares their whole-object check.
- 2026-09-29: Factual corrections to match the code. §4's "Complete-payload
  internal work uses Lance's batched `read_blobs` API." and "Range work prefers
  `read_blob_ranges` when it supports the needed selector." are superseded by
  the account of which paths batch (materializing rewrites, upgrade validation)
  and which still read one row at a time (export, change images, single-cell
  reads). §8.4's "The current materializing rewrite is accepted as a bounded V1
  implementation, not as an ideal physical plan." is superseded: the
  schema-apply rewrite holds a whole Blob column in memory, and a bounded
  streamed rewrite is required future work. §8.5's "Cleanup remains
  Lance-owned version GC under OmniGraph's manifest/ref/recovery floors. It can
  remove managed Blob sidecars only when Lance proves they are no longer
  reachable from retained dataset versions." is superseded by the engine
  collector, which never calls stock `cleanup_old_versions`. §9's "Batch
  complete reads use `Dataset::read_blobs`; batch range reads use
  `Dataset::read_blob_ranges`; lazy single-cell reads may use `take_blobs`
  behind the engine facade." is superseded by the version aligned with §4.
  §12.2's "bulk export itself retains its batched reader" is superseded by
  "bulk export keeps its own `take_blobs` selection". Phase 4's "Benchmark and
  tune the already-required batched complete/range reads in export and
  materializing rewrites." (§13) is superseded by the landed/remaining split. §10's
  rewrite-amplification row gains the schema-apply gap, and a compaction-memory
  row records optimize's derived batch bound.
- 2026-10-02: §4.4 replaces "schema/control completion" and step 3's pending
  schema-completion prerequisite with coherent capture of the manifest-resident
  contract; §11's uncertainty row retains publication/control uncertainty without
  the removed schema-installation phase. Blob behavior and serving-view
  requirements are unchanged.

- 2026-10-07: Replaced the v0.12 qualifier on §3.3's server-runtime link with the current decision; the Blob quiescence rule is unchanged.

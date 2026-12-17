---
rfc: "2026-12-15-logical-graph-fingerprints"
title: "Logical graph fingerprints"
track: maintainer
status: accepted
implementation: partial
authors:
  - aaltshuler
created: 2026-12-15
updated: 2026-12-17
discussion: https://github.com/ModernRelay/omnigraph/pull/1709
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Logical graph fingerprints

## Summary

Give the embedded Rust SDK one read that answers, “What are the logical
contents of this graph at this commit?” Two independently loaded graphs
with the same schema, entity IDs, values and directed edges should produce
the same fingerprint. A caller can compare them even when their commit IDs
and storage layouts differ.

Compute the answer on demand. Reuse work across related snapshots when
the engine can prove what stayed the same. A fresh scan defines the answer
in every case. Ordinary writes do no fingerprint work.

Contract: keeps E1, E4, E5, E6, E7, read.sees, read.changes, read:2, read:3,
read:6 and read:11 in [the contract](../dev/contract.md). This proposal
leaves D7, D9, D18, D24 and D26 open.

## Motivation

Suppose a graph has a million people and one million `WorksAt` edges.
After a copy, one edge connects the right person to the wrong company.
The branch names, schema and every row count still match. The edge
fingerprint must change. Conversely, rewriting a file during compaction
can change every byte of that file while leaving the answer unchanged.

[Export and load](../dev/contract.md#assumptions) can reproduce one
branch's contents. Comparing exports of six related branches can decode
the same large values six times on each side. A byte comparison also
depends on the export encoding. Native diff already understands changes
within one history. Two independently loaded roots need a common definition
of equality that neither shared history nor an export file can supply.

The [benchmark digest](../../crates/omnigraph-bench/src/real_graph.rs)
deliberately omits generated entity IDs. That is useful for comparing
fixtures. An ID change here must be visible, even for two parallel edges
with the same endpoints and properties.

## User and operational behavior

An SDK caller would read each graph independently.

```rust
let source = original.fingerprint(ReadTarget::snapshot(a)).await?;
let copy = rebuilt.fingerprint(ReadTarget::snapshot(b)).await?;
```

The same method accepts a branch through `ReadTarget::branch`. Return one
complete report. Keep the identity of the read separate from its content.

| Field | Meaning |
|---|---|
| Target | Resolved graph commit and the branch identity when selected by branch. A caller keeps the report with the root it read. |
| Algorithm | The version of the entire comparison, initially `og-logical-v1`. |
| Schema digest | Accepted schema semantics, including the order used to derive entity IDs. Local allocation IDs are excluded. |
| Types | Ordered entries with kind, name, live row count and content digest, including empty types. |
| Graph digest | Commitment to the schema and the complete type inventory and contents. |

Compare the algorithm first. Different algorithms are incomparable. With
the same algorithm, matching graph digests give cryptographic evidence of
equal contents. On mismatch the type entries narrow the investigation.
Equal digests do not prove equal ancestry, future merge behavior, access
policy, history retention or the integrity of storage after the read.

For a branch set, capture the complete inventory separately. Match branches
by the intended mapping, including empty branches, and fingerprint each
pinned commit on its own root. A missing branch fails the comparison even
if its contents duplicate another branch. Recheck the inventory and heads
before using the result as a statement about current branches. A branch
deleted and recreated under the same name invalidates the earlier binding.
There is no atomic read across branches.

## Design

### Capture one view

Use the engine's [export read protection](../../crates/omnigraph/src/db/omnigraph/export.rs)
from resolution through the last Blob read. Resolve a branch once or open
the requested retained commit through the normal historical read rules.
Bind the schema, complete type inventory and table versions to that
commit. A historical read uses today's catalog to check admissibility.
It must still fingerprint the selected commit's accepted schema. Refuse
if that cannot be established, even if projecting a subset would succeed.
A later constraint change or new empty type cannot alter an old digest.
Concurrent writes can advance the branch while the result continues to
name the captured commit.

Apply the same root exclusions and contention outcome as export, including
conflicts with cleanup and another export in the same process. This is
local coordination. Cross-process protection remains subject to D7.
Release the read on completion, cancellation or error. Reject an
unavailable target before consulting cached data. An unreadable required
table, unsupported value, duplicate logical ID within a type or incomplete
read produces a typed failure and no report.

### Define equality once

Start with the compiler's [identity-free schema projection](../../crates/omnigraph-compiler/src/catalog/schema_ir.rs)
of the selected commit's accepted SchemaIR. Include interfaces, declarations,
property types, annotations, constraints and edge cardinality. Normalize
system references by their resolved roles. A user property named `id`
remains distinct from `@id`.

`SchemaShape` sorts key members by name. A rename can change that order
while preserving the tuple used to derive entity IDs. For the fingerprint
alone, replace each node and edge `@key` in the normalized shape with the
ordered tuple from [`build_catalog_from_ir`](../../crates/omnigraph-compiler/src/catalog/mod.rs)
on the same SchemaIR. Encode property names in catalog order, with the
roles `@src` and `@dst` first for edges. Never sort the tuple again or
encode local allocation IDs. Refuse an ambiguous projection. Pin the
resulting schema encoding with test vectors so a compiler serialization
change cannot silently redefine v1.

Use [native typed row equality](../../crates/omnigraph/src/changes/row_compare.rs)
as the reference. A row includes its kind, type name, logical ID, directed
source and destination for an edge, and every declared property in byte
order by name. Include generated IDs and user fields beginning with
`_row_`. Exclude physical row addresses, Lance virtual columns, physical
index state, commit metadata and local schema allocation IDs.

- Encode each value with its declared type and a presence bit. Null has no
  payload. Preserve UTF-8 bytes, integer width and sign, finite IEEE float
  bits including signed zero, and list and vector order and dimensions.
  Encode `Date` as signed days since the Unix epoch and `DateTime` as
  signed UTC milliseconds since that epoch.
- For a managed Blob encode the length and SHA-256 of the actual bytes.
  Reuse the batched [Blob reader](../dev/lance-fences.md#blob-batch-reads)
  before base64 rendering. Pass only managed rows. Null, empty and a
  missing payload have three distinct outcomes.
- An external Blob commits to its exact URI, offset and length under a
  separate tag. Never fetch it. Equal references say nothing about changes
  to the external object.

### Make the full and incremental answers identical

Use a fixed, shallow Merkle tree per type. A row's bucket depends on its
logical ID alone. Inserting the first ID in sort order cannot shift every
later row to a new bucket.

1. Use SHA-256 throughout. Prefix each tree hash with the algorithm and
   a distinct domain for schema, row, bucket, type or graph. Encode fields
   unambiguously with big-endian fixed-width numbers, unsigned 64-bit
   byte lengths for variable fields and unsigned 64-bit sequence counts.
2. Route each ID by the first 16 bits of SHA-256 of its UTF-8 bytes.
   Hash each occupied bucket's number and sorted `(ID, row digest)` pairs
   in byte order by ID. Bucket collisions retain every pair. Reject duplicate
   IDs. Spill only compact keys and digests if sorting needs scratch space.
3. Hash the kind, name, live count and ordered `(bucket number, digest)`
   entries for each type. An empty type hashes the empty sequence. Hash
   the schema digest and ordered `(kind, name, count, type digest)` entries
   for the graph. Order nodes before edges and names by UTF-8 bytes.

The version fixes these choices including domain tags and all value
encodings. Publish byte-level vectors with the first implementation before
exposing v1. Different file layouts, row order, batch sizes, thread counts
and cache state must produce identical bytes.

### V1 encoding and test vectors

A variable field is a u64 byte count followed by that many bytes. A
sequence starts with a u64 element count. All numbers use big-endian byte
order. Each hash begins with two variable UTF-8 fields, `og-logical-v1`
and its lowercase domain name. Child digests use 32 raw bytes. A type
identity is one byte (0 node, 1 edge) followed by the variable name.

| Domain | Fields in order |
|---|---|
| `schema` | One variable field with the compact UTF-8 JSON of the [logical schema shape](../../crates/omnigraph-compiler/src/catalog/schema_ir.rs), in declaration order of the Rust struct fields |
| `row` | Type identity, variable ID, for edges variable source and destination IDs, then a sequence of properties |
| `bucket` | u16 bucket number, then a sequence of variable ID and row digest pairs |
| `type` | Type identity, u64 live count, then a sequence of u16 number and bucket digest pairs |
| `graph` | Schema digest, then a sequence of type identity, u64 live count and type digest triples |

Each property starts with its variable name, its variable compact
`PropType` JSON and a presence byte. Zero ends the field. One introduces
the payload. Booleans use one byte (0 or 1), strings use a variable field,
and numbers and dates use the widths above. A vector is a sequence of
finite binary32 values. Each list element has its own presence byte and
uses the declared element type. Blob tag 0 precedes a u64 length and
the raw SHA-256 of managed bytes. Tag 1 precedes a variable URI, a u64
offset and an optional u64 length with its own presence byte.

For `node A { n: I32 }`, the schema field contains these bytes without
a trailing newline.

```json
{"interfaces":[],"nodes":[{"name":"A","annotations":[],"implements":[],"properties":[{"name":"n","prop_type":{"scalar":"I32","nullable":false,"list":false,"enum_values":null},"annotations":[],"property_constraints":[],"embed_source":null,"declared_directly":true,"satisfies_interface_properties":[]}],"constraints":[]}],"edges":[]}
```

For the single node with ID `a` and `n = -42`, the row payload following
the two domain fields is shown in hex. Line breaks separate fields.

```text
00 0000000000000001 41
0000000000000001 61
0000000000000001
0000000000000001 6e
0000000000000041 7b227363616c6172223a22493332222c226e756c6c61626c65223a66616c73652c226c697374223a66616c73652c22656e756d5f76616c756573223a6e756c6c7d
01 ffffffd6
```

| Value | SHA-256 in hex |
|---|---|
| Schema | `739ce50f83e2087ee5b214c409daa400aac6d99f21836413a8af5ccfe899c551` |
| Graph before insert | `81cb5af986ba909429ff6fdf19af4d9c428fa061c04a0e98220762b4554a125f` |
| Row | `da9a01fe4a7d3747e385684aeed6477bfbc9782079f4f5d750f0a78a611a7a8a` |
| Bucket `ca97` | `0fe739cdb6a5fa2f0b7f654a9690ddb4de040a47bfad295da9e4a07a22b844b5` |
| Type after insert | `ae16c1f26c3b266eeb424545b2797c06dbb05008d8bcf4c84a00b22c379208c2` |
| Graph after insert | `c3ea5bd42857cc680036d61cc9cb4ebe55e2f95e018f50849a832da2c31f82f4` |

The [SDK tests](../../crates/omnigraph/src/db/omnigraph/fingerprint/mod.rs)
pin this example. A second [typed fixture](../../crates/omnigraph/tests/integration/export.rs)
includes two parallel edges whose IDs collide in bucket `967f`.

### Reuse only proven work

Start cold with a bounded scan of pinned Arrow batches. Retain compact
ID and digest pairs grouped by bucket, plus bucket and type digests. A
warm read can share unchanged buckets across branches. Copy a bucket only
when it changes. Never copy a source cache into a rebuilt destination.

Resolve the target independently and compute its schema digest and type
inventory from that commit. Reuse a digest only when every input to it
is proven unchanged. A constraint edit can change the schema and graph
digests even when every row digest stays the same.

Before either reuse path, require the same root lifetime, schema identity
domain, type and property identities, table incarnation and algorithm.
Compare all schema inputs to the row encoder at both commits, including
the kind, public type name, system roles and the ordered list of property
names and declared types. If any differ or the proof is incomplete, scan
the affected type. Renaming `Person` to `Human` changes every row hash
even when the table pin stays fixed and native diff reports no changes.

1. For an unchanged pin, reuse the type digest only after verifying the
   complete immutable version identity. Open the captured pin afresh.
   Verify the manifest ETag or the recorded transaction UUID, including
   on stores that omit ETags. With neither witness, scan. A contradictory
   witness fails the read. A matching name, path, row count or version
   number alone is insufficient. Check all cached pins before asking
   for ancestry. An exact hit does no lineage walk for reuse, even when
   the cache also holds an older base.
2. For changed pins, ask [native change discovery](../../crates/omnigraph/src/changes/row_identity.rs)
   for a complete difference from a cached base on that root. Use the
   engine's proof rules, including deletion state. Equal row stamps on
   sibling branches or across a merge cannot establish equality.
   Use the admitted commit's generation and the buffered parents from
   its manifest lookup, including when the handle is bound to another
   branch. Start at the requested commit even if its branch has advanced.
   Prove a candidate interval at most once per read and share that proof
   across types. Bound the walk by the generation difference.
3. Remove deleted IDs, replace changed rows and insert new IDs from the
   captured view. Check before-images against the base. Group changes
   by bucket so each affected bucket and parent is rehashed once per
   target. Use the destination's own committed data.
   Hashing the import request on both sides would miss a dropped write.
4. If the base is unavailable, coverage is incomplete, or change discovery
   would exceed its bounds, scan the affected type once. Prefer a scan
   over replaying a long history. A contradiction in authoritative input
   fails the read. Reuse is optional even when safe.

Cache entries are private derived data. Bound resident bytes, scratch
space, concurrent reads and elapsed time. Charge actual retained batches
and oversized Blobs. For each managed Blob column, set Lance's read
budget to the smaller of the selected byte count and 8 MiB, with a
one-byte minimum for empty values. Charge the larger of the payload
budget and the largest single value, plus descriptors and row IDs.

The in-memory tree charges each occupied bucket for its root and shared
overhead. Further B-tree nodes are charged across their minimum occupancy
of five entries on the pinned Rust toolchain. With every bucket occupied,
one million nodes and one million edges with 36-byte IDs cost 492,663,296
bytes in this model before snapshot metadata, within the 512 MiB budget.
The [tree test](../../crates/omnigraph/src/db/omnigraph/fingerprint/tree.rs)
pins that boundary. The byte estimate is a budget for the tree, independent
of the process's total resident memory.

Scratch files contain sensitive keys. Keep them
private and remove them on success, refusal and cancellation. Exceeding
a read limit returns a resource error.
Eviction can drop reuse at any time. A later implementation may retain
entries across restarts in private local storage outside the graph root
only if it can revalidate the root lifetime and immutable pins. Install
complete entries atomically, check their integrity and discard torn,
stale or incompatible entries. A cache never keeps a commit alive.

## Invariants

[Invariants](../dev/invariants.md) 1–4, 6–8 and 10–13 apply. The read
publishes nothing. Lance supplies pinned data and the engine owns logical
identity, schema and the graph cut. No raw writer, second history, new
storage authority, queued job or work on the write path is introduced.
Losing all acceleration state leaves the same answer available by scan.

This is an embedded read under the existing trust boundary. The report
reveals counts and content equality. Keep it and the cache as private as
the graph. This RFC adds no CLI command, HTTP or MCP route, permission,
cross-root reader, write receipt or automatic cutover decision.

## Compatibility and reversibility

A reader can compare reports across releases only when both implement the
same algorithm. Neither reader has to open the other root's format.
Unsupported formats still fail at open. Any change to equality or encoding
requires a new algorithm ID. The existing graph format, export encoding
and commit protocol remain unchanged. Removing the optimization drops
the cache. Withdrawing a published SDK method requires an API change.

## Alternatives

- **Counts or sampling.** Cheap, but a single rewired edge can pass.
- **Compare complete sorted exports.** Useful as an independent test on
  supported fixtures. Repeated work grows with every branch's full size,
  and comparing serialized bytes ties equality to the export format.
- **Record a root on every commit.** Fast subsequent reads, at the cost
  of changing every publication path and maintaining a new durable field.
  On-demand calculation trades a cold scan for unchanged write costs.
- **One flat streaming hash.** Simpler and potentially faster for unrelated
  graphs. A change near the beginning forces a full rehash. Keep this as
  a performance baseline to measure the cost of the tree.

## Evidence and tests

Follow [test ownership](../dev/test-ownership.md) and the [testing rules](../dev/testing.md).
The substrate reviewed is Lance 15.0.0. Reuse the existing fences for
[row stamps](../dev/lance-fences.md#row-version-stamps),
[Blob batches](../dev/lance-fences.md#blob-batch-reads),
[ordered walks](../dev/lance-fences.md#ordered-walks) and
[cleanup](../dev/lance-fences.md#cleanup). Relevant upstream contracts
include [table versioning](https://lance.org/format/table/versioning/),
[row lineage](https://lance.org/format/table/row_id_lineage/) and
[Blob reads](https://lance.org/guide/blob/). No new Lance capability is
required.

Compare every warm answer with a cold scan of the same commit and an
independently enumerated typed fixture. Require zero discrepancies.

- Extend the [schema apply tests](../../crates/omnigraph/tests/schema_apply.rs)
  to compare warm and cold results across every supported schema change.
  Prime a populated `Person` type and rename it to `Human`. Fingerprint
  immediately in one run and after inserting one `Human` in another.
  Use the pre-rename cache in both runs. Require the type and graph
  digests to match a fresh scan of `Human`, including untouched rows.
- In the same suite, start with `@key(alpha, zeta)`. Rename `alpha` to
  `zzzz` and `zeta` to `aaaa`. Compare with a fresh type whose key is
  `(aaaa, zzzz)`. The evolved tuple is `(zzzz, aaaa)`. Even with empty
  tables, the schema and graph digests must differ. Cover node keys and
  the scalar members of edge keys. Conversely, create the same keyed type
  at initialization on one root and add it later on another. Verify that
  different property IDs with the same tuple order and contents yield
  identical digests.
- Extend engine `integration/changes.rs` and `point_in_time.rs`. Exercise
  diverged siblings, merge commits, deletion-only changes, branch
  recreation, reclaimed commits, schema drop and re-add, cancellation and
  a moving head. After a constraint-only edit or adding an empty type,
  require new schema and graph digests at the head. The old commit must
  yield its original digest or a typed historical read refusal.
- Extend `integration/export.rs` and `maintenance.rs`. Rebuild the same
  graph in a different order. Rewire one edge, omit one update, replace
  one parallel edge's ID with a fresh ID, change one vector element and
  replace a Blob with different bytes of the same length, one fault at
  a time. Each must change the result.
  Compaction and Blob relocation must preserve it. Include parallel edges,
  empty types, null versus empty values and a forbidden external read.
- Extend `integration/changes_cost.rs` with deterministic counters. Require
  zero data payload reads for an unchanged pin eligible for reuse and zero
  external Blob fetches. Force the candidate limit and verify the scan fallback.
  Discard a corrupted cache and compare with an uncached read.

For [Acquire and Sync](../dev/workload.md#what-an-agent-does), add a
reproducible instrument to `omnigraph-bench`. Compare two independent
roots, each with one common base and five forks. Use one million nodes,
one million edges, 1 KiB per entity and 50 managed Blobs of 12 MiB each.
Use 36-byte UUIDs for both node and edge IDs. Capture the commit IDs of
all six heads once on each root before timing. Each timed call resolves
a pinned commit by ID, including historical admission and pin checks.
Change 5% of each type on each fork with a fixed seed, including deletes
and equal-count replacements. Keep the Blobs unchanged for this case.
Also run 1% and 50% churn, changed Blobs, and unrelated branches.

Measure the full tree scan per head, a sequential digest of the same
already ordered logical values, cold reuse across branches, and warm
reuse with only the base primed on each side. Include discovery, reads,
hashing and comparison. Report priming separately and in the cold total.
Use five measured runs per mode on identical hardware and storage, with
rotating order. Report median wall time, requests, payload bytes, peak
memory, scratch bytes and fallback counts.

The **10× target** is met when the median warm validation time on the 5%
workload is at most one tenth of the faster full-scan median. Report cold
and high-churn regressions alongside it. This is a benchmark goal. Never
assert timing in CI or count transfer and history verification toward a
validation speedup.

### Implementation measurements

The [instrument](../../crates/omnigraph-bench/examples/fingerprints.rs)
ran in debug mode on local storage on an Apple M5 Pro with 24 GiB of RAM
and macOS 26.5. Each pinned commit held 400 nodes and 400 edges with
36-byte UUIDs and two 12 KiB Blobs. All paired comparisons agreed.
Both reuse modes matched the full tree across five rotating repetitions.
The medians below are milliseconds for both roots, measured after the
builds finished. The full release benchmark and the 10× evaluation remain
open.

| Workload | Full tree | Flat | Cold | Warm | Priming |
|---|---:|---:|---:|---:|---:|
| 5% | 137.22 | 149.35 | 102.11 | 86.17 | 15.56 |
| 1% | 138.62 | 145.58 | 93.60 | 77.28 | 15.64 |
| 50% | 143.74 | 149.77 | 148.64 | 134.19 | 15.15 |
| Changed Blobs | 139.05 | 148.51 | 113.96 | 96.89 | 15.14 |
| Unrelated | 129.54 | 132.88 | 127.71 | 112.58 | 15.58 |

At 5%, warm reuse decoded 92% fewer bytes than the full tree. It made
more logical read calls to discover and verify changes.

| Mode | Read calls | Decoded bytes | Peak RSS in bytes |
|---|---:|---:|---:|
| Full tree | 1,034 | 11,153,336 | 64,798,720 |
| Flat | 1,606 | 11,228,856 | 71,204,864 |
| Cold | 1,132 | 2,764,436 | 68,780,032 |
| Warm | 1,094 | 905,660 | 68,829,184 |
| Priming | 54 | 1,858,776 | 62,128,128 |

No scan spilled to disk. Both reuse modes processed all 20 fork types
incrementally in each related workload. Both fell back to full scans
for all 20 in the unrelated case. Cold reuse at 50% churn took 4.90 ms
longer than a full tree scan. Warm reuse saved 9.55 ms at that churn
level before counting 15.15 ms of priming. These timings are specific
to the small fixture.

## Rollout

1. Add the SDK read to the contract's read inventory and concurrent
   operation rules alongside export when implementing the full scan.
   Ship with fixed v1 vectors and typed refusals. Mark implementation
   partial. No persisted cache is needed.
2. Add in-process reuse after differential and cost tests pass. Publish
   the benchmark results, including a missed target. Mark implementation
   complete when both paths meet the correctness and resource gates.
3. Permit optional restart reuse only after isolation, interrupted writes
   and root replacement pass the same tests. Cold reads remain available.

## Unresolved questions

None for the read contract. The benchmark informs whether reuse across
restarts earns its additional storage and invalidation cost.

## Decision log

- 2026-12-15 — Proposed one embedded read with an independent full-scan
  reference and optional incremental evaluation.
- 2026-12-15 — Preserved catalog key order in the schema digest and required
  both reuse paths to verify the schema inputs to each row hash.
- 2026-12-15 — Added the embedded read, fixed v1 vectors and bounded
  in-process reuse. The handle retains a common base and its latest result.
  A change to the accepted IR invalidates both. The read scans after 1,024
  generations or when it cannot prove a linear interval. The [user guide](../user/branching/changes.md#compare-copies-in-rust)
  lists the memory, time and concurrency limits.
- 2026-12-15 — Retained the selected commit's ancestry for incremental
  reads, deferred lineage checks until a pin changes and refined Blob and
  tree accounting. The benchmark now compares pinned commits with UUIDs.
- 2026-12-17 — Accepted the embedded read and its in-process reuse rules.
  The full scan defines equality. The release benchmark remains open,
  including the 10× goal for warm reads at 5% churn.

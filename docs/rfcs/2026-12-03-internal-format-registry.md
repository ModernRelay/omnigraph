---
rfc: "2026-12-03-internal-format-registry"
title: "Internal format registry"
track: maintainer
status: accepted
implementation: in-progress
authors:
  - aaltshuler
created: 2026-12-03
updated: 2026-12-17
discussion: "https://github.com/ModernRelay/omnigraph/pull/1673"
supersedes: ["0064"]
superseded_by: []
blocked_on: []
---

# RFC: Internal format registry

## For human readers

Omnigraph stores a graph catalog, a cluster ledger, a lock, indexes and
history. One file can contain several formats. For example, a ledger and the
graph creation request inside it each have a version number.

Today those numbers live in about forty constants in nine crates. Each format
checks its own number with its own code and its own error message. No list
names all the formats. The word "schema" has three meanings in the code, and
the word "version" has four.

This makes three problems hard to catch.

- Nobody can answer "which formats does this release read?" without a search
  of the code.
- Most formats lack a test that checks the current writer and
  verifies that a reader refuses an unsupported version before decoding
  the file's contents.
- A change to a stored type can ship without a new version number, and
  nothing fails.

This RFC specifies three changes.

1. One list of formats, in one small crate. Code and tests read it.
2. One check before decoding. It asks which versions the operation can use.
   Only the current ledger can be inspected, changed or served.
3. Tests that pin current output, refuse unsupported versions and detect changes
   to stored fields, including fields absent from a sample.

This is a breaking change. All operations require current encodings.
There is no offline conversion. Resolve unfinished work with its owning
build before changing binaries. Export data from an older graph with its
writer and load it into a fresh graph. Keep the original for its history.

## Tenets

The design rests on nine rules. Each has one example.

1. **Scope is internal formats only.** Graph content is versioned by commits,
   and cluster definitions by revisions. This RFC touches neither.
   *Example:* the registry describes how `__cluster/state.json` encodes a
   deployment. The applied schema still belongs to the user.
2. **One list, and code reads it.** Every format has one row in one crate. A
   list that nothing reads goes stale.
   *Example:* the census fails if a journey leaves an unregistered file
   `__cluster/foo.json`.
3. **Check the operation before decoding.** The registry lists the exact
   versions each operation can read and write.
   *Example:* deployment inspection and serving both require ledger v5.
4. **Identify the writer.** A specimen names the binary that
   produced the test input.
   *Example:* the current catalog writer creates a graph at stamp 20.
5. **Check both declarations and bytes.** An owner checks the stored types
   as well as examples of the writer's output.
   *Example:* a new optional field in a nested receipt changes its declaration
   even when every sample omits it.
6. **One word and one type for each meaning.** Schema, commit, revision,
   format version, dataset version and release are different things. A
   digest identifies content. A format version says how it is encoded.
   *Example:* `INTERNAL_MANIFEST_SCHEMA_VERSION` holds the storage stamp,
   the format version of the catalog.
7. **One pattern per carrier for new formats.** Each pattern tells a reader
   how to find the version.
   *Example:* new binary files start like `csr-current.bin`, with eight name
   bytes followed by a version number.
8. **Use the lifetime of the stored bytes.** Keep a reader while any
   supported operation can still encounter those bytes.
   *Example:* the next server reads the S3 lock marker after its writer exits.
9. **Keep existing locators.** A version bump preserves the place a reader
   looks for the number.
   *Example:* the lock keeps both `__cluster/lock.json` and `version` at v4.

## Summary

The leaf crate `omnigraph-formats` holds one row per internal
format. Each row identifies the version field or bytes, the operations that
can read and write each version, its lifetime and its evidence. The gate
checks a version for the requested operation before the owner decodes that
format. The owner still validates content, authority and recovery state.

This decision replaces the offline conversion policy in
[RFC 0064](0064-explicit-storage-upgrades.md). The
[versioning guide](../dev/versioning.md) describes admission and rebuild.
Shapes that people or other programs
write or read (the HTTP contract, CLI output, the two languages,
`cluster.yaml`, policy files) stay with their owners and with
[Compatibility surfaces](2026-09-14-compatibility-surfaces.md). A storage
format that needs a catalog writer of its own stays with
[Infrastructure for specialized storage formats: the catalog writer](2026-12-02-infrastructure-for-specialized-storage-formats.md)
and with its own RFC, which owns the stamp that selects it. The registry
records the decisions of those owners.

## Motivation

All counts are from `main` at `c87de9c2`.

- **No inventory.** A search of the production crates finds about forty
  constants that hold a format, protocol or layout version, in nine crates,
  most of them in `omnigraph-catalog`, the engine, the planner, the CLI and
  `omnigraph-cluster`. Five more are magic byte strings. The only lists are
  prose. The versioning guide names Lance 13.0.0 while the workspace
  pins 15.0.0. Three paragraphs give the current catalog stamp as 17,
  19 and 20.
- **Five ways to state a version.** The cluster lock uses a JSON field
  `version`. The full-text compatibility record uses `format_version`. The
  traversal index uses the bytes `OGCSRIDX` followed by a number. The schema
  archive puts the number inside its magic, `OGSC0001`. The graph catalog
  uses the key `omnigraph:internal_schema_version` in Lance metadata.
- **Two dozen refusal texts.** The message `unsupported cluster state lock
  version 4` appears in one error variant and twice more in `store.rs`.
  It gives no remedy. The saved plan reader gives both its supported
  version and instructions to regenerate the plan.
- **The check runs after the decode.** `StateLockFile::parse` decodes the
  whole file into a `deny_unknown_fields` type and then matches on `version`.
  A lock written by a later release with one new field therefore fails as a
  parse error, and the typed version refusal is never reached.
- **A version field that carries state.** The lock's `version` is 1 for a
  held lock without a lease, 2 for a released one and 3 for a leased one
  (`LOCK_VERSION`, `RELEASED_LOCK_VERSION`, `LEASED_LOCK_VERSION`). One field
  answers both "how is this encoded" and "what state is this".
- **Uneven evidence.** Changing a stamp on a fresh graph exercises
  refusal but cannot establish what a writer actually produced. Capture
  current output separately from tests that damage or restamp it.
- **Overloaded words.** "Schema" names the user's `.pg`, the catalog layout
  (`INTERNAL_MANIFEST_SCHEMA_VERSION`) and the compiled encoding
  (`SCHEMA_IR_VERSION`). "Version" names a graph commit, a Lance dataset
  version, a format version and a release.

A survey of thirteen Rust storage systems on object storage (Lance, delta-rs,
iceberg-rust, SlateDB, Neon, RisingWave, Databend, GreptimeDB, InfluxDB 3,
Materialize, Quickwit, Garage, Restate) found no inventory that spans
subsystems. Each system keeps lists per subsystem. Databend derives its refusal text
from its version table, and Materialize tests that its set of frozen catalog
snapshots equals its supported range.

Fixing the lock reader alone would leave every other format with the same
risk. A shared rule costs one crate with no runtime dependencies, one row
per format and tests like those for `openapi.json`, the frozen reference
engine and the storage test suite.

## User and operational behavior

**Operators.** A version refusal names the format, operation, version found,
supported versions and remedy. For example, an operator might see either
of these messages.

```text
Cluster lock (__cluster/lock.json) has version 4. Acquisition reads 1 to 3. Upgrade Omnigraph.
Cluster ledger has version 2. Serving requires 5. Use a compatible build or initialize a fresh cluster.
```

Existing diagnostic codes keep their meanings. A file with an unsupported
version and an unfamiliar body can change classification. For example,
status reports `unsupported_state_lock_version` for a v4 lock with an
extra field where it reports `invalid_state_lock` today. The same extra
field at a supported version still gives `invalid_state_lock`. Callers
keep their existing severity, HTTP status and exit rules. An unreadable
traversal index counts as missing derived state and leaves the graph usable.

The last phase adds `omnigraph formats`, a read-only command that lists the
running binary's formats and the versions each operation reads and writes.
It reads no graph and needs no credentials.

**Authors.** The census reports unmatched paths. Source checks report
unregistered version declarations and changes to stored types. Writer tests
show differences from the stored samples. The registry reports any version
that lacks evidence.

When changing an encoding, add the new version and its uses to the row.
Create its samples with `OMNIGRAPH_UPDATE_SPECIMENS=1`. Keep earlier samples
intact. Remove evidence only when retiring the last supported use of a
version, citing the condition that permits retirement.

## Design

### Scope and terms

A **format** is an independently versioned encoding that Omnigraph stores
for a later process. A **format version** describes how to interpret the
bytes. A commit id, revision or digest identifies content. Graph content,
user definitions and internal encodings can change independently.

A **carrier** holds the bytes. A **locator** tells the reader how to find
the version within that carrier. A stored JSON object can have a locator of
its own inside another object. A **specimen** is a fixed example produced
by a named writer.

The registry covers Omnigraph's encodings, including its metadata in
Lance and its full-text certificate under `_indices/`. The following
remain with their owners and have named exclusions in the source scan.
An internal encoding of external input still belongs to the registry when
recovery depends on its exact representation.

- Lance's own files and versions follow the
  [compatibility fences](../dev/lance-fences.md).
- People or other programs supply `cluster.yaml`, policy files, operator
  configuration and data-token claims.
- The HTTP contract, CLI output and GQ and PG languages are outward shapes.

### The registry

`omnigraph-formats` has no runtime dependencies. Each owner keeps its
stored types and gets its version numbers from the registry. A row stores
each number once. The sets a command displays are derived from these rows.

```rust
pub struct Format {
    pub id: &'static str,
    pub location: Location,
    pub locator: Locator,
    pub lifetime: Lifetime,
    pub versions: &'static [Version],
}

pub struct Version {
    pub number: u32,
    pub read_by: &'static [Purpose],
    pub written_by: &'static [Purpose],
    pub evidence: &'static [Evidence],
}
```

A location names a path under a graph, cluster or operator root, an issued
artifact such as a saved plan, or a field within a parent format. A purpose
names a use with distinct compatibility rules. Most formats need only one.
The owner selects the purpose from the operation it is performing, never
from the input bytes. Reading a claim grants no permission to write it. A writer can emit a record which another operation reads.

These examples group related uses of each format. A dash means the
operation does no such I/O. Creating an ordinary init claim, for example,
requires checking for an existing object without decoding its body.

| Format and purpose | Location and locator | Reads | Writes | Lifetime |
|---|---|---|---|---|
| `graph.catalog` ordinary open and publish | `__manifest/` schema metadata `omnigraph:internal_schema_version` | 20 | 20 | Immutable |
| `graph.schema_ir` acceptance | stored IR, `ir_version` | 5 | 5 | Immutable |
| `graph.schema_archive` | `__history/schemas/<sha256>.schema`, magic `OGSC0001` | 1 | 1 | Immutable |
| `graph.traversal_index` | `__graph_index/csr-current.bin`, magic `OGCSRIDX` then `u32` | 3 | 3 | Derived |
| `graph.fts_compat` | `_indices/<uuid>/omnigraph_fts_compat.json`, `format_version` | 1 | 1 | Derived |
| `graph.init_claim` standalone init | `__init_claim.json`, `version` | — | 1 | Rewritten |
| `graph.init_claim` prepared creation | same key and field | — | 3 | Rewritten |
| `graph.init_claim` claim matching with a validated token | same key and field | 3 | — | Rewritten |
| `cluster.lock` acquisition, takeover and release | `__cluster/lock.json`, `version` | 1, 2, 3 | 1, 2, 3 | Rewritten |
| `cluster.operations` | `__cluster/operations.json`, `version` | 1 | 1 | Rewritten |
| `cluster.deployment_bundle` | `__cluster/resources/deployment/<digest>.json`, `version` | 2 | 2 | Immutable |
| `plan.bound` | saved plan, `bound_plan_version` | 11 | 11 | Immutable |

The catalog requires 20 on every branch, including retained versions.
Manifest metadata naming an old upgrade intent or receipt is a refusal.
Every cluster ledger operation requires v5, including status, planning,
observation, deployment and recovery. Only bootstrap, admission stamps
and ordinary updates write that version. A stale ledger never supplies
an applied revision, even for an inspection. The CLI exposes no storage,
ledger, system column or credential conversion.

Multiple current numbers may have distinct meanings. A held lock, a
released marker and a lease each have their own number. A proposal and
an unattached branch also share a locator with different purposes.
These encodings are still written by this release.

### The gate

```rust
impl Format {
    pub fn admit(&'static self, purpose: Purpose, found: u32)
        -> Result<FormatVersion, Refusal>;
}
```

The gate accepts exactly the numbers whose `read_by` includes the selected
purpose. Only the registry constructs a `FormatVersion`, bound to that
format and purpose. Writers select from `written_by` for their own purpose.
A reader token never authorizes an output version. A command that uses
one snapshot for several purposes must check each purpose against the
same captured version before using the value for that purpose.

A refusal carries the format, purpose, observed number and exact supported
set. A number above or below all known versions is newer or older.
An unlisted number between them is unsupported, such as init claim v2.
A known number unavailable for this purpose is refused for that operation.
Report sparse sets explicitly. The owner maps the refusal to its typed
error and selects the remedy. Preserve a refused graph and read or
export it with the owning binary.

1. **Probe, admit, decode.** Respect the existing size and integrity checks.
   Probe and decode the same bytes or pinned dataset version. Check magic
   and any format id during the probe. A wrong format, duplicate version
   field or malformed locator cannot yield an admitted number.
   A JSON probe skips unrelated fields.
   Once the parent is admitted, probe each independently versioned child
   before decoding the child's typed body.
   Content checks still enforce required features, stamp bindings, lock
   state, policy and recovery preconditions.
2. **Keep the locator fixed.** A version bump keeps the field, magic
   convention or metadata key that earlier readers know. Moving the locator
   requires a separately specified format and migration. A lock must keep
   the same key across owners. Moving it could let two owners each create
   a lock successfully.
3. **Keep derived state optional.** An unsupported derived format cannot
   block opening a graph. The owner takes its existing fallback or reports
   the required rebuild. An incompatible full-text certificate still
   refuses search until an explicit rebuild.
4. **Limit refusal to dependent work.** A reader must refuse an unsupported
   version before any effect that relies on its contents. For example,
   serving admission acquires the lock and stamps the ledger before it
   reads the [operation record](../dev/control-plane.md#operation-record).
   An unsupported record on that first read stays untouched. Recorded
   operations fail, but healthy graphs remain queryable. An unresolved
   stamp write still requires settlement.

### Coverage

Each check reports what it actually observes. A successful journey cannot
prove that every code path ran.

- **Path census.** The existing graph and cluster journeys match objects
  under both roots to registry locations or named exclusions. Exercise
  initialization, load, branch, merge, apply and serve. Check short-lived
  objects while held. A match for a dataset directory cannot exempt an
  Omnigraph file beneath it.
- **Source scan.** A test uses `syn`, as the
  [seam guard](../../crates/omnigraph-seams/tests/failpoint_names_guard.rs)
  does. Check production constants containing `VERSION`, `PROTOCOL`,
  `FORMAT` or `MAGIC` and serialized fields named `version` or ending in
  `_version`, including Serde renames. Each has a registry owner or a
  checked exclusion with a reason, such as a physical dataset version.
  A literal assignment or comparison on a registered format field fails.
  Pin negative cases for [`PreparedGraphCreate.version`](../../crates/omnigraph/src/db/omnigraph/prepared_create.rs)
  and [`DeploymentAuthorization.version`](../../crates/omnigraph-cluster/src/deployment.rs).
  Both live inside the ledger and use bare numbers today.
- **Ownership.** Each id has exactly one owner test suite. An issued token
  and a nested format have owners even when neither creates a separate
  path. Custom codecs, macros and names outside the scan's grammar need
  explicit owner tests. The scan does not resolve arbitrary Rust code.

### Specimens and compatibility tests

Record evidence per version. A version can have several shapes and several
sources of evidence.

- **Specimen.** Keep the writer's release or commit, fixed inputs, expected
  values and output under `crates/omnigraph-formats/specimens/<id>/v<N>/`.
  Record SHA-256 hashes. The update command creates missing samples for new
  versions and refuses to overwrite an existing sample or change its hash.
- **Synthetic.** Label hand-built and restamped fixtures as such. They
  prove routing and refusal. A missing writer sample stays visible as
  an evidence gap until captured or the encoding is retired.

Each owner extends its production reader and writer tests. The registry
provides the cases. The owner supplies valid inputs and the assertions
specific to its operation.

1. **Read.** For each supported use, check the decoded value and the
   permitted effect. Include all current states of a shared locator.
2. **Write.** Check every output version against its fixed bytes. Control
   clocks and generated ids in the fixture. Where the bytes still vary,
   name the varying parts and compare the remaining structure and values.
   Decoding both outputs with the same reader can hide a dropped field.
3. **Refuse.** Call the production reader with a well-formed locator
   naming a version above the highest known number and a body the
   current decoder would reject. Keep unrelated integrity checks valid.
   Require the reader's typed version refusal before any body error or
   dependent write. Assert which independent operations remain available.
   Also test gaps, known versions excluded for the purpose and corrupt
   bodies at supported versions. For derived formats assert the documented
   fallback.
4. **Check declarations.** For stored JSON, pin the fields, variants, types
   and Serde attributes of the root and its nested types in a checked-in
   inventory. Regenerate it in CI with the source scan, following references
   across crates. Require an explicit binding or a codec test wherever
   the scan cannot follow a type, including JSON stored in a string.
   For example, bind `CapturedDeployment.config_semantics` to
   [`RawClusterConfig`](../../crates/omnigraph-cluster/src/types.rs).
   [Deployment recovery](../../crates/omnigraph-cluster/src/deployment/execution.rs)
   decodes that string and checks its exact re-encoding even though
   `cluster.yaml` itself is outside the registry.
   Fail on a difference and name each affected format. Changing its
   stored shape requires a version bump.
   A source-only change needs evidence that the encoding stays the same.

Two negative cases distinguish these checks from a round trip.

- Extend [`lock_wire_is_strict_and_versioned`](../../crates/omnigraph-cluster/src/state_lock.rs)
  with a v4 lock that also has an extra field. Changing only the number
  already produces `LockVersion(4)` today. With the extra field the same
  reader gives `LockParse`. The new test must demand `LockVersion(4)` for
  both and retain the unknown-field refusal at v1.
- In a test of the scan, add an optional field to
  [`GraphCommit`](../../crates/omnigraph-catalog/src/commit_graph.rs) that
  every specimen omits. The ledger check must fail even if the bytes match.
  [A committed schema receipt](../../crates/omnigraph/src/db/omnigraph/schema_apply/settlement.rs)
  contains this type. Today an unknown field there can disappear when
  [admission rewrites the ledger](../../crates/omnigraph-cluster/src/admission/stamps.rs).
  Serde's `deny_unknown_fields` only covers the annotated type. For an
  encoding change, exercise the previous reader with the new field
  present. It must refuse before rewriting or preserve the field through
  a supported rewrite. An older reader that would discard it needs a
  version fence on the enclosing object it checks.

### Lifetime

The lifetime determines when a version can be retired. Count every
supported use of the bytes, including historical reads, forks
and recovery.

| Lifetime | How long the bytes can survive | Retirement condition |
|---|---|---|
| `Process` | Only while the writer runs | No supported process can still supply them |
| `Rewritten` | Until replacement or explicit settlement, including across restarts | No supported operation can encounter them |
| `Immutable` | Until reclamation | No supported retained object needs them |
| `Derived` | Until rebuild | The owner can safely handle refusal as missing or incompatible state |

Catalog versions are immutable. A fork of a historical snapshot must
check that snapshot's own stamp. Advancing the live branch cannot
authorize an incompatible retained object.

The [S3 lock](../../crates/omnigraph-cluster/src/state_lock.rs) illustrates
`Rewritten`. Clean release leaves a v2 marker. A crash can leave a v3
lease or a held v1 lock. A successor must recognize the previous state
before applying the existing release, takeover or refusal rule. Preserve
the conditional replacement at the same key. Test restart after release
and after a crash.

A [prepared init claim](../../crates/omnigraph/src/db/omnigraph/prepared_create.rs)
can survive a restart. Settlement first validates the prepared token.
Only the current v3 claim carrying a nonempty attempt id and the exact
token digest, root and genesis commit can authorize cleanup. Even a v2
claim with an otherwise matching token must remain untouched.

Group new records that share a lifetime. The ledger contains an admission
stamp, an outstanding deployment, finished results and the applied revision.
Changing their atomic replacement requires its own RFC under
[Server state transitions and recovery](2026-11-29-server-state-transitions-and-recovery.md).

### Carrier patterns

These defaults apply to new formats. An existing format may adopt compatible
parts at its next version while retaining its locator. In particular,
`__cluster/lock.json` keeps `version` even when a future layout adds an
explicit lock state. The schema archive can continue encoding its version
in its magic.

- **JSON object.** Use `format_version` for the number and a separate field
  for state. Each new independently versioned JSON object carries its row id
  in `format`, so a misplaced object can be identified before decoding.
  Readers accept any field order.
- **Binary file.** Use eight bytes of magic, a little-endian `u32` format
  version, a little-endian `u64` header length, a JSON header and the
  payload, as in `csr-current.bin`.
- **Lance dataset.** Identify the exact metadata map and key. The graph
  catalog uses schema metadata.

For a digest-addressed object verify the digest over the original stored
bytes before decoding. Re-encoding a value cannot establish that identity.

### Names

| Meaning | Term | Type |
|---|---|---|
| The user's `.pg` | schema | |
| Format version of `graph.catalog` | storage stamp | `FormatVersion` |
| Format version of a compiled schema | IR format version | `FormatVersion` |
| A point in a graph's history | commit | `CommitId` |
| A point in a cluster's definitions | revision | `Revision` |
| A Lance dataset's physical version | dataset version | `DatasetVersion` |
| A build of Omnigraph | release | |

The [versioning guide](../dev/versioning.md) already uses "storage stamp".
Row ids and new code use these terms from phase 1. Existing identifiers
take them when their file is next changed. The vocabulary guard records
pending renames. Stored locators such as `omnigraph:internal_schema_version`
and `version` remain fixed. Changing `internal_schema_version` in CLI output
or the HTTP API requires its own contract decision.

## Invariants

```text
Contract: changes Boundary, Versions and maintain:2. Keeps branch:1.
```

The [storage matrix](../dev/versioning.md#storage-upgrade-support-matrix)
now has one catalog stamp. No older stamp can supply a live or historical
snapshot. This changes reader support and removes the maintenance routes
that converted old inputs. A format number cannot identify the writer's
release, so [G16](../dev/contract.md#gaps) remains open.

- **Respect the substrate (1).** Lance owns its file formats. Omnigraph
  checks the encodings it owns, including values stored in Lance metadata.
- **Crash convergence (5).** Admission and settlement retain their existing
  authority checks and stable object keys across releases.
- **Physical acceleration is derived state (7).** A `Derived` row cannot
  block an open.
- **Integrity failures are loud (8).** An unsupported version gets a
  typed refusal before its owner interprets the body.
- **One source of truth (12).** Moving the constants into the registry
  avoids maintaining parallel truth, a deny-list item. Documentation
  tables are generated from it or link to it.
- **Evidence matches the boundary (13).** The owner keeps its crash,
  recovery and rebuild tests alongside compatibility and refusal tests.

Mixed releases (`D23`), a stored-state verification command (`D24`) and
error code stability across releases (`D26`) remain open. Listing the
binary's capabilities does not check any stored object.

## Compatibility and reversibility

Phase 2 drops historical readers and their offline converters. It also
retires adjacent credential binding import, old rename journals and
lifecycle migration. New binding records use v2 and omit the legacy digest.
Preserve old files. Complete outstanding operations with the originating
release. Rebuild graphs into a new root. Only a backup can restore the old
root with its history. No command upgrades in place or downgrades data.

Current lock numbers continue to represent three distinct protocol states.
Changing that locator would break exclusive ownership. Mixed binaries
remain unsupported. Refusing a stored object must leave it intact.

## Alternatives

**Do nothing.** The catalog stays well guarded and the other formats keep
drifting apart. Each new format invents its own check, and the question of
which formats a release reads stays a code search.

**A documented inventory.** A table in `docs/dev/` costs least. The
versioning guide already disagrees with the code on the Lance version
and the current stamp. Generating the table from the registry avoids
updating two sources by hand.

**One set of readable versions per format.** This would let a standalone
claim authorize prepared creation cleanup and a proposal pass as an
unattached branch. Check the purpose independently of the version.

**Protocol Buffers checked by `buf breaking`.** It would give field numbers
in place of names, one directory of schema files and a ready check. Rejected
as a migration for three reasons. Readers can skip unknown fields
([proto3 guide](https://protobuf.dev/programming-guides/proto3/#unknowns)),
so the version gate is still needed.
Serialized bytes are not stable across builds
([proto best practices](https://protobuf.dev/best-practices/dos-donts/)),
which conflicts with objects named by digest. Finally the check cannot
verify meaning. Materialize runs it and excludes its own persisted state schema
([`buf.yaml`](https://github.com/MaterializeInc/materialize/blob/c4c58b852a244aaa6fe02b6cee964e221c7dac6f/src/buf.yaml)).
A new binary metadata format may still choose protobuf, with that check.

**One envelope around every stored object.** None of the thirteen systems
does this. Each pairs a self-describing carrier for metadata with a binary
layout behind a magic for bulk files. One pattern per carrier keeps that.

**Control files as rows of a Lance dataset.** It would give one carrier and
Lance's own versioning. Rejected here: a lock and a lease depend on
conditional writes of single objects, and no test shows a dataset serves
them.

**A shape hash from a schema render.** Databend pins stored structs with a
compile-time hash
([`frozen_api`](https://github.com/databendlabs/databend/blob/fb5b7e66dfd75b20017913032f6153a396ae7f53/src/common/frozen_api/src/lib.rs#L15-L104)),
and [Compatibility surfaces](2026-09-14-compatibility-surfaces.md) proposes
one hash per unit for outward shapes. Fixed samples alone miss optional
fields. The proposed declaration check shows reviewers the changed fields
directly and can share the source scan. The trade-off is that a Rust
refactor can trigger review even when the encoding stays the same.
Neither approach detects every change in meaning or custom serialization,
so the production reader and writer tests remain necessary.

**A versioning crate** (`revision`, `native_model`, `obake`, `versionize`).
Each brings its own encoding or converts old data while reading. The current-only policy rules out
automatic conversion.

**Named feature flags in place of numbers.** Lance and Delta use them where
capabilities vary independently and old and new builds run together. The
schema IR already carries a feature set for that reason. Elsewhere one
number suffices while every process upgrades together.

## Evidence and tests

Extend the existing owners. Each of these checks must pass before the
corresponding phase is complete.

- **Registry.** Require unique ids and version numbers within each id,
  a declared use for each number and exactly one owner per id. Check
  the [source scan and census](#coverage) against their named exclusions.
  Compare the evidence inventory with the declared versions in both
  directions and verify the specimen hashes.
- **Cluster.** Extend
  [admission tests](../../crates/omnigraph-cluster/src/admission.rs) and
  [cluster tests](../../crates/omnigraph-cluster/src/tests.rs) across
  ledger operations. In the [CLI tests](../../crates/omnigraph-cli/tests/integration/cli_cluster.rs)
  verify that planning, observation and status refuse ledger v1 through v4
  and unknown future versions without returning their metadata. The ledger
  and lock must stay unchanged.
  Extend the [server boot test](../../crates/omnigraph-server/tests/operation_routes.rs)
  with a future operation record on a valid v5 cluster. Expect HTTP 200
  for a graph query, HTTP 409 for a recorded operation and identical
  record bytes after both requests.
  Extend the lock tests through acquisition, clean release, restart,
  takeover and force-unlock. Test the nested receipt in the production
  decode and admission rewrite path.
- **Catalog and engine.** Exercise actual reads and opens of a current
  graph. Refuse older and newer stamps in both open modes, including when
  the body would not decode. Reopen a serialized creation token and test
  settlement with its own current claim. A different token or a claim
  without an attempt must leave the file untouched.
- **Every owner.** Run the applicable
  [compatibility tests](#specimens-and-compatibility-tests) through the
  real operation.
  Include the unsupported v3 case in the schema IR pre-recovery tests.

The proposal changes no Lance behavior. The upstream survey collected
these references on 2026-12-03 alongside the Databend and Materialize
examples above. A second review of the survey remains open.

- Materialize [halts on state from a newer build](https://github.com/MaterializeInc/materialize/blob/c4c58b852a244aaa6fe02b6cee964e221c7dac6f/src/persist-client/src/cfg.rs#L891-L915).
- SlateDB [lost unknown fields during a manifest rewrite](https://github.com/slatedb/slatedb/issues/779).
- Delta [requires unrecognized fields to be optional](https://github.com/delta-io/delta/blob/d6b6e666208472f3adc031d96af7de9389602df0/PROTOCOL.md#L740).
- Lance has [compatibility rules for persisted protobuf files](https://github.com/lance-format/lance/blob/0b9c00475337f2eefb81a185c8afef03868a416e/protos/AGENTS.md).

## Rollout

Each phase is one pull request and is safe to stop after.

1. **Registry.** Move version constants and literal checks to registry
   references, record uses, add the source scan and generate the developer
   table. Record missing evidence explicitly. Existing behavior stays the
   same. `implementation` moves to `in-progress`.
2. **Gate.** Route version checks through the gate with a purpose at each
   reader. Retain content, feature, authority and recovery checks. Land
   the production refusal and diagnostic tests with the changed behavior.
   Retire the old readers and converters in the same breaking change.
3. **Writer evidence.** Capture current output, pin
   nested declarations, run the owner tests and add the path census.
   `implementation` moves to `partial`.
4. **Rules for new formats.** Add the carrier, lifetime and naming rules
   to the versioning guide's "Changing an axis". Test new formats against
   them and check existing locators for drift.
5. **Listing.** Add `omnigraph formats`, its user documentation and the
   agent skill update. `implementation` moves to `complete`.

## Decision log

- **2026-12-03.** Draft opened with one registry, a gate before decoding
  and byte comparisons against fixed samples. The draft deferred structural
  checks and left the ledger split to its own RFC.
- **2026-12-12.** Review established that inspection, conversion and
  serving accept different sets of versions. The draft now records uses
  per version, preserves locators and treats locks and init claims as
  durable across restarts. Nested declaration checks and incompatible
  payloads cover failures that changing a sample's version alone missed.
  Restamped fixtures are identified separately from predecessor evidence.
- **2026-12-17.** Split ledger comparison from deployment preflight and
  claim matching from settlement. Retained catalog versions keep their
  readers. Version refusals block dependent work, and the release-level
  refusal gap remains open.
- **2026-12-17.** Accepted. The JSON carrier rule now requires a format id
  for every new independently versioned object and preserves existing
  locators. Specimens live together in the registry crate so coverage can be
  checked without depending on its consumers. Owners exercise the codecs.
  Human-authored inputs and external contracts stay outside the registry.
  This resolves the three questions about format ids, specimen location
  and scope.
- **2026-12-17.** Maintainer amendment. Current encodings only. This replaces
  the guarantees of old stamp access, predecessor settlement, old ledger
  inspection and offline conversion in the original decision. RFC 0064 is
  superseded. The release retains the lock states and claim shapes it still
  emits, refuses legacy records before dependent work and preserves them.

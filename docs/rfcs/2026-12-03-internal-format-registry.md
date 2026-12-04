---
rfc: "2026-12-03-internal-format-registry"
title: "Internal format registry"
track: maintainer
status: draft
implementation: not-started
authors:
  - aaltshuler
created: 2026-12-03
updated: 2026-12-04
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Internal format registry

## For human readers

Omnigraph keeps many files of its own beside the graph data. Examples are the
graph catalog, the cluster ledger, the cluster lock, the traversal index and
the history files. Each file has a format, and each format has a version
number.

Today those numbers live in about forty constants in nine crates. Each format
checks its own number with its own code and its own error message. No list
names all the formats. The word "schema" has three meanings in the code, and
the word "version" has four.

This has three costs:

- Nobody can answer "which formats does this release read?" without a search
  of the code.
- For most formats, no test proves that a file from an older release still
  opens, or that a file from a newer release is refused by its version.
- A change to a stored type can ship without a new version number, and
  nothing fails.

This RFC adds three things:

1. One list of formats, in one small crate. Code and tests read it.
2. One function that checks a version, with one error message.
3. One stored sample file for each version that a release reads.

The first three phases change no file on disk. Later, each format moves to a
common pattern at its own next version. No file is rewritten only to make it
tidy.

## Tenets

The design rests on nine rules. Each has one example.

1. **Scope is internal formats only.** Graph content is versioned by commits,
   and cluster definitions by revisions. This RFC touches neither.
   *Example:* the encoding of `__cluster/state.json` is in scope; the schema a
   user applies is not.
2. **One list, and code reads it.** Every format has one row in one crate. A
   list that nothing reads goes stale.
   *Example:* a new file `__cluster/foo.json` without a row fails CI.
3. **One check, one message, before reading.** Only the registry compares
   format versions. A file that is too new is refused, never guessed at.
   *Example:* "cluster lock has format version 4; this binary reads 1 to 3.
   Upgrade Omnigraph."
4. **Real old files are the proof.** For each version a release reads, the
   repository keeps a file that the release of that version wrote.
   *Example:* a ledger written by release 0.17.2 opens in every later build,
   and a copy marked one version higher is refused.
5. **A changed layout trips an alarm.** A change to what a format writes,
   without a new version, fails a test.
   *Example:* a renamed field in the lock file fails until the version moves.
6. **One word and one type for each meaning.** Schema, commit, revision,
   format version, dataset version and release are different things. A
   digest says which content; a format version says how it is encoded.
   *Example:* `INTERNAL_MANIFEST_SCHEMA_VERSION` holds the storage stamp,
   which is a format version and not a schema.
7. **One pattern for each kind of file.** JSON files, binary files and Lance
   datasets each follow one pattern. Nothing wraps all three.
   *Example:* every binary file starts as `csr-current.bin` does: eight name
   bytes, then a version number.
8. **One file, one lifetime.** Bytes that are replaced together live together.
   Bytes that are written once get their own file.
   *Example:* a record that is never rewritten is not stored inside a file
   that every deployment rewrites.
9. **Change only at the next version.** A format adopts these patterns when it
   changes for another reason.
   *Example:* the lock file keeps its present shape until someone needs
   version 4.

## Summary

Omnigraph adds a leaf crate, `omnigraph-formats`, with one row for every
internal format: every encoding that an Omnigraph process writes to storage
and a later process reads back. A row names the format, where its version is
stored, the versions this binary writes and reads, how long old bytes can
exist, and the evidence that old bytes still open. Every check of a format
version goes through one gate that reads the row, runs before the file is
decoded, and produces one refusal. Each version a binary reads is backed by a
specimen: a file written by the release that made that version, checked in
and never edited afterwards.

Nothing stored changes in the first three phases: no byte, stamp, path or
public name. The graph catalog's stamp range and upgrade routes stay with
[RFC 0064](0064-explicit-storage-upgrades.md) and the
[versioning guide](../dev/versioning.md). Shapes that people or other programs
write or read (the HTTP contract, CLI output, the two languages,
`cluster.yaml`, policy files) stay with their owners and with
[Compatibility surfaces](2026-09-14-compatibility-surfaces.md). A storage
format that needs a catalog writer of its own stays with
[Infrastructure for specialized storage formats: the catalog writer](2026-12-02-infrastructure-for-specialized-storage-formats.md)
and with its own RFC, which owns the stamp that selects it. The registry
lists a format; it does not take over the decision to change it. The last
design section fixes the pattern a format follows at its next version.

## Motivation

All counts are from `main` at `c87de9c2`.

- **No inventory.** A search of the production crates finds about forty
  constants that hold a format, protocol or layout version, in nine crates,
  most of them in `omnigraph-catalog`, the engine, the planner, the CLI and
  `omnigraph-cluster`. Five more are magic byte strings. The only lists are
  prose, and prose drifts: the versioning
  guide names Lance 13.0.0 while the workspace pins 15.0.0, and names the
  current catalog stamp as 17, 19 and 20 in three paragraphs.
- **Five ways to state a version.** The cluster lock uses a JSON field
  `version`. The full-text compatibility record uses `format_version`. The
  traversal index uses the bytes `OGCSRIDX` followed by a number. The schema
  archive puts the number inside its magic, `OGSC0001`. The graph catalog
  uses the key `omnigraph:internal_schema_version` in Lance metadata.
- **Two dozen refusal texts.** `unsupported cluster state lock version 4`
  (one error variant, and the same text formatted by hand twice more in
  `store.rs`); `unsupported operation record version 2`; `unsupported bound
  plan version 12; expected 11; regenerate the saved plan`. Some name what
  the binary supports, some name what to do, and some name neither.
- **The check runs after the decode.** `StateLockFile::parse` decodes the
  whole file into a `deny_unknown_fields` type and then matches on `version`.
  A lock written by a later release with one new field therefore fails as a
  parse error, and the typed version refusal is never reached.
- **A version field that carries state.** The lock's `version` is 1 for a
  held lock, 2 for a released one and 3 for a leased one
  (`LOCK_VERSION`, `RELEASED_LOCK_VERSION`, `LEASED_LOCK_VERSION`). One field
  answers both "how is this encoded" and "what state is this".
- **Uneven evidence.** The graph catalog has a
  [support matrix](../dev/versioning.md#storage-upgrade-support-matrix) with
  genuine predecessor binaries behind every row. No other format has one.
  The cluster ledger's tests type its versions 1 to 5 by hand in `json!`.
- **Overloaded words.** "Schema" names the user's `.pg`, the catalog layout
  (`INTERNAL_MANIFEST_SCHEMA_VERSION`) and the compiled encoding
  (`SCHEMA_IR_VERSION`). "Version" names a graph commit, a Lance dataset
  version, a format version and a release.

A survey of thirteen Rust storage systems on object storage (Lance, delta-rs,
iceberg-rust, SlateDB, Neon, RisingWave, Databend, GreptimeDB, InfluxDB 3,
Materialize, Quickwit, Garage, Restate) found no inventory that spans
subsystems. Each system keeps lists per subsystem, and the lists that stayed
correct are the ones code or tests read: Databend derives its refusal text
from its version table, and Materialize tests that its set of frozen catalog
snapshots equals its supported range.

An issue is not enough because the gap is a missing rule, not a defect:
nothing today obliges an author to register a format, bump it, or keep an old
file opening. The cost is one crate with no dependencies, one row per format,
and tests in the idiom the repository already uses for `openapi.json`, the
frozen reference engine and the predecessor registry.

## User and operational behavior

**Operators.** A refusal of any internal format has one shape. It names the
format, the version found, the versions this binary reads, and the action:

```text
cluster lock (__cluster/lock.json) has format version 4; this binary reads 1 to 3. Upgrade Omnigraph.
graph catalog has format version 13; this binary reads 14 to 20. Run `omnigraph upgrade`.
```

Error codes, HTTP statuses and exit codes do not change. Message texts do,
and a file from a later release is refused by its version where it is refused
by a parse error today. A derived file, such as the traversal index, never
blocks a graph: a version the binary cannot read counts as missing derived
state.

The last phase adds `omnigraph formats`, a read-only command that prints the
registry of the running binary: each format, the versions it writes and
reads, and its action. It reads no graph and needs no credentials.

**Authors.** Three changes fail with a message that says what to do.

| Change | What fails |
|---|---|
| A new stored file or version constant with no row | The completeness tests name the path or the constant |
| A change to the bytes a format writes, at the same version | The owner's write test shows the difference from the specimen |
| A version removed from a row's `reads` while its specimen remains, or the reverse | The registry's own test |

To change a format an author adds the new version to the row, regenerates
the current specimen with `OMNIGRAPH_UPDATE_SPECIMENS=1`, and leaves every
older specimen untouched. To stop reading an old version the author removes
it from `reads` and deletes its specimen in the same change, citing the
row's retirement condition.

## Design

### Scope and terms

- **Format:** an encoding, with a version, that one Omnigraph process writes
  to storage and a later process reads back. About sixty exist.
- **Format version:** the number that says how the bytes are encoded. It says
  nothing about content: a digest, a commit id or a revision identifies
  content.
- **Carrier:** how the bytes are held: a JSON object, a binary file, or a
  Lance dataset.
- **Locator:** the bytes a reader must read to find the version: a JSON field
  name, a magic and an offset, or a metadata key.
- **Specimen:** a file in one format at one version, written by the code of
  the release in which that version was current.

Three layers stay separate. Graph content is versioned by commits. Cluster
definitions (schemas, queries, policies) are versioned by the applied
revision and by digests. Internal formats are versioned by format versions.
The registry holds only the third.

Out of scope, and allowed by name in the completeness scan:

- files inside a Lance dataset, which Lance versions; the pin and the file
  format are governed by [Lance compatibility fences](../dev/lance-fences.md);
- shapes written by people or by another program: `cluster.yaml`, policy
  files, operator configuration, data-token claims;
- outward shapes: the HTTP contract, CLI output, the GQ and PG languages.

### The registry

`omnigraph-formats` has no dependencies, so every crate can use it, including
the compiler, storage and policy crates that depend on nothing in the
workspace today. It holds data and one function, and never the stored types
themselves: those stay with their owners.

```rust
pub struct Format {
    pub id: &'static str,          // "cluster.lock"
    pub root: Root,                // Graph, Cluster, Operator, Issued
    pub path: &'static str,        // "__cluster/lock.json"
    pub carrier: Carrier,          // Json { field }, Binary { magic }, Dataset { key }
    pub writes: &'static [u32],    // versions this binary writes
    pub reads: &'static [u32],     // versions this binary reads; contains `writes`
    pub lifetime: Lifetime,        // Process, Rewritten, Immutable, Derived
    pub evidence: Evidence,        // Specimen, Predecessor(rows), Synthetic(retire)
    pub action: Action,            // UpgradeBinary, RunUpgrade, Rebuild
}
```

`writes` is a list because some formats write more than one version: the
lock writes 1, 2 or 3, the schema IR writes 2 or 5, and a publish writes back
the catalog stamp it loaded. `Root` says where the bytes live: a graph root,
a cluster root, the operator's machine, or a caller's hands (change tokens,
saved plans).

The owner of a format reads its version from the row. The constant moves to
the registry; it is not copied there. Representative rows:

| `id` | Path | Locator | Writes | Reads | Lifetime |
|---|---|---|---|---|---|
| `graph.catalog` | `__manifest/` | key `omnigraph:internal_schema_version` | 16 to 20 | 14 to 20 | rewritten |
| `graph.schema_archive` | `__history/schemas/<sha256>.schema` | magic `OGSC0001` | 1 | 1 | immutable |
| `graph.traversal_index` | `__graph_index/csr-current.bin` | magic `OGCSRIDX`, then `u32` | 3 | 3 | derived |
| `graph.fts_compat` | `_indices/<uuid>/omnigraph_fts_compat.json` | field `format_version` | 1 | 1 | derived |
| `graph.init_claim` | `__init_claim.json` | field in the prepared claim | 3 | 2, 3 | process |
| `cluster.ledger` | `__cluster/state.json` | field `version` | 5 | 5, and the versions legacy conversion accepts | rewritten |
| `cluster.lock` | `__cluster/lock.json` | field `version` | 1, 2, 3 | 1, 2, 3 | process |
| `cluster.operations` | `__cluster/operations.json` | field `version` | 1 | 1 | rewritten |
| `cluster.deployment_bundle` | `__cluster/resources/deployment/<digest>.json` | field in the bundle | 2 | 2 | immutable |
| `plan.bound` | a saved plan | field in the plan | 11 | 11 | immutable |

The table is an illustration read from `c87de9c2`; the rows in code are the
authority once phase 1 lands.

### The gate

```rust
impl Format {
    pub fn admit(&'static self, found: u32) -> Result<FormatVersion, Refusal>;
}
```

`FormatVersion` carries its format, so a version of one format cannot be
compared with a version of another or with a bare integer. Only the registry
constructs one. `Refusal` holds the row, the version found and one of three
kinds: newer than this binary reads, older than it reads, or not this format
(a wrong magic). Each crate maps `Refusal` into its own error type, so the
shared error codes do not move.

Three rules bind every reader:

1. **Probe, admit, decode.** A reader finds the version through the locator
   alone, calls `admit`, and only then decodes the rest. A JSON reader probes
   with a type that holds the version field and ignores the others; the
   strict type decodes afterwards.
2. **The locator is frozen.** Every later binary must find the version where
   the first one put it. A change to a locator is a new format with a new
   `id`, at a new path or behind a new magic.
3. **A derived format never blocks an open.** Its owner treats a refusal as
   missing derived state: it rebuilds, or reports that a rebuild is needed.
   Missing derived state may change cost and never an answer.

### Completeness

Two tests make the list complete, and both fail by naming what is missing.

- **Path census.** After a journey that initializes, loads, branches, merges,
  applies a cluster and serves it, a test walks the graph root and the
  cluster root. Every object must match the `path` of a row. One helper in
  `omnigraph-formats` does the matching; the engine's and the cluster crate's
  existing journey owners call it.
- **Source scan.** A constant in a production crate whose name contains
  `VERSION`, `PROTOCOL`, `FORMAT` or `MAGIC` is defined through the registry
  or named in a checked-in allowlist with its reason, as the vocabulary
  inventory lists its occurrences today. The scan cannot see a bare literal;
  the path census and the `FormatVersion` type cover that case.

A third test, on the registry itself, requires each `id` to appear in exactly
one owner's format tests, as `scripts/predecessors.py --self-test` requires
each predecessor row to be asked for by a test.

### Specimens

Specimens live in one directory, `crates/omnigraph-formats/specimens/<id>/v<N>/`,
with one checked-in file of SHA-256 hashes. Each row's `evidence` is one of:

- `Specimen`: files written by the format's own writer. The owner builds
  fixed values, with every field given explicitly and one value for each
  shape the format takes (a held, a released and a leased lock).
- `Predecessor`: for a Lance dataset, the genuine predecessor journeys that
  the row names in [`.github/predecessors.toml`](../../.github/predecessors.toml).
  The graph catalog keeps its existing matrix and owners.
- `Synthetic`: a file typed by hand, allowed only for a version older than
  the registry, with the condition under which the version is retired.

A macro in `omnigraph-formats` gives each owner three tests from two
functions, a decoder and an encoder:

1. **Read:** every specimen of every version in `reads` decodes to its
   expected value.
2. **Write:** the current writer's output for each fixed value equals the
   current specimen, byte for byte. A format whose writer is not
   deterministic compares decoded values, and its row says so. This is the
   alarm of tenet 5.
3. **Refuse:** the current specimen, with its version raised by one through
   the locator, is refused by `admit` as newer.

`OMNIGRAPH_UPDATE_SPECIMENS=1` rewrites specimens of versions in `writes`
only. A specimen of an older version never changes; a changed hash for such
a file is a review stop.

### Lifetime

`lifetime` says how long bytes of an old version can exist, and so which
versions a binary must read.

| Lifetime | Old bytes exist | `reads` must hold |
|---|---|---|
| `Process` | while the process that wrote them runs | the versions a supported running release writes |
| `Rewritten` | until the next write replaces the whole object | every version an upgrade may start from |
| `Immutable` | until they are reclaimed | every version still retained |
| `Derived` | until they are rebuilt | only the current version |

A new format holds bytes of one lifetime (tenet 8). An existing format that
mixes lifetimes is recorded as it is and is split only at a version it takes
for another reason. The cluster ledger is the known case: one object holds
the admission stamp, the outstanding deployment, finished deployment results
and the applied revision. Its split would change a contract that
[Server state transitions and recovery](2026-11-29-server-state-transitions-and-recovery.md)
fixes, so it needs its own RFC and is not decided here.

### Carrier patterns

A format created after this RFC, and an existing format at its next version,
follows the pattern of its carrier.

- **JSON object.** The first two fields are `format`, the row's `id`, and
  `format_version`. State is a field of its own, never a version.
- **Binary file.** Eight bytes of magic that name the format, a little-endian
  `u32` format version, a little-endian `u64` header length, a JSON header,
  then the payload. This is the layout of `csr-current.bin`. The version is
  not part of the magic.
- **Lance dataset.** One key in the dataset's metadata holds the format
  version, as the graph catalog's stamp does.

Nothing wraps all three. An object named by its digest keeps that name; the
digest covers the stored bytes and is never recomputed from a re-encoding.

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

"Storage stamp" is the name the versioning guide already gives the catalog's
format version, and it stays. Row ids and new code use these terms from
phase 1. Existing identifiers take
them when their file is next changed, and the vocabulary guard records each
pending rename. A name that is stored or public does not change here:
`omnigraph:internal_schema_version`, the `version` field of each control
file, and `internal_schema_version` in CLI output and the HTTP API move only
with a format or contract change of their own.

## Invariants

```text
Contract: keeps Boundary Versions
```

The Versions paragraph of the contract's boundary says an older release
refuses a graph a newer release wrote, before it reads anything, and never
misreads it. The gate applies that order to every internal format, and the
refuse test gives it evidence outside the graph catalog. `D24` asks for a
check an operator can run on stored state; `omnigraph formats` and the path
census move toward it without settling it. `D23` (old and new releases on one
graph) and `D26` (stable error codes) stay open and are not made harder: the
registry is where a per-format answer to `D23` would be recorded.

- **Respect the substrate (1).** Lance owns the formats inside a dataset.
  The registry names a dataset as one row and never gates a Lance file.
- **Physical acceleration is derived state (7).** A `Derived` row cannot
  block an open.
- **Integrity failures are loud (8).** No reader decodes a format it has not
  admitted, so an unknown persisted format is never reinterpreted, and the
  refusal is typed.
- **One source of truth, cheaply derived (12).** The row is the one place a
  version number lives. Owners read it; documentation tables are generated
  from it or link to it.
- **Evidence matches the boundary (13).** Specimens and the refuse test are
  the compatibility and refusal evidence an irreversible format decision
  needs, held by the crate that owns the format.

Deny-list: "maintained parallel truth" is the nearest item. The registry is
not a second copy: the constants move into it, and a hand-kept list beside
the code is what this RFC removes. No support boundary changes.

## Compatibility and reversibility

Phases 1 to 3 change no stored byte and no wire shape. Old binaries are
unaffected, and the rule that every process on a graph upgrades together
stands. The visible changes are refusal texts and the earlier refusal of a
too-new JSON file.

Reverting those phases means moving each constant back to its owner and
deleting the crate, the specimens and the tests. Nothing persisted refers to
the registry.

Two parts are costly to reverse. A locator, once a row declares it, is frozen
for the life of that format. A format that adopts a carrier pattern has made
an ordinary format change, with its own version, refusal and, where the
versioning guide requires one, its own RFC.

## Alternatives

**Do nothing.** The catalog stays well guarded and the other formats keep
drifting apart. Each new format invents its own check, and the question of
which formats a release reads stays a code search.

**A documented inventory.** A table in `docs/dev/` costs least. The
versioning guide is that table for the catalog, and it already disagrees
with the code on the Lance version and the current stamp. Rejected as the
mechanism; a table generated from the registry is kept.

**Protocol Buffers checked by `buf breaking`.** It would give field numbers
in place of names, one directory of schema files and a ready check. Rejected
as a migration for three reasons. Readers skip unknown fields
([proto3 guide](https://protobuf.dev/programming-guides/proto3/#unknowns)),
where Omnigraph's control files refuse them, so the gate is still needed.
Serialized bytes are not stable across builds
([proto best practices](https://protobuf.dev/best-practices/dos-donts/)),
which conflicts with objects named by digest. And the check sees shape, not
meaning: Materialize runs it and excludes its own persisted state schema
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
one hash per unit for outward shapes. A hash sees a field no specimen sets.
Deferred: the write test covers every carrier with no new dependency, and a
missed bump still ends in a refusal at the older binary, because control
files refuse unknown fields. If a bump is missed in practice, or if
Compatibility surfaces is accepted, internal formats reuse its hash file
instead of adding a second mechanism.

**A versioning crate** (`revision`, `native_model`, `obake`, `versionize`).
Each brings its own encoding or converts old data while reading. Omnigraph
refuses at open and converts only through `omnigraph upgrade`.

**Named feature flags in place of numbers.** Lance and Delta use them where
capabilities vary independently and old and new builds run together. The
schema IR already carries a feature set for that reason. Elsewhere one
number suffices while every process upgrades together.

## Evidence and tests

Owners, extended and not replaced:

- `omnigraph-formats`, in-source: row ids are unique, `reads` contains
  `writes`, every version in `reads` has evidence, no specimen lacks a row,
  and the specimen hashes match. The same crate holds the source scan and
  the test that each row has exactly one owner.
- Each owning crate, in-source: the read, write and refuse tests from the
  macro, beside the format's existing tests.
- The graph catalog keeps `crossversion_upgrade.rs`, `db/upgrade/tests.rs`
  and the support matrix; its row names those predecessor rows as evidence.
- Path census: the engine's integration journey for a graph root and the
  cluster crate's tests for a cluster root.
- A version older than the registry is captured by running its predecessor
  through `scripts/predecessors.py`. Where no release wrote it, the row
  marks it `Synthetic` with a retirement condition.

Acceptance thresholds, each a test: no unclaimed path in the census; no
unlisted constant in the scan; evidence for every version in `reads`; a
refuse test for every row that is not `Derived`.

No Lance behavior changes, so no Lance page is newly relied on. Surveyed
upstream, with pinned links collected on 2026-12-03 and not yet reviewed a
second time: Databend `frozen_api` (above); Materialize `buf.yaml` (above)
and its halt on state from a newer build
([`cfg.rs`](https://github.com/MaterializeInc/materialize/blob/c4c58b852a244aaa6fe02b6cee964e221c7dac6f/src/persist-client/src/cfg.rs#L891-L915));
SlateDB's loss of unknown fields when an older tool rewrites a manifest
([issue 779](https://github.com/slatedb/slatedb/issues/779)); Delta's rule
that unrecognized fields are never required
([PROTOCOL.md](https://github.com/delta-io/delta/blob/d6b6e666208472f3adc031d96af7de9389602df0/PROTOCOL.md#L740));
Lance's rule for its own protobuf files
([`protos/AGENTS.md`](https://github.com/lance-format/lance/blob/0b9c00475337f2eefb81a185c8afef03868a416e/protos/AGENTS.md)).

## Rollout

Each phase is one pull request and is safe to stop after.

1. **Registry.** The crate, a row for every format, each owner reading its
   version from its row, the source scan and its allowlist, and a format
   table generated into the developer guide. No behavior changes.
   `implementation` moves to `in-progress`.
2. **Gate.** Every reader probes, admits and decodes in that order, and every
   hand-written check and refusal text is removed. Refusal texts change.
3. **Specimens and census.** Specimens for every version in `writes`,
   captures or `Synthetic` marks for older versions in `reads`, the three
   tests per owner, and the path census. `implementation` moves to `partial`.
4. **Rules for new formats.** The carrier patterns, the lifetime rule and the
   names become requirements in the versioning guide's "Changing an axis",
   and the registry test applies them to rows added afterwards.
5. **Listing.** `omnigraph formats`, with its user documentation and the
   agent skill. `implementation` moves to `complete`.

No existing format changes in any phase. Each one adopts its carrier pattern
in the change that next bumps it.

## Unresolved questions

1. Does every JSON carrier hold a `format` id beside `format_version`, or
   only write-once objects that are copied out of their place?
2. Do specimens live in one directory in the registry crate, as proposed, or
   beside each owner?
3. Do shapes written by people or by other programs get rows now, or stay on
   the allowlist until [Compatibility surfaces](2026-09-14-compatibility-surfaces.md)
   is decided?

## Decision log

- 2026-12-03: draft opened. The registry is a crate with no dependencies and
  holds rows and the gate, never the stored types. The version check runs
  before the decode. Evidence for an old version is a file written by the
  release that made it; the alarm for an unbumped change is a byte comparison
  with the current specimen, and a schema hash is deferred. Lifetime has four
  values and decides which versions a binary reads. Existing formats change
  only at their next version, and the ledger split is left to its own RFC.

# Versioning and compatibility

**Audience:** storage, API, and release maintainers
**Authority:** current compatibility policy

Omnigraph has independent release, wire, graph-storage, recovery, and Lance
version axes. Never derive one axis from another.

| Axis | Policy | Guard |
|---|---|---|
| Release | Published workspace artifacts move in lockstep. | Workspace manifests, lockfile, generated metadata, release automation. |
| CLI ↔ server wire | Contract `1` with coordinated client and server upgrades. Exact request admission and CLI discovery/response validation. | Shared contract header, DTOs, HTTP refusal tests and OpenAPI drift tests. |
| Graph storage | Only the current stamp and schema IR. No conversion or automatic migration. | [Admission and rebuild](#storage-upgrade-support-matrix) on all branches and retained commits. |
| Lance dependency and file format | One deliberately pinned Lance family and explicit stable file version. | Lockfile, write parameters, and Lance surface guards. |

## Developing against 0.19.0

The next [release](../../changelog.d/release.json) after v0.18.1 is **v0.19.0**.
Earlier edge builds used 0.18.2 as a development version. We will skip
that patch release. Keep v0.18.1 as the base for [release notes](documentation.md#release-notes)
so the preview includes every change since the last stable tag.

When testing an integration across that boundary, check each interface
independently.

| If you maintain… | What to test |
| --- | --- |
| A client or SDK | Upgrade the CLI, server and HTTP client together. The [HTTP contract](#wire-compatibility) moves from `0.14` to `1`. Regenerate clients from [OpenAPI](../../openapi.json). Use the [validation routes](../user/mutations/load-check-and-report.md#check-a-load-without-writing) for load checks and send [stored query intent](../user/operations/server.md#invoke-a-stored-query) even without parameters. |
| CLI integration tests | Settle outstanding operations with the original CLI. For v1 credential bindings, use a [fresh operator home](../user/cli/targets.md#upgrade-from-the-old-format) and restore authentication. Keep the original home intact. |
| Importers or storage fixtures | Specify a [write mode](../user/mutations/index.md#insert-and-update-identity) on loads and checks. Exercise a fresh 0.18.1 v20 graph and rejection of a v19 graph produced by `upgrade`. Check the [storage matrix](#storage-upgrade-support-matrix) before opening a root. |
| Query tooling | Regenerate [saved plans and replay envelopes](../user/queries/explain.md#profile). Check bound plan version 12, replay version 2, semantics version 8 and explain version 9 separately. |

## Internal formats

The [generated inventory](../../crates/omnigraph-formats/README.md) lists
the versions each operation reads and writes, their locations, owners and
writer specimens. Use [`omnigraph formats`](../user/cli/reference.md#internal-formats)
to inspect the same operation list in an installed binary. A supported
version must describe a current use, including
independently versioned records nested inside an accepted object. Three lock
numbers encode the current held, released and leased states.

For a read, select the purpose from the operation. Check the size and
any digest, then probe the locator on the same bytes or pinned dataset
and call [`Format::admit`](../../crates/omnigraph-formats/src/gate.rs).
Check independently versioned children before decoding their strict bodies.
If the same snapshot serves another purpose, admit its version again.
Use `Format::select` for an output. An accepted input alone cannot authorize
a rewrite. Preserve the owner's existing feature, binding and recovery
checks, diagnostics and fallback for derived data.

Edit the [registry](../../crates/omnigraph-formats/src/lib.rs) for version
numbers. Reference its constants from the owner, preserving wire widths
and public names. The
[source scan](../../crates/omnigraph-formats/tests/integration/source_scan.rs) checks
production declarations and literal uses. Classify new sites in its
[inventory](../../crates/omnigraph-formats/tests/integration/source_scan/inventory.toml)
under a format id or a specific reason for exclusion. Custom encodings and
macros outside the scan's grammar still need tests in the owning crate.
Run `cargo test --locked -p omnigraph-formats` to check the inventory and
the generated table.

## Current storage contract

The graph catalog accepts only stamp **20**. Fresh initialization writes
the stamp, the accepted `schema_contract` and every table pin in one manifest
publication. Every publish checks its input stamp and writes 20. Open,
historical checkout, branch reads and cleanup check the same stamp. An
absent, malformed, older or newer stamp fails closed. A conversion intent
or receipt left on the manifest also prevents admission.

A schema contract carries the source, compiled IR v5 and identity v2.
The compiled features must include the current system columns,
`__id`, `__src` and `__dst`. The source and IR must agree under the same
rules used by init. Schema apply replaces the contract and the table
references together. A root schema file cannot supply missing authority.

Branch registrations, retirement and writer epochs live in the catalog.
A Lance ref alone cannot establish logical branch identity. The current
history layout uses immutable blocks, schema archives and the graph's
published history metadata. Cleanup commits its retention decision before
removing historical versions. See [writes](writes.md) and [recovery](recovery.md).

## Legacy commit area

Older releases could convert history into `__history/legacy/`. This release
has no reader or conversion route for that layout. Preserve the original
root and use its writer to resolve unfinished work.

## Recovery sidecars

There is no recovery sidecar protocol to version. Builds up to the 0.11 line
wrote recovery sidecar schema v9 under `__recovery/`; since ADR 0067 no writer
arms one and no build interprets one. A read-write open refuses a graph that
still carries a sidecar until the build that wrote it has resolved it. See
[recovery.md](recovery.md).

## Lance contract

The workspace resolves the unmodified crates.io Lance package family to
**15.0.0** and explicitly writes stable data storage version **V2_2**.
Engine adapters and compatibility boundaries are documented in
[Lance compatibility fences](lance-fences.md). A dependency bump alone
does not change the Omnigraph manifest format. Adopting a new Lance file format
or a behavior that changes persisted graph meaning does.

The substrate version and its file format do not establish reader
compatibility. Qualify changes with the pinned Lance surface guards.

Current compatibility fences are in
[Lance compatibility fences](lance-fences.md); the required upstream reading
set is in [lance.md](lance.md).

## Rebuild

Export with the originating build and load the supported data into a
fresh graph. Preserve the original root. Rebuilding one branch does not
transfer its commit history, other branches or schema identity. Consult the
[operator guide](../user/operations/upgrade.md) before switching binaries.

## Storage upgrade support matrix

| Input | Accepted by this binary | Other versions |
|---|---|---|
| Graph manifest, including a retained branch head | 20 | Refuse before recovery |
| Stored schema IR | 5 with current system columns | Refuse before decoding the contract body |
| Cluster ledger, including inspection | 5 | Refuse before using the applied state |
| Prepared graph creation claim | 3 with an attempt id and matching token | Leave the claim and root untouched |
| Operator credential bindings | 2 | Refuse the old file without importing it |
| CLI human session (OS keychain) | 3, and 2 read and saved as 3 at its next write | Refuse before reading a token; an earlier release refuses 3 |

There is no offline upgrade command. Resolve pending work with its owning
release before exporting. The [registry](../../crates/omnigraph-formats/README.md)
is authoritative for individual operations. Its numbers identify encodings,
so a current file can be read regardless of the package version that wrote it.

## Wire compatibility

The HTTP contract uses a positive integer written as a decimal string.
Compare it exactly. The next incompatible request, response or behavior
change advances `1` to `2`. Compatible additions and routine releases keep
the current number.

The HTTP boundary requires `Omnigraph-Http-Api: 1` exactly once on
protected graph and registry requests. Authentication precedes contract admission;
missing, duplicate or unsupported values return typed 400 `api_contract_mismatch`
before graph resolution or body execution. Ordinary responses carry the same
header. Public health, readiness and OpenAPI routes remain accessible without it.
MCP and OAuth metadata retain their separate standard protocols.

The CLI checks the configured server's `HEAD /healthz` before each data request,
without credentials and with a five-second discovery bound, then validates the
actual response header before consuming its body. Discovery failure means that
request was not sent; a response mismatch after dispatch leaves effects unknown.
Graph HTTP requests follow no redirects and retry nothing automatically. See the
[HTTP admission decision](../adr/2026-09-30-v012-http-admission.md) and
[operator guidance](../user/operations/server.md).

Upgrade CLI, server and integrations together. The contract is independent of
package and graph-storage versions. A match does not guarantee support for
every feature or authorize replaying a write. Clients and servers accept a
single value without negotiation or fallback. New wire changes update shared
DTOs, the contract decision, OpenAPI and transport qualification together.

The [HTTP API guide](http-api.md#compatibility-and-coverage) owns the field and
SDK-name changes. The CLI access-report protocol is 2. MCP keeps its own
protocol negotiation and tool schemas; its endpoint does not use the HTTP header.
See the [contract 1 migration note](../../changelog.d/http-contract-1.breaking.md).

Server URLs identify the service root, preserving any proxy prefix. Migrate
graph-qualified URLs to that root plus `--graph`, `default_graph` or alias `graph`;
the CLI does not infer a root by stripping path segments.

A full-text index without a compatibility certificate requires an explicit
rebuild before search; see the
[upgrade procedure](../user/operations/upgrade.md#full-text-index-upgrade).

## Registry publication status

crates.io publication is paused as of 2026-08 because access to the account
owning the historical `omnigraph-*` names is unavailable. Those registry
packages remain frozen at 0.8.0; `omnigraph-db` is reserved at 0.0.1 as a
fallback. Current binaries ship through the installer, Homebrew, Docker, and
GitHub Releases, and the TypeScript and Python SDKs ship through
npm and PyPI respectively. Do not document
`cargo install` until this status changes.

## Changing an axis

### Internal encodings

Use a separate [registry row](../../crates/omnigraph-formats/src/lib.rs)
for each independently versioned encoding, including nested records
and issued artifacts. Name the owner, the lifetime and the exact purposes
that read or write each version. Record writer evidence and test the real
reader with incompatible inputs before it interprets the body or acts on it.

A number names one meaning for good. Take one that no build has written,
a build of an unmerged branch included, and never reuse one, so a format's
numbers can have gaps. A build that combines two such changes takes another
new number.

A version bump keeps the existing path, key, version field, magic and
integer width. Preserve wire names across source renames. In particular,
every lock owner must use `__cluster/lock.json` and its `version` field,
including after release, restart and takeover. Moving a locator needs a
separately specified format and cutover.

For a **new** format, add its location, readers and retirement condition to
[new.toml](../../crates/omnigraph-formats/tests/integration/carriers/new.toml).
The [carrier checks](../../crates/omnigraph-formats/tests/integration/carriers.rs)
pin the [existing encodings](../../crates/omnigraph-formats/tests/integration/carriers/existing.toml)
and check new formats against these defaults.

- **JSON** carries the registry id in `format` and a number in
  `format_version`. Keep state separate. Read fields in any order.
- **Binary files** start with eight magic bytes, a little-endian `u32`
  version and a little-endian `u64` header length in bytes. The JSON
  header comes next, followed by the payload.
- **Lance metadata** names the exact map and key. The graph catalog uses
  the schema metadata map and `omnigraph:internal_schema_version`.

Verify digest-addressed objects against the original bytes before decoding.
Check the [stored declarations](../../crates/omnigraph-formats/tests/integration/declarations/inventory.txt)
for every affected format. Bind opaque encodings explicitly. For instance,
deployment recovery decodes `CapturedDeployment.config_semantics` as
`RawClusterConfig`. If a previous reader drops a new field on rewrite,
bump the enclosing version it checks. Show that the previous reader either
preserves the field or refuses the new version before rewriting.

A version records a current use. When replacing an encoding, remove its
reader and update the pin in the same breaking change. State which retained
objects will stop working, how to finish pending work before switching
binaries and how to rebuild. Never interpret obsolete bytes as a current
state. Review the lifetime when deciding which objects are affected.

| Lifetime | When retiring a reader leaves supported data accessible |
|---|---|
| `Process` | No supported process can still supply the bytes. |
| `Rewritten` | No supported operation can encounter the record, including after restart. |
| `Immutable` | No supported retained object depends on it. A branch can refer to an older commit. |
| `Derived` | The owner can safely fall back or require a rebuild without blocking graph open. |

In new code distinguish a stored encoding's `FormatVersion` from a graph
`CommitId`, a cluster `Revision`, a physical `DatasetVersion` and a software
release. Use *storage stamp* for the graph catalog version and *IR format
version* for the compiled schema. Reserve *schema* for the user's graph
definition.

### Graph storage

1. Write an RFC for the irreversible format decision.
2. Bump the one manifest stamp in the registry. New readers must refuse
   other encodings before decoding their bodies or attempting recovery.
3. Exercise the current writer, a refused older and future version, and a
   refused body at the current version. Check that refusal preserves the root.
4. Update the rebuild guide and release notes.

### Pins and schema contracts

1. A change to what a pin or a schema-contract row records is a manifest
   format change: it takes a stamp or contract version and the
   graph-storage checklist above.
2. Guard each new detached transaction kind with a test that reopens its
   exact detached version and verifies the transaction UUID. A logical
   version number cannot identify an alternative linear copy.
3. Never infer missing lifetime identity from aliases.

### Lance

1. Read every full page in the relevant domains from [lance.md](lance.md).
2. Review the complete upstream release/source delta.
3. Run `lance_surface_guards.rs` first, then the focused engine suites and
   canonical workspace test.
4. Update only the affected entries in
   [Lance compatibility fences](lance-fences.md).
5. Put bump evidence and historical findings in the release note or RFC that
   consumed them, not an accumulating live-doc audit ledger.

### Wire and release

Regenerate OpenAPI for wire changes. Release changes update every shipped
artifact and installer/package metadata in the same change.

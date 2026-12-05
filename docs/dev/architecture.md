# Architecture

**Audience:** contributors and maintainers
**Authority:** current system boundaries and ownership; detailed protocols live
in the linked area guides

Omnigraph is a typed property-graph engine that coordinates many Lance
datasets. Lance supplies columnar storage, per-dataset versions, branches,
transactions, and indexes. Omnigraph adds one accepted graph schema, one
graph-wide visibility boundary, graph query and mutation semantics, policy,
cluster deployment state, and public CLI/HTTP surfaces.

## System shape

```mermaid
flowchart TB
    CLI[omnigraph CLI]
    HTTP[omnigraph-server]
    MCP[omnigraph-mcp]
    CLUSTER[omnigraph-cluster]
    COMPILER[omnigraph-compiler]
    PLANNER[omnigraph-planner]
    ENGINE[omnigraph engine]
    CATALOG[omnigraph-catalog]
    CORE[omnigraph-core]
    POLICY[omnigraph-policy]
    STORAGE[omnigraph-storage]
    LANCE[Lance datasets]
    OBJECTS[local FS / S3 / Azure Blob / GCS]

    CLI --> CLUSTER
    CLI --> ENGINE
    CLI --> HTTP
    CLI --> POLICY

    HTTP --> ENGINE
    HTTP --> CLUSTER
    HTTP --> POLICY
    HTTP --> MCP
    CLUSTER --> ENGINE
    CLUSTER --> POLICY
    CLUSTER --> COMPILER

    ENGINE --> COMPILER
    ENGINE --> PLANNER
    PLANNER --> COMPILER
    ENGINE --> POLICY
    ENGINE --> STORAGE
    ENGINE --> CATALOG
    ENGINE --> CORE
    CATALOG --> CORE
    CATALOG --> STORAGE
    CATALOG --> COMPILER
    CORE --> STORAGE
    CORE --> COMPILER
    ENGINE --> LANCE
    CATALOG --> LANCE
    CORE --> LANCE

    CLUSTER --> STORAGE
    LANCE --> OBJECTS
    STORAGE --> OBJECTS
```

These are separate libraries and binaries, not one monolithic process. An
embedded caller may use the engine directly; the CLI may use an embedded store
or the HTTP API; the server hosts multiple graphs from one applied cluster
revision.

## Authority model

Three kinds of state must not be conflated:

1. **Accepted graph state.** Accepted SchemaIR owns rename-stable type,
   property, and table-incarnation identities. `__manifest` owns the graph
   branch heads, visible table versions, and graph lineage. One manifest
   publication makes a graph change visible.
2. **Lance physical state.** Each node and edge table is a Lance dataset with
   its own versions, branches, fragments, and indexes. Graph writes stage detached
   versions; a registered table's linear HEAD remains at its creation version.
3. **Derived runtime state.** Topology indexes, physical index coverage,
   caches, fragment layout, and serving projections may be rebuilt. They never
   become a second authority for graph contents.

Names and paths are diagnostic aliases. A supported rename preserves stable
identity and table history; drop/re-add creates a new lifetime even if the
alias is reused. See [invariants.md](invariants.md) and
[versioning.md](versioning.md).

## Layers and ownership

| Layer | Owns |
|---|---|
| `omnigraph-compiler` | `.pg` and `.gq` parsing, catalog, type checking, lint, migration planning, and typed IR lowering. It has no Lance dependency. |
| `omnigraph-planner` | Logical and physical plans, optimizer passes, cost estimates and explain documents; metadata enters through `PlanSource`, with no Lance dependency. |
| `omnigraph` (`omnigraph-engine`) | The public facade (`Omnigraph`, `Snapshot`), the graph coordinator, query and mutation execution, the table store, graph topology, validation, and recovery. |
| `omnigraph-catalog` | `__manifest` publication (multi-dataset publication), graph branch registrations and lineage, retention, and `commit_graph`. |
| `omnigraph-core` | `OmniError`, Lance dataset access and instrumentation, native Lance branch ref control (`branch_control`), and dataset addressing. |
| `omnigraph-storage` | Control-object storage adapters. The cluster uses them for state, locks and immutable resources on its supported backends. |
| Lance | Dataset files, transactions, versions, native refs, secondary indexes, compaction, and version cleanup. |
| `omnigraph-policy` | Cedar compilation and the engine-facing action/scope/actor gate. |
| `omnigraph-cluster` | Desired configuration, deployment ledger, plan/apply, exact recovery, and immutable serving snapshots. |
| `omnigraph-api-types` | Shared HTTP contract identifiers, operation inventory and wire DTOs used by server and CLI. |
| `omnigraph-cli` | Operator commands, target and credential selection, embedded or HTTP dispatch, and output. |
| `omnigraph-skill` | The `skills/omnigraph` agent skill, embedded byte for byte by its build script; the package root is `skills/`, so the skill tree stays its one copy. `omnigraph skill export` writes it. |
| `omnigraph-mcp` | MCP SDK integration, boot settings, tool and resource catalog, argument decoding, result formatting and response deadlines. The server supplies execution through its adapter. |
| `omnigraph-server` | HTTP authentication, read authorization, admission control, routing, OpenAPI, multi-graph serving and live deployment activation. |
| `omnigraph-azure-admission` | Azure deployment wrapper that admits one mutation-capable process (a server or a job) through the root-derived Blob lease. It is not a storage backend. |
| `omnigraph-gqt-core` | GQT format, embedded and served execution, and expectation checks shared by the GQT runner and benchmark harness. It has no build script or test-only engine dependency. |
| `omnigraph-reference-engine` | Engine v1, frozen (`publish = false`, hash-pinned by its `tests/frozen.rs`): the reference executor a GQT step's `--- expect same as v1` compares engine v2 against. Its input is the pinned `omnigraph_compiler::ir::untyped` read IR, produced by one-way erasure only at the test reference door. It depends only on `omnigraph-compiler`, `omnigraph-core`, `omnigraph-catalog` and third-party crates; `omnigraph-gqt` is the only crate that may depend on it (`forbidden_apis.rs` guards both), and no production door reaches it. |
| `omnigraph-seams` | The one seam type for test-time behavior substitution: a named slot a test fills and the engine, core, catalog and cluster consult. |
| `omnigraph-gqt`, `omnigraph-gqt-served` | The `.gqt` logic-test corpus and its runner, one named test per case, and the same corpus run against an in-process `omnigraph-server`. |
| `omnigraph-dst` | Deterministic simulation testing. |
| `omnigraph-bench` | Declarative benchmark planning and execution. |
| `tools/omnigraph-vocabulary-guard` | The audit tool CI's `Graph Vocabulary Guard` job runs. |

The server mounts MCP at `/mcp` on its HTTP listener. Both transports share
authentication, admission, handlers and execution ownership. The MCP adapter
preserves the server's error codes and effect dispositions. See [OIDC resource
identity and MCP](control-plane.md#oidc-resource-identity-and-mcp).

**CLI invocation.** The [binary](../../crates/omnigraph-cli/src/main.rs) owns
the runtime, diagnostic hooks and process exit. The [parser](../../crates/omnigraph-cli/src/invocation.rs)
checks arguments and their provenance before reading configuration or inputs.
The [application](../../crates/omnigraph-cli/src/app.rs) owns dispatch, admission
and write-outcome evidence. It supplies the handlers' input and output streams.
An already reported result carries its exit status, while an unrendered error
returns to the application. Each handler flushes its nonzero report once.
A failure renderer flushes only the stream carrying that failure.
A delivery failure must preserve existing write evidence and never trigger a
second response or execution. Help, version and argument refusals retain their
statuses on a closed stream. Nonzero exits can shut down without waiting for
background blocking work.

**CLI routing and credentials.** [InvocationConfig](../../crates/omnigraph-cli/src/operator.rs)
captures the operator home once and shares one lazy configuration read, including
its errors. [operator_schema](../../crates/omnigraph-cli/src/operator_schema.rs)
validates version 1 and its cross-references. [scope](../../crates/omnigraph-cli/src/scope.rs)
selects the profile or target for the command, taking explicit selectors before
defaults. Local tooling rejects irrelevant routing flags. Graph selection is
explicit or comes from the target's `default_graph`. The working directory,
command source and graph discovery have no routing authority.

[operator_routing](../../crates/omnigraph-cli/src/operator_routing.rs) fixes the
destination and auth provider. [planes](../../crates/omnigraph-cli/src/planes.rs)
checks command/backend support before credential acquisition or backend access.
Registered direct targets take `file://`. The inline `s3://` surface includes
stopped-writer deployments, direct maintenance, clone roots and the direct graph
reads and writes (`init`, `schema apply`, `load`) in `admits_inline_s3_graph`.
[credential_sources](../../crates/omnigraph-cli/src/credential_sources.rs)
acquires credentials for the fixed destination. Managed access exchanges a
control credential for a verified cluster-bound data credential before
constructing the shared served `GraphClient`. Dispatch checks credential expiry
after public discovery and before recording submission. Control and data
credentials expire independently. Expiry alone never authorizes a write replay.

[operator_transport](../../crates/omnigraph-cli/src/operator_transport.rs)
captures declared proxy and CA settings once. Control, data and identity-provider
traffic have independent routing, and direct connections ignore ambient proxies.
Version 1 permits a custom destination CA with an HTTP CONNECT proxy and refuses
it with an HTTPS proxy. For supported connections, credential sources, private
state relocation and rename recovery, see the [operator reference](../user/cli/targets.md)
and [operator RFC](../rfcs/2026-10-20-operator-connections-and-credential-providers.md).

**CLI command owners.** The [command modules](../../crates/omnigraph-cli/src/commands)
own these boundaries:

| Module | Boundary |
|---|---|
| `query` | Prepares query, mutate and alias input without I/O. Recognized statement restrictions are checked locally. Unrecognized source reaches the execution owner, including a newer server. Read errors use the captured presentation format. Mutation errors use explicit `--json`. |
| `history` | Owns optional branch selection and pagination. A page is flushed before fetching the next. Baseline capture holds the output-file lock through installation and resume-cursor delivery. Commit publication and drop share the write-outcome reporting of their mutation forms. |
| `transfer` | Checks Blob ranges and preconditions before client acquisition. The client owns load source reads and managed limits, including writable embedded open before reading a file. Blob inputs are bounded and output files open only at transfer time. Delivery failures retain write evidence. |
| `schema` | Checks cluster ownership before reading init/apply sources. Lint is offline. Schema apply uses the client's write evidence. Initialization and system-column upgrade own their outcomes. |
| `maintenance` | Owns optimize, index build/rebuild, cleanup and storage upgrade. Served optimize is recorded. Cleanup requires preview and consent before write admission. Rebuild carries its actor and branch. Offline upgrade owns its conversion and recovery. |
| `cluster`, `cluster_remote`, `control` | Direct and served deployments, stored-query inspection, policy and graph listing. Served apply flushes its ID before POST. Direct apply lets its single core call finish after a diagnostic delivery failure, then reports the original ID and root. Unconfirmed release carries both deployment and admission IDs. The cluster crate owns recovery. |
| `targets`, `managed` | Offline configuration, journaled renames, platform sessions, verified principal replacement and resource registration. Static credentials use `credentials set --stdin`. Status is noninteractive and invokes neither network nor helper. Export verifies pipe-only output before acquiring a secret. Secret custody, configuration, derived caches and operation journals have separate lifetimes. |
| `local`, `mcp`, `studio` | Version, bundled skill and embedding tools, the stdio MCP bridge and the Studio link. Skill export and embedding generation finish file work before reporting. `skill show` handles a closed pipe. |

## Principal flows

- A read resolves one branch or snapshot and keeps that immutable view for the
  full query. The compiler produces typed IR; the executor combines Lance
  scans/search with the scoped in-memory topology index. See
  [execution.md](execution.md).
- A content write captures one accepted authority view, stages exact Lance
  transactions as unreachable detached table versions, and publishes every table
  pin, accepted schema and lineage change in one manifest CAS. See [writes.md](writes.md) and
  [recovery.md](recovery.md).
- A merge compares base, source and target at graph scope. Each table either
  keeps or adopts an existing pin, or stages a detached delta. The target
  publishes the selected pins together after the required checks.
  See [per-table decisions](merge.md#per-table-decision).
- Blob cells use an engine-owned, snapshot-bound facade; callers never receive
  a raw Lance `BlobFile` or physical placement. See [blob.md](blob.md).
- Cluster apply converges definitions and graph topology into a CAS-protected
  ledger. Servers boot from an applied serving snapshot and execute live
  deployments under their existing exclusive cluster admission. See [control-plane.md](control-plane.md).

## Trust and policy boundaries

HTTP authentication resolves a bearer token to an actor; the client cannot set
that actor identity. Server handlers enforce read and transport-specific
policy. Mutating engine entry points enforce Cedar again through their `_as`
surface, so embedded and CLI-direct writers cannot bypass the graph write gate.
No-policy embedded development remains an explicit engine configuration.

Admission and authorization are different controls. `WorkloadController`
bounds served work, and the write queue orders in-process effects; neither is a
durable cross-process lock. Azure has the additional deployment admission
wrapper because mutation-capable Azure replicas must not rely on process-local
gates for single-writer ownership.

## Concurrency and support boundary

- Reads are snapshot-isolated. A read-view capture takes a shared schema
  permit (so it cannot observe a contract mid-swap) and no branch or table
  gate, so it does not wait for writers on other handles. It does wait for
  an exclusive pass on any handle of the process (schema apply, the
  system-column upgrade, open, refresh, settle, reload, `sync_branch`,
  branch create), and, because the gate is write-preferring, from the
  moment one is queued. It takes no lock on its handle's coordinator: the
  installed state is an immutable value a read loads with one atomic
  pointer read, and a publish or refresh on that handle's bound branch does
  its storage round trips on a clone and installs the result with one
  pointer swap, refused when the installed state already supersedes it
  (`Omnigraph::install_coordinator`). A read and a write sharing one handle
  and branch (for example, the server's requests on `main`) do not wait for each other; a read that starts while a publish is in flight binds the
  installed state and sees the publish once it is installed. While the
  process holds the branch's [writer epoch](writes.md#writer-epoch) with its
  last publication there on record, a read of the handle's bound branch takes
  the installed state at or above that publication with no probe of the
  branch's head.
- Write preparation may overlap. Durable effects are ordered by the shared
  schema, branch, and sorted-table gates, then fenced again by persisted
  authority and Lance transaction identity.
- The gates prevent same-process races and deadlocks; manifest preconditions,
  Lance transactions, and accepted manifest identities provide durable correctness.
- Some maintenance and destructive-recovery classifiers intentionally retain
  a one-mutation-process support boundary. Do not infer distributed writer
  safety from an in-process mutex. [recovery.md](recovery.md) names the modes.
- Missing physical indexes or stale cache entries may change cost, never query
  meaning. Explicit reconciliation restores physical coverage.

## Storage failure boundary

`omnigraph-storage` classifies substrate evidence as `Transient`,
`Configuration`, `NotFound`, `Precondition`, `Permanent`, or `Unknown`.
The engine preserves that evidence in `OmniError::Storage(StorageFailure)`
instead of flattening Lance, `object_store`, or filesystem failures into
strings. `StorageFailure::is_transient()` is true only for positive transient
evidence; it is not permission to replay an operation. The operation that owns
the effect boundary still decides whether a retry is safe, and unknown evidence
stays unknown. [RFC 0038](../rfcs/0038-typed-storage-failures.md) records the
rationale and compatibility change.

## Storage backends

The engine can open graph datasets on local filesystems, S3-compatible storage,
Azure Blob (`az://`) and, in preview through the embedded API, Google Cloud
Storage (`gs://`). Cluster roots support
local, S3 and Azure storage. The cluster refuses `gs://` roots because its
serving lease and bootstrap handoff are unqualified there.

Azure remains a qualification preview. The managed-identity smoke test covers a
narrower case than the pending adversarial live-Azure matrix. Start a
mutation-capable Azure server through `omnigraph-azure-admission`. Direct server
boot is for read-only qualification and tests.

Upstream behavior must be checked against the full matching Lance pages in
[lance.md](lance.md) before changing a substrate-facing contract.

## Index facts in read planning

The engine gathers effective index metadata from each query table at its pinned
version, including correlated inner reads. `PlanSource` exposes one fact per
index name and keyed column. Coverage unions same-name segments and intersects
current fragments; missing bitmaps remain unknown. The planner prices Expand
as fully indexed only when every required endpoint has complete usable BTREE
coverage across its candidates. See the [index-facts decision](../rfcs/2026-10-08-index-facts-as-planner-input.md).

Saved Expand inputs carry coverage provenance. Fresh plans use pinned facts;
accepted older plans with no provenance default to the legacy runtime probe.
Execution still adjusts for frontier size and warm CSR state. Explain statistics
are diagnostics and do not select the replay path. Root scans finalize their access through the same Lance read builder used by
execution. Static scans record a Boolean index query and residual or disable
indexing. A filtered scan whose table has no fact that could narrow it (no
index, or only indexes covering no current fragment, such as an untrained
full-text segment) records sequential access without building that read. Dynamic and dependent reads keep their explicit runtime paths.
Single String key equality can gain a canonical identity predicate before
finalization; historical IDs prevent broader key narrowing.

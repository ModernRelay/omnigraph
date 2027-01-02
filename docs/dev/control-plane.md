# Cluster control plane

The cluster control plane turns a local declarative bundle into a durable applied revision that servers can consume without the source checkout. It owns graph lifecycle, accepted schemas, stored queries, Cedar bundles, embedding-provider bindings, and external-Blob ingress policy. It does not execute row queries or mutations.

## Authority model

Server telemetry is separate from deployment authority. The optional OTLP
subscriber exports an explicit span allowlist with W3C request context; it
does not export arbitrary dependency spans or protocol payloads. Owned reads
and writes carry child spans through their existing process-owned futures.
Exporter loss or shutdown does not alter native admission, publication, recovery
or clean-exit evidence. JSON logs use the same restricted dependency-target
filter as text logs. Configuration is in the
[observability guide](../user/operations/observability.md); telemetry and log-filter
unit tests own context propagation, redaction and the actual OTLP transport.

There are three distinct views:

1. **Desired configuration** — `cluster.yaml` and referenced files in an operator workspace.
2. **Applied ledger** — the durable state at the configured cluster storage root.
3. **Serving snapshot** — a validated projection of the applied ledger and content-addressed resources.

The desired bundle is input, not runtime authority. A server reads the applied revision; editing `cluster.yaml` changes nothing until apply. Server-owned apply activates
its achieved result in the same process; direct apply requires a subsequent
server start.

The CLI selects the storage root from its captured target. `--config` supplies
source only; an optional source `storage:` is an equality assertion against that
root. Relative assertions resolve against the source directory. Server capture
checks its authenticated canonical root, and the server independently validates
canonical identity under its admission. Accepting a graph creation records the
exact `graphs/<id>.<incarnation>.omni` root before the first graph write.
Recovery uses that root. The achieved revision keeps the root's name,
`<id>.<incarnation>.omni`, for serving and removal, and resolves it under the
cluster root the ledger is read from, so the ledger records no location for an
applied graph. A named branch records where it was created, and every reader
replaces that address with the opened root ([lance-fences.md](lance-fences.md#branch-bases)),
so a whole root [can move](../user/operations/move-a-root.md).
Every outstanding deployment settles only under the canonical root that
accepted it, whatever it changes: its stored input records that root, and an
outstanding create or delete records its exact graph root. Storage-owner
status can inspect a copied ledger. Reconciliation at the copy returns
`deployment_root_mismatch` with the original root, where the operator checks
the ID's current status. Declaring a removed ID again allocates a fresh root.
Embedded and server callers retain their configuration-owned cluster root selection.

## Managed CLI sessions

A profile owns API, organization and one auth provider for one identity. A managed
target references it and pins cluster identity/incarnation plus an optional data
endpoint. Whole-document structural validation precedes selected credential and
runtime capability checks. Registration consumes authenticated endpoint attestation;
refresh verifies unchanged incarnation and never synthesizes a route. This does
not qualify BYOC private routing. See the [operator reference](../user/cli/targets.md).

Pending and accepted lifecycle records remain separate from configuration
and credentials. Preserve them across removal and logout. Finish outstanding
work with the CLI that wrote the records before switching releases. The CLI
refuses older bindings and journals. It cannot import prior project records
or replay unresolved work under a new identity.

The CLI's managed HTTP adapter obtains current access before each new request,
including status polls. A rotating credential pair lives only in the OS
keychain, independently of configuration directories and graph credentials.
Profile-scoped coordination and a persisted pending marker prevent duplicate
client exchanges; the provider owns credential rotation and session authority.
The API verifies provider access and maps it to a stable principal. An uncertain
exchange never authorizes a write replay.
The retry budgets are constants of
`crates/omnigraph-cli/src/managed/auth/renewal.rs`; session lifetimes and cache
compatibility are in [managed data access](../user/cli/managed-data.md#cached-access-and-routing).

Ordinary managed deployment uses immutable `/plans` previews and scoped
`/deployments` delivery, separate from cloud lifecycle operations. The adapter
freezes a resolved source head before preview and sends a preview ID exactly
once for delivery. Polling observes the original product/native IDs and never
resubmits a write. Native execution, runtime activation and result archival
remain distinct facts; a saved result alone cannot prove an active runtime.
Cancellation targets only the initiating caller's unattempted queued delivery.

Read-only cluster member discovery uses the same selected organization and
authenticated adapter. It requires cluster `status` permission and validates the
response's cluster identity and bounded member records before rendering. The
directory reports explicit enrollment and cluster-specific control grants;
provider profile metadata is optional and applied Cedar remains the authority
for graph operations. The `cli_cluster` transport fixture owns the command's
scope, response validation and refusal tests.

## Durable layout

| Path | Role |
|---|---|
| `__cluster/state.json` | Applied resources, outstanding deployment authority, bounded results and the admission stamp |
| `__cluster/resources/` | Content-addressed queries, policies and immutable deployment bundles |
| `__cluster/recoveries/` | Retired evidence. Operation IDs cannot identify a graph. Serving and writer admission refuse pending records without reading their bodies. Plan, status and observe report their locations. |
| `__cluster/approvals/` | Preserved legacy audit artifacts; no operational approval writer |
| `__cluster/lock.json` | Persisted control lock for lifetime cluster admission |
| `__cluster/lease/<lock_id>/` | Heartbeats and the takeover claim of a leased S3 serving lock |
| `__cluster/operations.json` | The operation record: each admission scope's active operation, unresolved publications, bounded terminal results, the eviction mark and each kind's state per graph |
| `graphs/<id>.<incarnation>.omni/` | One physical root per graph creation, recorded by name in the applied revision |

All stored control objects use the shared storage adapter. Filesystem replacement and object-store PUT/CAS details stay below that boundary; higher layers deal in versioned reads, conditional writes, and normalized roots.

The engine has no ordinary graph recovery sidecar: schema, table pins and
lineage publish together in `__manifest`. The deployment ledger stores prepared schema and
graph-birth and graph-deletion authority in one outstanding record. Only the
build that wrote older recovery evidence can resolve it.

## Operation record

`__cluster/operations.json` (`omnigraph_cluster::OperationRecord`) is
separate from the deployment ledger. Each serving admission copies the ledger's
lock ID and generation into the valid operation record before serving. It
conditionally creates an empty record on confirmed absence. Every ordinary
record update checks the stamp and writes against the version it read. A
late write that wins before transfer survives in the successor's record.
A foreign, unreadable or unstamped record stays in place. Graph queries can
still serve. Recorded operations report the reason, and graph deletion skips
that record. Under the lock, `ClusterAdmission::lock_operations`
serializes the server routes, run updates and deletion settlement. Each caller
holds the gate from the initial read through the conditional write. The server
updates its live-run set under the same gate so a lookup sees a consistent
record and run state. Each write uses the version read at that transition:
acceptance, when the run starts, in the optimize run's before-publish hook
(`publishing`, with the intent nonce, the input head and the per-table
outcomes), and at the end. The record is generic over `kind`: the header
keys its active operations by admission scope and each kind's state by graph
and kind, and each record names its settlement branch; `optimize` is the
first kind. A write with no definite answer (`OperationWrite::InDoubt`) stops
the run's writes; the server's next admission or lookup reads the record
back and re-applies a run's final change, kept per operation id until a write applies it or the record settled the run another way, to the record as it then stands. A write the store or the process's storage scope refuses is a definite `Refused` outcome (503, nothing accepted), distinct from one with no answer (`InDoubt`, 500 `outcome_unknown`): a scope keeps refusing a key whose earlier request is unsettled until the server is replaced. An `accepted` or `running` operation no live run holds becomes
`interrupted`, and a `publishing` one joins at most four unresolved
operations, settled by `Omnigraph::resolve_publication` once the settlement
branch's graph head moves: one page of the branch's first-parent chain per
attempt (`OMNIGRAPH_OPERATION_RESOLUTION_WALK_LIMIT`), the page's unvisited
parent kept as the record's cursor, until the input head's child answers the
nonce or proves the run did not commit. A lost terminal write is re-issued
first. Terminal records are bounded by the deployment receipts' values; the
newest evicted id's ULID time is the eviction mark, and an id at or before it
is refused; an id dated more than `MAX_OPERATION_ID_LEAD_MS` ahead of the
server's clock is refused too, since once evicted it would set the mark for
everyone. A retained id answers before either check. A graph deletion settles the lifetime's non-terminal records in
`complete_graph_deletion`: by the history rule while the root answers, and as
`unsettled` (`graph_deleted`) once its absence is verified. The server side
is `crates/omnigraph-server/src/recorded_operations.rs`: one admission gate
per scope, taken by the handler and held by the owned operation that writes
the acceptance as its first step, and cancellation on shutdown and before a
deployment's drain of the graph.

## Deployment ledger

Fresh apply creates ledger v5 under its bootstrap lock at `state_revision` 1.
Every persisted ledger requires a positive revision, including an empty
cluster's. A successful status read reports zero only when no ledger exists.
Each new writer admission records its lock ID and advances the admission
generation by a conditional ledger replacement. Stamping preserves the deployment revision,
inputs and results. Only a definite version conflict permits another logical
stamp attempt, up to six submissions per object per admission. An unresolved
response requires read-back or recovery. When a served deployment or operation-record
request detects a replaced lock or stamp, it closes process admission before
returning, including for read-only observations. Only fresh bootstrap initializes
ledger v5. Readers check the version before decoding the ledger body. Every
other version fails with `unsupported_state_version`, including during plan,
status and observe. There is no offline converter. Deployment refuses
`state.lock: false`.

Apply manages graphs, schemas, queries, policies and provider/Blob bindings.
Runtime changes are validated before effects and activated with the achieved
revision. Retained roots, trust and storage format stay fixed. Removing a graph
from desired configuration deletes its exact managed root, including all branches,
retained history and managed Blob bytes. It does not follow external Blob
references or delete peer roots. Adoption, missing-root recreation and catalog
repair refuse. Engine open requires graph stamp 20 and schema IR 5. The server
requires HTTP contract 1.

The applied revision and every achieved base retain each graph's exact source/IR
digests and identity domain/version, captured at graph creation and
advanced by successful schema outcomes. Serving and preparation of every affected graph compare
this identity even after receipt eviction, rejecting a recreated graph with
identical schema text. Unaffected graph opens are skipped. Ordinary apply never
adopts foreign schema identity as an implicit correction.

Config capture reads each source once, preserving exact bytes by digest.
Immutable bundles and prepared engine intents are bounded before acceptance,
with ledger/result capacity reserved for completion. Bounded versioned storage
reads bind bytes and CAS token to the same GET. The ledger uses compact JSON matching
the reservation calculation. Existing digest-named objects are verified before
reuse. The [configuration reference](../user/clusters/config.md#limits) owns the
numeric input/result limits; these are encoded control-state bounds, not a
native-I/O, full manifest-history scan or RSS bound.

The original ID is `<ledger_ULID>:<sequence>:<nonce_ULID>`; the nonce exists
before exposure and full ID plus input digest identifies resubmission. Acceptance
CAS consumes the exact next sequence. One outstanding deployment records each
graph as `NotStarted`, `Started` or `Settled`; the confirmed `Started` CAS
precedes schema, graph-creation or graph-deletion invocation. Schema and birth
recovery never replay the original invocation. They record `NotStarted` as not
attempted, or persist an engine-issued settlement intent before reconciling
`Started`. Strict numeric publication at the prepared base
plus one permits a qualified occupied-version proof to establish
nonpublication: the reconciler claims `main` under its own admission, and
that claim occupies the version when nothing else took it. A neutral lineage
fence already at that version is read as the same proof. Missing evidence
remains unknown. Such proof
does not authorize adopting a foreign schema into the applied projection.

Deletion is recorded in that same outstanding record with its exact canonical
root and applied schema contract. `Started` is durable before any file removal.
Every deletion caller, including a direct storage owner, must satisfy an
installed graph policy's `read` and `schema_apply` gates before effects or recovery.
Accepted deletion cannot settle as refused or not attempted. An error leaves
it outstanding; reconciliation resumes only that root under exclusive admission,
including after its manifest is gone. Fresh deletion accepts an already-absent
root; a present root must match the applied contract before deletion starts.
After `Started`, recovery checks a readable manifest's graph lifetime rather than
its schema revision: partial removal can expose an older manifest of the same
graph. A replacement lifetime refuses, while an unreadable partial root remains
bound to its original intent.
Completion requires verified root absence before a `Deleted` outcome removes
the graph's applied resources and contract. A lost completion acknowledgement is
reconciled by original ID. There is no deletion queue, side record or retained-owner pool, and matching source text never authorizes a replacement root.

A graph-birth token binds canonical root, exact source/IR contract and genesis
identity. Reconciliation accepts only that birth, not matching text. Under
explicit prior-owner quiescence, settlement may abandon an exact owned,
unpublished empty birth and leave a successor free to create a new identity.
Graph creation records its authenticated initiator in the deployment result;
engine genesis retains its existing actorless initialization contract. Later
schema commits record the actor in their engine receipt.
Foreign, committed or advanced roots are preserved and refused. The durable
claim remains until cleanup completes; interrupted cleanup is resumable.
A later creation may reuse a bounded empty local directory tree left by cleanup,
with engine preparation still proving an empty target. Files, symlinks and cloud
markers refuse; this does not adopt existing graph contents.

Terminal results advance only the achieved resources. Partial convergence is a
valid base for a corrective successor under the same owner or after a qualified
ownership handoff. Query-only work creates no
native commit and permits existing branches; schema apply retains its main-only,
single-live-branch restriction. Older completed receipts may expire, but consumed
sequences never execute again; after eviction even acceptance of a requested
nonce is unknown. Applied result revision is distinct from server activation.

`DeploymentCaller` preserves the storage-owner trust boundary and an optional
actor label. Authenticated identity callers need current cluster
`ConfigManage` or `Deploy` and the extra grants for each proposed effect.
Schema effects and recovery also require affected graph `Read` and
`SchemaApply`. Delegation excludes recovery and cluster policy changes.
Deployment status requires current deployment authority, independently
of data access on unrelated graphs.
Original authority stays immutable; recovery records the current executor while
preserving the authored engine receipt.
[ADR: Server runtime and online deployment](../adr/2026-09-29-server-runtime-and-online-deployment.md)
records the protocol rationale.

## Concurrency

Read-only `plan`, `observe` and deployment status neither acquire writer
admission nor change the ledger. Live observations are not execution or takeover
authority. Ledger publication uses the CAS read under the current owner.

Writable cluster admission requires locking. `admission.rs` issues an opaque canonical-root/exact-lock-ID
capability only after acquiring that same lock and rechecking ledger/inventory.
Server, supported direct CLI graph writers, native controls and cleanup hold
it for their lifetime; outstanding work admits only exact-ID reconciliation.
Read-only CLI consumers instead validate canonical membership, captured ledger
CAS and accepted schema through `graph_read.rs`, without taking writer admission.
This is an observation, not a reclamation lease or a fence against later changes.
Dropping a guard or returning from writable work, including success, retains its
persisted lock unless the owner releases it explicitly as described here. A refusal before either control stamp is submitted can release the exact lock
after a completed read-only preflight. After both stamps and snapshot capture,
an ordinary settings or listener refusal before graph opens uses the checked
release of a settled, exclusively held serving admission. A bootstrap handoff
retains its claim on refusal. Recovery
of an accepted invocation retains admission even when its current preparation
refuses. Other explicit release requires qualified terminal graph and control
I/O; generic server drain does not establish that proof. A direct deployment
(`apply_direct_bundle`) runs its control and graph writes in one explicit
storage scope and, when the deployment completes converged, releases through
the same scope settlement as clean serving release; Azure, a non-converged or
outstanding result, and an uncertain scope retain admission. Clean serving release
adds an explicit storage scope covering native and Lance writes, described below.
Other operator transfer requires stopped prior processes and accepted-I/O quiescence,
then exact-ID unlock with all admissions and other unlocks excluded until it
finishes. The backend has no conditional-delete guarantee; this is not a
distributed fencing lock. Older/raw/embedded writers outside the participating
doors remain operator-excluded across outstanding work and recovery. No tags or
additional retention store protect deployment evidence, and the executor never
runs cleanup.

Fresh S3 initialization has one narrower exception to exact-ID unlock:
`bootstrap_serving` executes only the initial cluster-scoped policy deployment
under a private retained bootstrap lock. It opens no graphs and returns a strict
16 KiB maximum receipt bound to the exact root, input, native ledger/result,
state CAS and original lock version. Native authority, graph or recovery
residue refuses initialization; unrelated opaque metadata grants no authority.
`claim_bootstrap_serving` validates those bindings and conditionally replaces
that same lock version with a new process-owned serving lock before capturing
the empty serving snapshot. It never deletes the lock or adopts an earlier
claim after an uncertain acknowledgement. Errors, cancellation and lost
responses retain exclusion. Already-issued bootstrap state updates use spent
CAS predecessors; immutable payload retries cannot alter achieved input. This
is only fresh zero-graph bootstrap, not native-I/O settlement or expiry-based
takeover. Later serving owners use clean release rather than replaying the
bootstrap receipt. The S3 lock key remains continuously present across normal
release and acquisition, so an older bootstrap create cannot recreate its owner.

Clean native shutdown closes logical admission, drains its existing operation
owners, then closes and drains an explicit `StorageIoScope` shared by control
adapters and graph Lance sessions. The wrappers count actual mutating requests
and multipart lifetimes. Physical settlement depends on the operation and the
key it names. The wrapper recognizes Lance 13's fresh `data/*.lance` files,
their `data/<file-key>/*.blob` sidecars, `_transactions/*.txn`,
`_deletions/*.arrow|*.bin`, flat files in `_indices/<uuid>/`, detached
`_versions/d*.manifest`, and numbered manifests created only if absent.
Late fresh files remain unreachable and a conditional create cannot replace
an existing publication. Such requests settle at the physical scope after
an error or cancellation, including multipart uploads. This does not prove
that a graph publication failed: the catalogue still owns the outcome of an
unacknowledged numbered-manifest publication. The commit handler every
dataset uses re-issues an ambiguous manifest request until the store answers
it and records whether a request was sent; the publisher marks a failure with
no request sent, or one the store refused, `Unpublished`, and only an outcome
its read-back cannot settle reaches the logical operation owner as uncertain.
Lance deletes an attempt's transaction file only when the handler calls a
missing version definitive, and only the commit's own request record may say
so: the catalog's per-commit handler answers from its probe, and a dataset's
shared handler never does. A manifest that lands late therefore finds its
transaction file on every open path; the transaction-delete hold below is the
served process's second line.

Refs, version hints, cluster control objects, unknown paths, if-match
replacements and recursive deletes remain conservative. A cancelled or
ambiguous request leaves its key unsettled even if a higher layer consumes the
error, and the scope logs its key and error. A later request to that key, or a
recursive delete over it, is refused before it is sent; other keys are
unaffected. The scope remembers at most `MAX_UNSETTLED_KEYS` (4096) keys and
past that refuses every mutation. Rename also accounts for removal of its
source. Single-attempt conditional conflicts, a delete answered "not found", and
a request the store refused before applying it (permission, authentication,
missing bucket, invalid path, unsupported operation) are settled refusals: every
request that can leave a key unsettled goes to the single-attempt client, so no
earlier copy of a refused one was sent.

A key left unsettled by a conditional request records that request's
precondition (absent, or the ETag an if-match names) and admits a request with
the same precondition: its owner's re-issue. The re-issue's success settles the
key, since the precondition fences the earlier copy. Its conflict does not: S3
answers 409, which `object_store` reports as "already exists", while another
conditional write to the key is in flight, and that write may be the earlier
copy. The storage adapter's `write_text_if_absent` and `write_text_if_match`
resolve their answers by `omnigraph_storage::conditional`, the one policy the
manifest commit handler uses too: an ambiguous answer is re-issued unchanged,
up to `CONDITIONAL_REQUEST_REISSUES` (four) times with pauses doubling from 0.2
to 1.6 seconds, and the first copy's refusal returns at once. After a conflict
that an earlier copy may explain or the last lost or refused re-issue, they
read the key back: equal bytes are this request's, a key that shows the
precondition failed settles at the scope, and a key that still satisfies it
leaves the write unresolved. Equal bytes can be read as this request's only
because every caller's `contents` names its writer: a lock id, a lease
sequence in the owner's directory, an init claim's attempt id. The prepared
graph-create claim names its apply for that reason. A state or
content-addressed object whose bytes are the effect is the same write when the
bytes match. An unscoped S3 or Azure client retries internally (its
`max_retries`, and an S3 if-match's 409), so its first conflict is read back
too and its permission or authentication error is ambiguous, where a scope's
single-attempt client makes both definite. Local filesystem puts finish before
they answer and publish last (`LocalFileSystem::new()`, fsync off), so a local
error is a refusal there. `forbidden_apis.rs`
(`mutable_key_requests_are_registered_issue_1067`) registers every
unconditional request to a reused key in the engine, core, catalog, storage,
cluster, server and Azure admission crates with why its late landing is
harmless; a new one fails the guard until it is argued or made conditional or
fresh.

An unacknowledged manifest write may land after Lance reads it back as absent
and attempts to delete its transaction file. One sticky flag therefore
refuses transaction-file deletion throughout that scope, including rename
source deletion and recursive removal. This intentionally retains other
datasets' transaction files too, bounding the accounting state. Normal data
serving can continue, while transaction cleanup can be deferred until a
replacement scope. The collector must still establish its normal
reachability, authority and age predicates before reclaiming retained files;
replacing the scope is not permission to delete them. Definite conditional
conflicts do not set the hold. A successful multipart abort does not clear a
hold from an earlier unacknowledged completion.

Scoped stores hold two clients. Reads and fresh immutable writes go to one
with Lance's own bounded transport and AIMD retries; conditional requests and
mutable keys go to one that makes a single attempt, so their owners see every
attempt. Scoped control adapters split the same way, whatever builds them: an
`s3://` root from the environment or from a captured binding (one
construction, `ObjectStorageAdapter::s3_from_builder`), a `gs://` or Azure
root, and a scoped `s3://` clone open's requests to the clone root (its reads
and its marker write). A clone's base is read through an S3 client with
`object_store`'s default retry policy (ten retries within the same 180
seconds), scoped or not. The scoped retrying client retries at most three
times, after a 5xx, 429 or 408 answer, a connection failure, or a timeout of a
safe or idempotent request; a decode or unclassified transport error is never
retried. `object_store` 0.14.2 compares the time since the first attempt with
180 seconds after each failure, before the backoff sleep: once more than 180
seconds have passed it returns the error, and otherwise it sleeps (at most 15
seconds) and sends the next attempt. A retry can therefore start after 180
seconds, and the budget bounds neither when the last attempt starts nor how
long the request takes.

For S3, the transport retry loop ends when LIST returns headers. If a
transient HTTP error interrupts the response body, the scoped control
adapter repeats the `exists` check once. It starts with HEAD because LIST
excludes the exact key. Each request keeps its own transport budget.
A refusal, malformed listing or second interruption returns an error.
Only a missing key followed by a complete empty listing proves absence.
The check never replays bootstrap or a lock write.

Local Lance uses its object-store file provider so direct file writes cannot
bypass the scope. Embedded defaults and Azure serving clients are unchanged; the
automatic scoped shutdown path applies only to local and S3 roots.

Once graph opens start, final release requires unique admission, successful
startup and no unsettled key. Original adapters remain permanently closed; a private single-attempt
client performs only exact-owner lock release under the same shutdown deadline.
S3 release CAS writes a unique version-2 released marker at the existing key;
ordinary acquisition CAS replaces it with a fresh held owner. Lost release
acknowledgement is an error, while its delayed CAS cannot affect a successor.
Local release uses awaited exact-owner deletion; automatic Azure release remains
unqualified and its prior retained-lock shutdown behavior is unchanged. Older
tools refuse the new released record. This supplies neither
distributed fencing nor generic runtime reuse.

On S3 roots a server's held lock is version 3 and carries `lease_seconds`
(`lease.rs`, `state_lock.rs`); a CLI writer or deployment holds an unleased
lock, because nothing would stop its writes when a lease fenced. Its owner
creates `__cluster/lease/<lock_id>/beat-<seq>.json` put-if-absent every third
of a lease, first before it admits work. Before each beat it reads
`__cluster/lease/<lock_id>/superseded.json` and `lock.json`, and sends the
beat only when both reads answer, no claim exists and the record still holds
its lock id; reads that get no answer are retried like an unanswered beat.
The lease's
requests go through the root outside the owner's storage scope, on a client
with the backend's retries (`ClusterStore::lease_adapter`): a failed beat
neither unsettles the scope nor stops when the scope closes for a release.
A beat already present is the owner's own earlier request and counts from
the start of that beat's first attempt, before its reads; an unanswered beat
is sent again after a quarter of a beat interval. A timer of its own fences
the owner two thirds of a lease after the start of its last acknowledged
beat. The reads before its next beat, at most a third of a lease later,
fence it on a claim or a record that no longer holds its lock id: a
takeover, a release or an exact-ID unlock. The first beat races the same
deadline counted from the send of the lock's own write, because a successor
may count silence from the moment the record is visible; when it lapses, or
the reads after beat 0 find a claim or a lost record, acquisition fails and
the server does not serve. A fence fences the
owner's storage scope (`StorageIoScope::fence`) before it is reported: every
later request is refused, the parts and cleanup of an admitted multipart
upload included, and every admitted request is cancelled, so the owner sends
nothing after the fence however long its shutdown grace lasts. Once admitted,
the owner advances its deadline in the scope for each acknowledged beat `n`
(`StorageIoScope::fence_at`) before the keeper tries to delete beat `n−2`.
The keeper waits for that delete only until the next renewal is due. A
skipped or interrupted delete can leave an older beat for clean release to
remove. The scope fences itself at its deadline. After a pause of the whole
process, admission, a multipart part and each poll of an admitted request
check the deadline before sending, whichever task resumes first, and no
beat starts at or after it. The server
then closes admission and exits 2 without releasing. A
serving acquisition that finds a version-3 lock watches the beat listing on
its own monotonic clock, and counts silence only up to the send of a listing
that found no newer beat: storage reads a listing no earlier than its send,
so an answer that stalls, or that a paused successor reads late, proves no
silence after that send. A new beat refuses it. An empty listing starts the
silence and the first beat that appears restarts it, because the owner
writes its lock before its first beat lands; an empty listing after a beat
was seen refuses, like a new beat. A lease and a half of silence
lets it make sure the claim exists (a claim already there, from any
successor, only fences an owner that is somehow still running), then
replace `lock.json` by if-match on the version it first read. That if-match
alone decides the next owner: of two successors, or of a successor and the
owner's clean release (if-match on the version it read), exactly one
applies. A successor that stops between its claim and its if-match leaves
`lock.json` unchanged, so the next start takes it over the same way. The
takeover leaves the old lease directory, claim included: an owner whose
clock stopped, as in a suspended VM, resumes with its timer still ahead, and
the claim, or the replaced record, stops it at its next beat. A clean release stops
beating, deletes the lease directory, then releases as above. The lease
coordinates liveness only; requests a dead owner sent before it fenced are
fresh keys, conditional publications or audited mutable keys, which the
storage-outcomes ADR (2026-10-19) argues cannot corrupt state. Local roots
have no conditional update, so a successor could not replace `lock.json`
without racing an exact-owner delete the old owner already sent; local
locks, Azure locks and version-1 locks from older binaries carry no lease and
keep exact-ID unlock.

Do not bypass the cluster API with direct filesystem writes, edit `state.json`, or derive a second mutable inventory. Content digests and live observations are recomputed from the declared and durable authorities.

The distributed support boundary remains one mutation-capable writer process.
Cluster admission adds cooperative exclusion on all backends without claiming native
I/O settlement. Azure writers also acquire the external admission lease through
`omnigraph-azure-admission`.

## Serving projection

`omnigraph-server` has one boot mode:

```text
--cluster <config-directory | file://root | s3://root | az://root>
```

A directory lets the server resolve the storage root from `cluster.yaml`; a URI reads the applied deployment artifact directly. There is no single-graph positional boot, `--target`, or independent graph add/remove API; inventory additions and destructive removals use deployment.

`--base <URI>` beside a URI `--cluster` reads that root through a base cluster root (the [graph shallow clone ADR](../adr/2026-11-10-graph-shallow-clone.md)). The cluster store's storage is then read-through storage: the lock, both stamps and every graph write land under `--cluster`, the base's objects are never written, and each graph opens through a mount of its own under `graphs/`. The lease keeps the root's own unscoped adapter. Such a server refuses deployment planning and apply and reads deployment status through its admitted store, since the catalog payloads are the base's. An ordinary start refuses a root that holds `__clone/created`, before it takes the lock.

Serving captures ledger/resource digests, graph identity, expected contracts and validated policies before binding the listener. The captured registry initially contains loading or preflight-blocked entries, with the same captured policy later installed on the engine. One process-owned startup batch opens at most four graphs concurrently, checks accepted contracts, projects external-Blob policy, and validates stored queries. Each completed graph becomes ready or blocked through the process/registry admission boundary; shutdown prevents late activation and drains entered opens. Default startup admits healthy graphs individually. `--require-all-graphs` installs successful handles atomically only when every graph succeeds; any failure stops startup. A nonempty inventory with zero healthy graphs fails after the batch finishes. There is no attempt timeout, startup retry, reopen or native-settlement proof.

`POST /cluster/deployments` submits a bounded immutable bundle and original ID
to the running owner. The bearer actor needs applied cluster management or
[delegated deployment permissions](../user/operations/deployment-permissions.md)
and the graph permissions required by the shared executor. A signed identity
can deploy under those grants. Legacy graph-scoped tokens cannot deploy. One process gate owns execution and activation after caller
disconnect; no polling worker or second storage-writing CLI is involved.
POST returns 202 after the outstanding ledger CAS confirms acceptance. The CLI
then polls exact-ID GET; its wait deadline does not cancel the owned operation.
Exact GET returns the receipt, `active`, and `in_progress` derived from the
current process owner. That owner retains the deployment gate through pending
result delivery; its observation clears when the gate releases. A complete
receipt can precede activation. A missing receipt during preparation is not proof
of refusal, and an outstanding receipt
without a live owner requires recovery.

A current deployer can poll before acceptance or get a payload-free
`identity_mismatch`, `different_ledger` or `result_expired` disposition.
Only a current owner or the exact authenticated initiator can read an
outstanding or completed receipt. Attribution by a storage owner does
not authenticate an initiator. Revocation preserves the initiator's
receipt access until eviction, without access to inventory, next sequence,
lock identity or new deployments.

`POST /cluster/plan` shares captured-input/current-policy validation and resource
diffs. It plans migrations against a coherent accepted schema view without graph
opens, a schema gate, writer admission, graph closure or ledger writes. The plan
reports its observed base and destructive root removal; physical execution checks
remain the post-drain executor's responsibility.

The controller validates captured input, current authorization and the serving
projection before closing admission, without opening affected graphs or acquiring
their schema gates. It resolves required provider secrets and validates runtime
bindings before effects. It reserves one batch transition, atomically closes affected graph
admission and interrupts reads on those graphs. A request subscribes to
deployment closure when the registry captures its view. A pre-effect abort
retains the predecessor's request count, and new requests subscribe after the
previous closure. The drain still waits for worker cleanup, admitted writes and
request descendants including held response bytes. Full
engine preparation then uses the retained live handles. The drain deadline does
not expire owned preparation, completion or activation; process shutdown remains
authoritative. A removal cannot delete storage
before this boundary; a pre-effect refusal can resume the unchanged predecessor
under a fresh epoch only when the existing abort proof permits it.
It executes under the server's lifetime admission, loads the achieved bindings,
and atomically installs exact contracts, query registries, immutable engine
runtime bindings, management policy and graph inventory. Rebound engine views
share the coordinator, write queues, schema and Lance sessions without reopening
storage. Unchanged siblings continue serving. Pre-effect refusals restore predecessor
views with new epochs. Uncertain effects use existing process containment.

Activation identity is installed in the same immutable registry snapshot as
serving bindings: canonical root, process incarnation, original ID/input digest,
achieved revision and config digest. The durable achieved receipt stays unchanged;
there is no second ledger write after activation. `GET /cluster/deployments/{deployment_id}`
reports active only for that exact current identity while its affected bindings
are ready under their installed schema contracts, deleted entries are absent,
and process admission remains open. An unrelated blocked graph does not invalidate
activation. Row commits do not invalidate unchanged deployment bindings. Partial convergence, an unavailable
affected binding and shutdown report inactive.

A normal configured boot captures the latest matching converged receipt under
root admission and establishes fresh runtime evidence only as all configured graph
opens complete successfully. Generic embedding constructors do not attest
deployment bindings.
Missing or expired receipt identity is not inferred from schema text or boot
revision alone. Old-ID submission validates immutable input and returns the
original record before graph closure; it cannot reinstall an old view. Boot
digests remain boot facts. Explicit OIDC public-admission refresh is separate below.

Protected graph and registry HTTP calls require `Omnigraph-Http-Api: 1` after
authentication and before graph resolution. CLI discovery and response validation
are specified by [wire compatibility](versioning.md#wire-compatibility); the
managed control-plane API and standard MCP/OAuth protocols are separate surfaces.


Bearer authentication is a server concern. Cedar mutation enforcement also lives in the engine's `_as` APIs so embedded and CLI writers cannot bypass it. Cluster policy application publishes the bundles and bindings; it does not replace either enforcement layer.

The optional [offline signed-token trust](../user/operations/identity-trust-files.md#data-credential-trust)
uses immutable public trust loaded before graph open. The Core's opt-in
root-bound serving snapshot supplies the canonical storage root from the same
resolution as the applied revision; the server checks that root against trust
without reading a managed identity marker. The verifier resolves
`principal:<sub>` and retains a private, verified version-2 identity. Permission
fields and unsupported token versions are refused. The common authorization
gate requires applied Cedar policy for protected operations, with no token-derived
graph/action ceiling. Static credential authority remains unchanged. Issuer
reachability is outside the serving request path. Why the
credential carries no permissions is in
[Identity credentials and applied policy authorization](../adr/2026-09-09-identity-credentials-and-applied-policy.md).

`GET /graphs/discovery` accepts only the verified identity profile and returns IDs and display names for every graph in the current
serving registry (loading, ready, transitioning or blocked), as last installed
by boot or a deployment activation. It neither scans storage nor discloses availability, paths, policy,
schema, or query definitions. It needs no policy membership. The separate
`GET /graphs` uses the same registry with a `graph_list` gate and returns one
list containing runtime availability, sanitized failure and action. Neither inventory synthesizes graph
entries from the boot witness. Discovery still discloses no availability.

HTTP and MCP graph resolution atomically capture a serving view with its graph-epoch lease. A loading, blocked or
transitioning graph yields 503 to a caller that may know the graph exists: an
admitted identity, which discovery names it to, a holder of some grant on the
graph (`PolicyEngine::may_act_on_graph`, the predicate that admits a data request
to a ready graph), or a holder of management `graph_list`. Any other caller gets
the unknown graph's 404. A graph policy or configuration refused at startup
grants nothing, so it discloses the graph only to an identity or a `graph_list` holder.
Availability booleans describe the runtime, not a policy grant; route
authorization still applies to ready graphs.

The CLI's versioned keychain cache verifies endpoint and identity bindings before
replacement. Unsupported caches refuse without automatic replacement. The provider-native client acquires missing/expired identity
credentials before an operation using the selected managed target.
Both managed and standalone targets request the
ordinary graph catalog unless `graphs list --discovery` is requested; the CLI never
infers routing from an arbitrary bearer token's unverified shape.

A replica reports what it booted from on `GET /readyz` (ADR 0049): the
applied `config_digest` as `booted_serving_digest`, the ledger revision and
CAS, and registry, ready, loading and blocked graph counts. `served_graph_count`
counts every registry entry; closed transitions contribute to the blocked count.
Status is `loading`, `serving`, `degraded`, `blocked` or `draining`;
readiness requires completed startup, a ready graph or valid empty inventory,
and open admission. Healthy graphs can serve directly while siblings load,
but an aggregate readiness probe remains 503 until loading finishes.
Graph IDs stay on the authenticated catalog routes under their respective
disclosure contracts. Status reads registry snapshots without graph/storage I/O;
shutdown makes every entry `stopping` and both availability flags false, retaining
any startup failure category.
Graceful shutdown is bounded by one deadline (`--shutdown-grace-seconds`,
default 25), kept by a thread and armed
by a listener installed before graphs open, after which the process exits 2
without claiming success.

Admitted HTTP writes run as registered server-owned operations. Their immutable
inputs, trusted actor, Session and capacity reservations survive a lost response
waiter. Merge and optional source deletion share one owner. Registration and
permanent admission closure have one synchronous ordering boundary; shutdown
waits for admitted writes and registered read bodies/server producers after HTTP
connections finish. After bounded body collection, read handlers run in owned
tasks. A lost waiter or the 30-minute read deadline cancels the handler. The
task keeps the graph, observer and input reservations until registered graph
workers settle. A deployment can interrupt a read even during body collection.
The read boundary follows ingress classification. Load checks retain their
owned load execution, and `/branches/merge` with `dry_run` uses the merge
route's write admission lane. MCP selects its graph later. Its typed read tools and resources observe that
graph's deployment closure and the protocol's cancellation or 30-second
deadline. A tool that can write keeps its own execution and permit even if it
loses its caller before selecting a graph. Completed
results occupy one observed delivery slot until consumed or dropped. A known
write retains its reservations in that slot: consuming it releases write
capacity before the handler responds, while abandoning it destroys the output
before releasing ownership. A read
error or panic does not trigger write uncertainty. An owned write whose outcome is unknown for a storage reason the engine scopes,
a publication in doubt (its version is created only if absent, so a late
landing precedes the branch's next publication or never happens) or
an opaque storage or I/O failure (whose mutable keys the scope holds unsettled),
reports its outcome and releases its reservations; admission stays open. A
write panic, a lost owner, `RecoveryRequired`, an opaque DataFusion failure or
an uncertain deployment activation closes admission for every graph and
signals the same bounded process shutdown, retaining unresolved reservations
until exit. The engine's completion evidence decides:
a failure it proves left the graph unchanged, before any effect or after
detached effects no manifest names (`BeforeEffect`, `Unpublished`), is
not itself a reason for logical containment, whatever status it maps to,
including a 500. Mutation, load, Blob write and merge mark opaque errors (storage, I/O, DataFusion, internal) at their pre-publication
steps, alongside the table store's staged-write and detached-commit sites,
and the publisher marks every failure whose manifest request cannot land.
A contained write logs the failure's redacted class before admission closes.
A typed refusal keeps its shape. Other opaque schema and maintenance
preparation errors without completion evidence still fail closed as uncertain. Proven publication followed by
`RecoveryRequired`, and uncertain publication itself, are never downgraded.
Read/write body and response lanes have independent capacity; bodyless reads
consume only read observers. Once HTTP connections and the remaining known
logical owners finish, uncertain completion exits 2 immediately, with the original
watchdog as the upper bound. This does not establish native-I/O settlement.

Served export and baseline transport divide each existing process reservation
into three outstanding frame credits and one sequential producer slot. The
`Bytes` owner holds its payload, frame credit and process lease through the last
clone or slice. Both routes share this sender; the baseline terminal record is
encoded into one bounded pending chunk only after snapshot production succeeds.
Only initial process-capacity admission has a short timeout. An admitted
producer waits for a frame credit or response closure, including the terminal
baseline cursor. Slow readers retain their bounded reservation until delivery
or disconnect; no short per-frame deadline truncates a valid stream. A producer
hands its failure to the sender, which ends the body with a constant error and
logs the failure's class, never its message: the HTTP trace layer logs a body
error's text, and an engine message can hold object URIs or credentials.
[Deployment limits](../user/deployment.md#admission-limits) distinguish this
transport allowance from engine encoding and native memory.

A same-view transition can close one graph while other graphs keep serving.
Preparation reserves bounded transition capacity before closing admission.
Its graph lease follows body collection, owned execution, producers, retained
results and yielded transport bytes; disconnect or MCP response expiry cannot
release surviving owners. After those logical owners finish, the transition
can resume only the exact existing engine, schema, queries and fixed bindings
under a fresh epoch. Close, resume and shutdown share a synchronous ordering
boundary. Expiry or an abandoned closed transition leaves that graph unavailable;
there is no automatic reopen or retry. Only its scheduling record is retired,
so other ready graphs can transition. The closed registry entry and descendants
retain the engine and resource charges; no native disposal or lock release is
implied. Bounded inventory limits retained closed views, and obsolete tickets
cannot affect a subsequent candidate. Status reports `transitioning` with
`wait_for_transition`, without a finite `Retry-After` promise.

The embedding entry point is `AppState::prepare_same_view`. It binds the actual
process runtime; callers cannot substitute a new runtime to bypass stopping.
It grants no schema/query replacement or deployment authority. The internal
batch capability used by `deployment.rs` validates exact achieved schema/query
bindings, graph additions and completed graph deletions under the same
shutdown/attempt fence. Inventory removal requires an exact durable `Deleted`
result for a graph closed by this transition; it is installed atomically with
surviving bindings and management policy. There is no retired-owner cache,
readoption path, root-recreation shortcut or public arbitrary-view replacement
endpoint. Interrupted deletion keeps affected admissions closed; it never
restores a partially deleted predecessor.

These registrations account for server lifetimes, not universal storage-I/O
settlement. A joined future or zero operation counter cannot authorize runtime
replacement, cleanup or replay. Schema activation has a narrower proof: it
retains the same engine and immutable read-tail owners, finishes interfering
writers/controls, and never reclaims old inputs. Native accepted-I/O settlement,
protected completion capacity, generic engine reuse and a process-RSS bound
remain unqualified. Why the server owns
an admitted write is in
[Owned server operations](../adr/2026-09-30-owned-server-operations.md); the [workload module](../../crates/omnigraph-server/src/workload.rs)
owns admission limits.

### Public embedding APIs

Ordinary callers use `read_serving_snapshot` or
`read_serving_snapshot_from_storage`, `load_server_settings`, and `serve`.
`ServingSnapshot` and `ServerConfig` contain their ordinary public fields;
trust-disabled boot does not add root canonicalization solely for signed
credentials.

The server acquires lifetime admission before reading its boot snapshot and
opening graphs. Settings retain that opaque ownership in `ServerConfig`; a
hand-built configuration cannot use a deployment/reconciliation capability as
serving authority. Read-only snapshot APIs alone do not grant serving admission.

Managed callers use `read_root_bound_serving_snapshot` or its `_from_storage`
counterpart to obtain an opaque `RootBoundServingSnapshot`. Its snapshot and
canonical-root accessors refer to the same opened store. Do not reconstruct
that binding by reopening a caller-supplied path. Server embedders use
`load_server_settings_with_data_token_trust` and
`serve_with_data_token_trust`; `ManagedServerConfig` keeps the configuration
and validated trust together. `with_shutdown_grace` changes only the shutdown
bound. A failed managed load must not be retried through ordinary `serve`.
The binary's `--data-token-trust FILE` selects this managed path.

`ResolvedActor` is a public identity projection, not proof of authentication.
Middleware and protected handlers retain `AuthenticatedActor`, whose private
state carries verified claims. `DataTokenTrust::verify_at`
returns the identity projection for existing callers;
`verify_authenticated_at` returns the opaque authenticated result used by the
server. Public actor construction cannot grant signed-token permissions.
`IdentityTokenClaims` is the strict signed identity type; its read-only accessor
on `AuthenticatedActor` exposes only verified claims.

For [delegated deployments](../user/operations/deployment-permissions.md),
compare the validated resource maps under the applied policy before resolving
provider credentials. Compose permissions across effects and keep graph
schema checks independent. A change only to `metadata.name` or a local
source path may change the desired config digest and result revision.
The server consumes captured bytes at its admitted root. Unchanged
resource identities, contents and bindings need no extra grants.

The [optional policy invariants](../user/operations/policy-changes.md#block-unwanted-changes)
run over captured policy bytes. Source validation checks indirect reads.
Deployment compares both revisions under the union of their constraints
after loading the applied authority and before effects. A fresh cluster
sets the initial baseline. An unbound graph in an existing cluster has
zero policy grants. If the first graph creation failed, a fresh deployment
may compare a still-missing graph against its original authorized input.
The retained results must span sequence 1 through the current revision,
start from an empty base and show only nonconverged attempts with the
same input digest. Every attempt must have refused or skipped that graph.
The ledger keeps at most 32 results and 4 MiB of result data. Eviction
ends this option. No retained result grants authority or replays effects.

The management-only `bootstrap_serving` path refuses a graph permission
freeze before taking the lock. Standalone server constructors reject
deployment constraints with `InsertError::UnmanagedPolicyInvariants`.
Use the cluster's applied management policy for these checks. Rust callers
matching `InsertError` exhaustively must handle the additional variant.

Branch observations remain advisory, so enforcement
does not depend on a potentially stale listing. Rust literals for
`PolicyConfig` include the `invariants` list.

Policy embedders must handle `PolicyAction::ConfigManage`,
`PolicyAction::Deploy`, `PolicyAction::PolicyManage`, `PolicyAction::InfrastructureManage`,
`PolicyAction::Maintain`, `PolicyAction::Reclaim`,
`PolicyResourceKind::Cluster`, and `PolicyEngineKind::Cluster`. These public
enums are exhaustive, so an external exhaustive match must add the relevant
arm when upgrading. Preserving existing constructors and direct storage-holder
behavior does not remove that source compatibility requirement.

MCP hosts implement `omnigraph_mcp::Host`. `start_tool` answers
`Encoded::new(&dto)`, which encodes the DTO under the 1 MiB memory cap and
replaces `bounded_result`; `HostError::from_output` wraps an error body and
cannot fail. Neither judges size: the protocol crate does, and replaces an
answer past its limit with `Host::error`'s refusal for the call. `router` takes
the build's documentation revision (`build::docs_revision`, or `None` to link
no guide page), and `McpSettings::resolve` takes the setup URL (`None` when
unset). `ProtocolError` is exhaustive and adds `ReadOverBudget(ReadBudget)`:
project it as `result_too_large`, naming the budget.

In-process hosts that assemble `AppState` and call its existing
`with_data_token_trust` method continue to own their graph/root binding. Use
the managed settings loader when the library should validate the applied
snapshot and trust binding together.

## Azure boundary

`az://container/prefix` uses the same control-object and graph-root model as
local and S3 storage. Code paths, Azurite integration, and a managed-identity
smoke deployment are qualified; the adversarial live-Azure matrix is still
pending. Treat Azure as a qualification preview.

Every mutation-capable Azure server, apply job, direct writer, and maintenance process must run through `omnigraph-azure-admission`. The admission crate may depend downward on shared storage; storage, engine, cluster, server, and CLI must not depend upward on it.

## Owners

- Configuration, diffing, deployment, recovery, and serving projection: `crates/omnigraph-cluster/src/`.
- Shared local/S3/Azure control-object storage: `crates/omnigraph-storage/`.
- Cluster-only boot and graph quarantine: `crates/omnigraph-server/src/settings.rs`.
- Operator commands and addressing: `crates/omnigraph-cli/`.
- Azure lease wrapper: `crates/omnigraph-azure-admission/`.

The public operating loop and configuration schema live in [Operating a cluster](../user/clusters/index.md) and its [configuration reference](../user/clusters/config.md).

## OIDC resource identity and MCP

The optional `--oidc-identity-trust FILE` profile validates the same canonical
serving root before opening graphs. Public JSON binds exact issuer, audience,
organization, account, cluster and incarnation, plus RSA keys and explicit
subject-to-stable-principal admission. Cedar remains the graph/schema authority.
The server reads no provider secret and performs no request-time network calls.
An external publisher refreshes a bounded, revisioned snapshot; local checks
run every five seconds and access refuses at the original 300-second snapshot
or token expiry. The exact format and limits are in
[identity trust files](../user/operations/identity-trust-files.md#oidc-identity-admission).

The server mounts `/mcp` whenever it has a bearer credential source: static
tokens, signed data tokens or OIDC. OIDC additionally enables
`/.well-known/oauth-protected-resource` and the metadata path advertised in the
authentication challenge. `/mcp` lists every tool; its boot settings are the
allowed-host list (`--mcp-allowed-host`) and the setup page an empty `graphs`
listing offers (`--mcp-setup-url`). Every invocation uses the same handlers and
policy as HTTP.
A registered resource or listed tool is never a permission grant.

`omnigraph-mcp` owns the SDK integration, tool/resource catalog, settings,
argument decoding, result formatting and response deadlines. The server adapter
owns authentication, OAuth metadata, handler dispatch and admission, retaining
execution ownership when the caller stops waiting. It also supplies the canonical
`ApiError` projection for protocol refusals and handler failures, including the
unknown-effect disposition when an admitted write's result cannot be delivered.
The protocol crate wraps these bodies without a second error-code registry, and
judges the size of every complete response in one place: a successful read by
the read budget, a write's result or a refusal by the 1 MiB cap, replacing an
answer past its limit with the adapter's refusal for the same call.
Both transports share one listener and serving lifecycle. The supported tools
and limits live in the [MCP guide](../user/operations/mcp.md).

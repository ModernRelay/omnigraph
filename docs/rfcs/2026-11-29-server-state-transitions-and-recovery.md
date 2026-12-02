---
rfc: "2026-11-29-server-state-transitions-and-recovery"
title: "Server state transitions and recovery"
track: maintainer
status: accepted
implementation: in-progress
authors:
  - aaltshuler
created: 2026-11-29
updated: 2026-11-30
discussion: https://github.com/ModernRelay/omnigraph/issues/1589
supersedes: []
superseded_by: []
blocked_on:
  - "A command or route that claims a branch, and the server's claim of `main` after admission: phases 2 and 3 of 2026-11-09-writer-epoch-fence (issue 1528)."
  - "The decision, with the maintainers of 2026-11-09-writer-epoch-fence, on who claims a branch other than `main` after a restart."
  - "A storage stamp and upgrade route for the release row, and a ledger change that records each graph's root, each with its own compatibility design."
  - "The order of a branch delete's publications, decided with the maintainers of 2026-11-19-branch-row-in-the-catalog."
---

# RFC: Server state transitions and recovery

## Summary

An object store checks no owner on a request. A server that replaces another
cannot prove that the earlier owner has stopped, or that every request it
sent has arrived. This RFC defines how an S3 server taking over another
server's lease can fence its predecessor without that proof.
Three rules make the effects an earlier owner can still cause either lose,
land where nothing reads them, or stay harmless at any delay:

1. **The new owner writes first.** Its claim takes the next version of the
   chain the earlier owner could still win, and raises the writer epoch. A
   claim on a managed graph records its cluster admission. Once a successor
   claims that chain, a superseded admission cannot reclaim it.
2. **A name is never used twice.** A file counts only when a publication
   names it, so a late file under a name nothing reuses is an orphan.
3. **A delete follows a published release.** The decision to drop history
   is a publication that cannot become false, and the deletes only carry it
   out.

Rule 1 is [Writer epoch fence on the branch manifest](2026-11-09-writer-epoch-fence.md).
This RFC adopts it as the definition of a completed takeover: a takeover of
a branch is complete once the successor's claim exists on that branch's
chain. It applies the same rule to the two cluster control objects, and adds
rules 2 and 3 where they are missing today: a graph root carries its
incarnation, and `cleanup` prepares a release, inventories merge-input
tags and publishes the completed decision before it deletes history.

Unchanged: ordinary readiness, the version CAS and the writer epoch's check.
The cluster lock still controls admission, and the ledger records the
admission that stamped it. The sweep of files no manifest names still
rests on an assumption about time, and a branch delete an earlier owner
had begun can still finish. Every object here is Omnigraph's.
The deployment operator's decisions and the evidence Omnigraph requires
are described under
[the boundary with an orchestrator](#the-boundary-with-an-orchestrator).

## Motivation

An isolated test of the stock 0.17.1 binary held a conditional manifest write
in flight, killed its writer and started a successor on the same MinIO root.
The successor served the acknowledged history. Releasing the old request
*before* the successor's first mutation added a row. Releasing it *after* that
mutation returned HTTP 412 and left the row absent. In both runs the graph
kept its acknowledged history. In the second run, the successor's write had
already taken the numbered version the old request named.

A third MinIO trial inserted a clean owner between the crash and the late
write. A was killed with its conditional PUT still pending. B acquired the
ordinary lease, served the original rows, released its lock and exited 0.
C acquired the lease with a third lock ID and served those same rows. MinIO then accepted A's
PUT with HTTP 200. C's next authenticated query returned A's additional row.
The peer branch and all four earlier snapshots and their ancestry survived.
Neither B nor C wrote to the branch before delivery.

Both orders are specified behavior. [Storage outcomes per operation and restartable ownership, §5](2026-10-19-storage-outcomes-and-restartable-ownership.md#5-unknown-publications-are-fenced-by-their-version-key)
states them for an abandoned publication, and the writer-epoch RFC states
them for a takeover under
[the race with a late write](2026-11-09-writer-epoch-fence.md#the-race-with-a-late-write).
The trials show why a caller cannot rely on them yet: the request loses only
once somebody has written the version it names, and nothing on the server
claims a branch today ([issue 1528](https://github.com/ModernRelay/omnigraph/issues/1528)).
In the third trial two successive owners wrote nothing, so the version stayed
free.

An earlier draft of this RFC asked the successor to prove, for every effect,
that earlier producers had stopped and their requests had settled. No store
offers that proof, and none of the systems surveyed under
[Alternatives](#precedent-audit) attempts it. Those that are safe on an
object store make the earlier owner's requests lose or land unread. The same
survey shows what a late commit is not: it is the one effect the version CAS
already orders. Three others are open today.

- **A delete.** `cleanup` decides privately what to drop, validates its
  view, then deletes. A run that validated and then stalled can still remove
  table versions that a branch created since then pins. The
  [support boundary](../dev/invariants.md#current-support-boundaries) says
  the collector's deletes are not fenced.
- **A reused graph root.** A graph root is `<storage>/graphs/<id>.omni`,
  derived from the graph ID alone, so a graph removed and declared again
  reuses every object name of the old one. A late file there blocks the
  create ([reproduced](#observations-on-0171)). Reasoned from Lance's
  version discovery and not reproduced: a late `__manifest` version numbered
  above the new graph's head would be read as its latest, and a late delete
  from the old root's removal would remove a same-named object of the new
  graph.
- **A control object.** The cluster ledger and the operation record are
  each one object updated by a conditional put. A late update from the
  earlier owner lands when the object has not changed since that owner read
  it.

An issue cannot hold this: the release row is a storage format change, the
graph root is a layout change, and the definition of a completed takeover is
a boundary several RFCs lean on.

## User and operational behavior

| Situation | What a caller or deployment operator sees |
|---|---|
| A replacement server reports ready. | As today. `/readyz` says the process can serve. It says nothing about an earlier owner. |
| A caller needs an earlier owner cut off from a branch. | On a managed graph, `held: true` in `branch list --detailed` means a fresh read of this branch incarnation shows the claim held by the serving admission. An older admission cannot publish over that claim or claim the chain again. |
| The earlier owner's commit arrives late. | Before the claim lands it is a commit of the earlier generation, and the first read after the claim shows it. After the claim it is refused, and the earlier owner's next publish answers `writer_fenced`. |
| A displaced process starts `cleanup` on a claimed root. | It gets `writer_fenced` before any delete, even when the release is unchanged. A run authorized before takeover may finish the sweep of a completed release. The orphan sweep also requires the clock bound in rule 2. |
| A fork uses a historical commit. | A commit protected in its own right remains a fork point. A released commit or a pin held solely for one merge cannot start a branch. If the new fork selects an already released merge base, merge reports reclamation and ordinary cleanup continues. |
| A graph is removed from a deployment and declared again. | It gets a new root. A file that arrives late under the old root neither blocks the create nor appears in the new graph. |
| The earlier owner's deployment acceptance or operation-record write arrives late. | On an object-store root the store refuses it once the successor has stamped the object. |
| A control-object stamp exhausts its contention budget. | The refusal identifies the object, attempt count, admission and lock disposition. Inspect the current owner and deployment before a fresh admission. |
| A managed claim or write discovers its admission was superseded. | Stop using that admission. Direct new work to the current owner and look up previously submitted work by its original ID where available. |

The server claims the `main` of a graph before that graph becomes writable:
at boot, or when an online deployment opens it later. Who claims any other
branch after a restart is [unresolved](#unresolved-questions); until that
branch is claimed its takeover is not complete and `held` is false there.

### The boundary with an orchestrator

- The **cluster control plane** is the Omnigraph layer that owns the cluster
  lock and lease, deployment ledger and operation record. Its code lives in
  `omnigraph-cluster` and the server. [Cluster control plane](../dev/control-plane.md)
- The **deployment operator** is the person or team responsible for the
  deployment, including its credentials, rollout and recovery decisions.
  An **orchestrator** is the software the deployment operator can use to
  start or stop processes, observe them and route traffic.
- A **managed graph** is a graph a cluster declares, with its root under the
  cluster's `graphs/`. A standalone root is opened directly and has no
  cluster admission.

Omnigraph uses these durable records to answer specific questions.

| Question | Decided by |
|---|---|
| Who holds the native cluster lock? | The lock record. On S3, serving processes use its lease for succession. |
| Is serving blocked by an outstanding deployment? | The deployment ledger |
| Which admission can publish on a claimed branch or update a stamped control object? | The branch claim or the object's stamp (rule 1) |
| Which history may `cleanup` reclaim? | The completed release on `main`, subject to the collector's authority and retained roots (rule 3) |
| May a deployment remove a managed graph root? | The authorized deployment records deletion as `Started` for that exact root before issuing deletes. |

Ordinary S3 server-to-server lease takeover requires no external attestation
that the previous server stopped. Omnigraph observes the lease and performs
its own conditional writes. The deployment operator can use the startup
refusal, `/readyz`, deployment status and `held` in the branch listing to
decide when to restore traffic. How an orchestrator reads a startup
refusal's code is an
[unresolved question](#unresolved-questions).

The deployment operator remains responsible for these conditions.

- **Retained unleased locks.** A direct S3 writer can leave its lock held
  even with a clean ledger. Before an exact-ID `force-unlock`, stop the
  owner, establish that its graph and control I/O has settled, and exclude
  new admissions and competing unlocks until the delete completes. The
  command checks the lock ID before sending an unconditional delete.
  [Writer topology](../user/deployment.md#writer-topology)
- **Azure recovery.** Azure uses a separate admission-wrapper lease.
  Identify and stop its owner before breaking a stranded lease, then run
  any required cluster unlock or reconciliation under the wrapper.
  [Azure admission](../user/deployment.md#azure-blob-preview)
- **Recovering an outstanding deployment.** Reconciliation by exact ID
  keeps its documented stopped-writers and I/O-settlement checks
  ([Inspect and recover a deployment](../user/clusters/index.md#inspect-and-recover-a-deployment)).
- **The first release on an existing root.** Supply evidence covering the
  root's legacy cleanup history under [the upgrade rules](#compatibility-and-reversibility).
- **Destructive history cleanup.** Before starting or resuming a sweep,
  quiesce long-lived Blob readers and readers of snapshots the policy
  removes. An open reader's snapshot can be absent from the durable
  retention roots.
  [Cleanup prerequisites](../user/operations/maintenance.md)
- **Graph-format upgrades.** Stop writers before running a stamp-only graph
  upgrade. Fresh cluster bootstrap initializes the admission ledger.
- **Raw and older writers.** Exclude them from the cluster root.
- **Local roots**, which keep their exclusion requirement for the control
  objects.
- **Clocks.** The orphan sweep assumes a bound on the collector's clock
  offset (rule 2).

One mutation-capable writer process per cluster stays the supported
topology (`G2`).

## Design

### Where state lives today

The inventory describes [the surveyed source](https://github.com/ModernRelay/omnigraph/tree/ae474788503a8848cfa49f22dcec1915c2e54a4f).
“Local” means that the state disappears with the process. “Durable” means a
successor can read it from storage. “Derived” identifies an answer the server
reconstructs from other facts. The table names the authority at each boundary.

| Machine | Transition and surviving evidence |
|---|---|
| Process preflight and first bootstrap | Ordinary boot parses options, takes ownership and opens the inventory. First S3 bootstrap separately records initialization and a retained lock for exact receipt-based handoff. A missing reply grants no new bootstrap attempt. |
| Cluster admission | A local root has an unleased lock. S3 keeps the lifetime lock, lease heartbeats and conditional supersession claim in storage. In-flight I/O accounting belongs to the live process. |
| Graph open | A process-local registry moves each configured graph from loading to ready or blocked. What the caller can learn about a graph depends on its grants. |
| Readiness | Process health, aggregate boot readiness and a specific graph's availability are derived observations. The boot digest can outlive later binding changes. |
| View transition | A local ticket closes admission and drains prior captures. A valid owner installs verified bindings or resumes the original view. A closed view may outlive its ticket. |
| Shutdown | Admission closes and logical owners drain. An eligible owner releases its exact lock when the storage scope is idle and clear of unsettled mutable keys. A conditional create of a numbered manifest can pass this check with its publication still in doubt. Abrupt death skips the drain. |
| Storage settlement | The originating scope tracks admitted I/O locally. Storage determines which requests took effect. A successor cannot recover an outstanding-request count from the previous process. |
| Identity and MCP | Credential verification and trust refresh precede the operation's policy checks. A stale trust snapshot expires. An MCP disconnect does not revoke work already admitted. |
| Request admission and response | Local permits cover input, execution or streaming delivery. An owned operation can finish after the observer disconnects. Input and concurrency limits do not bound every engine allocation. |
| Reads, Blob and export | One snapshot owns the read. Producers and stream charges are local. HTTP success headers can precede a truncated body. Restart a read against the intended snapshot. |
| Mutation and load | Stage changes, publish through the graph manifest, return the result. Ordinary requests have no durable caller-selected ID. A load that first creates a branch can leave that branch if the load fails. |
| Branch, merge and proposal | Branch identity, heads, proposals and retirement survive the process. Format 18 can leave a registered branch without a usable chain or a tombstoned chain awaiting retirement. Merge and optional source deletion have independent outcomes. |
| Change feed | The reader installs the complete baseline durably before saving the cursor from its terminal record. A retention gap requires a new baseline. |
| Deployment acceptance | A conditional ledger write binds the deployment ID and input digest. Exact-ID lookup returns the retained record. A caller can compare its digest or resubmit the captured input under the same ID to verify equality. An expired result grants no replay. |
| Per-graph deployment effects | Reconciliation can mark unstarted schema or creation work `NotAttempted`, verify query-only work, or **begin an accepted deletion** and continue through verified root absence. Started schema work uses a persisted settlement intent. The original deployment owns each outcome. |
| Runtime activation | The result revision is durable. Installing verified graph bindings and policy changes the live registry. Looking up the result does not replay installation. |
| Recorded maintenance | A durable `optimize` record can be accepted, running or publishing. The publication nonce and settlement branch can resolve it. The local worker can disappear while the record remains in doubt. |

The existing owners are [Server runtime and online deployment](2026-09-29-server-runtime-and-online-deployment.md),
[Owned server operations](2026-09-30-owned-server-operations.md),
[Graph access and cross-process writes](2026-10-16-graph-access-serving-and-cross-process-writes.md)
and [Remote optimize through the serving owner](2026-10-29-remote-optimize-through-the-serving-owner.md).
Their ledgers and results retain their present meanings.

### What an earlier owner can still cause

| Effect | Where | What a late request does today | Rule |
|---|---|---|---|
| A publication on a numbered chain | A branch's next `__manifest` version; a branch row or a retired row on `main` | Wins its version if that version is still free | 1 |
| A conditional update of one object | `__cluster/state.json`, `__cluster/operations.json` | Lands if the object is unchanged since the sender read it | 1 |
| A create of a new immutable object | A data file, or any file under a graph root | Nothing, unless a publication names it or its name is in use again | 2 |
| A delete | The collector's sweep; the removal of a graph root | Removes an object a retained snapshot or a new graph needs | 3, 2 |

The store orders the first two: exactly one request wins a version, or an
object state. It orders neither of the others. A create of a fresh name and
a delete of an immutable file carry nothing the store can refuse on, so the
rules remove what they could damage.

### Rule 1: the new owner writes first

**Commits.** A claim is one publication: the chain's next `__manifest`
version, carrying the epoch raised by one ([writes](../dev/writes.md#writer-epoch)).
Once it exists:

- a request the earlier owner built before the claim names a version at or
  below the claim's, every one of which is taken, so the store refuses it
  whenever it arrives;
- a publish the earlier owner builds afterwards loads the raised epoch and
  is refused `writer_fenced` before its put.

The claim's version is therefore the cutoff for that chain. A commit of the
earlier owner that took its version before the claim is part of the
recovered history, acknowledged or not. No publish of that owner lands
later. This is the writer-epoch RFC's promise, unchanged; this RFC names it
the completed takeover.

**A claim is bound to an admission.** The epoch check refuses a publish and
lets a claim through at any epoch, so a fenced owner can claim again, take
the epoch above its successor's and fence it. A catalog test shows the
sequence: `v17_a_fenced_owner_that_claims_again_publishes_and_fences_its_successor`
([catalog tests](../../crates/omnigraph-catalog/src/tests.rs)). The lease
decides who may claim and cannot stop that: a server that stalls inside its
claim wakes after its successor has claimed. Each admission therefore takes
an **admission generation**, a number kept in the ledger's stamp. Taking
over the stamp raises it by one, so it rises with every admission and
survives release of the lock. The lock decides who may be admitted; the
ledger records which admission was. Each managed graph handle captures the
admission that opened it. Its claims, publishes, retries and delayed completions keep that
identity for their lifetime. A claim writes its generation into the epoch
row. Every attempt compares against the row on the chain it will swap and
returns a typed refusal for a higher generation. Until the successor claims
that particular branch, takeover of the branch is incomplete.

Today `AlreadyHeld` compares the current epoch with a process-wide holder
and skips the put. For a managed graph it may do so only if this admission
holds that epoch on this branch incarnation and the loaded row records its
generation. A process reacquiring the lock under a new generation must
publish a fresh claim even if it still holds the previous epoch in memory.
Holder lookups, updates and withdrawals use the attempt's captured admission
and branch incarnation. An old handle cannot borrow the new claim or clear
it when a delayed request finishes. A claim on a managed graph requires its
cluster admission. A standalone root keeps its explicit branch claim.
[Holder registry](../../crates/omnigraph-catalog/src/writer_epoch.rs) ·
[Claim publisher](../../crates/omnigraph-catalog/src/publisher.rs)

**The claim precedes writability.** Boot and online activation claim `main`
under the serving admission before installing a writable handle. For a new
graph the claim follows genesis. An online schema apply can already write
an existing graph that was blocked at boot, before activation installs it.
For a fresh deployment, authorize the apply, claim each existing schema
target under the executor's admission, then prepare its exact-version
schema intent from the claimed head, accept the deployment and execute that
intent. A claim after preparation would itself take the version the schema
needs. If the claim's reply is lost, settle it at its attempted version
before using the graph. Only the deployment ledger establishes acceptance.
A preview or an exact-ID lookup issues no graph claim.
[Deployment execution](../../crates/omnigraph-cluster/src/deployment/execution.rs) ·
[Server activation](../../crates/omnigraph-server/src/deployment.rs)

For an already accepted deployment, exact-ID reconciliation keeps the
original schema intent and any recorded settlement identity. Before a
reconciler can publish on the graph it claims under its own admission.
Settlement examines the original base and candidate version. A verified
claim occupying that candidate can prove nonpublication of the original
effectful schema change. Missing evidence leaves the deployment outstanding.
Recovery never prepares the original change again at the new head.
[Schema settlement](../../crates/omnigraph/src/db/omnigraph/schema_apply/settlement.rs)

**What one claim covers.** A branch's claim covers the publications that
move its head. The claim on `main` also covers branch create at or above
storage format 18, whose branch row is a publication on `main`
([Branch existence in the catalog](2026-11-19-branch-row-in-the-catalog.md)).
A statement about the whole server is the conjunction: `main` and every
branch the server writes. No separate server-wide record exists to keep in
step with the chains.

**A delete an earlier owner had begun is not covered.** A branch delete
checks the epoch of `main`, publishes the tombstone on the branch's own
chain, then publishes the retired row on `main`
([catalog](../../crates/omnigraph-catalog/src/lib.rs)). The tombstone
asserts no epoch. A process that passed the check and stalled before the
tombstone can publish it after a successor has claimed both `main` and the
branch. Its retired row is then refused, and the branch already answers
`branch_deleted`. The branch-row RFC records this window. Closing it needs
the tombstone to follow a fenced decision, as rule 3 asks of every delete:
the deleter claims the branch, publishes the retired row on `main`, and only
then ends the chain. That order is the branch-row RFC's to change and is an
[unresolved question](#unresolved-questions) here.

**The version must stay taken.** The store remembers a version only while
its object exists. Nothing prunes the `__manifest` versions of a live branch
today ([catalog commit](../../crates/omnigraph-catalog/src/commit.rs)), so a
taken version stays taken, and a deleted branch's chain lives under a native
name nothing reuses (rule 2). Version retention, when it is built, must keep
this true: before it deletes a version it leaves a durable floor that a
writer checks after its own create succeeds, as SlateDB's boundary files do.

**An interrupted branch takeover** has no state of its own. Each claim is one
publication. A successor that dies after claiming some branches leaves each
of them at an epoch no process holds, where every writer is refused until
the next claim, and leaves the rest unclaimed and visibly so. The next owner
claims again. Nothing is resumed.

**Control objects.** The cluster ledger (`__cluster/state.json`) and the
operation record (`__cluster/operations.json`) each carry the lock ID and
generation of the admission that stamped them. An ordinary writer compares
both fields with its own admission and uses that exact object version for
its conditional put. An earlier owner's pending put loses to the stamp
even on a store whose version is a digest of the bytes. If it reads the
successor's version instead, the owner check refuses it before its put.
[Cluster store](../../crates/omnigraph-cluster/src/store.rs)

Only the holder of the current lock may transfer a stamp. It reads the
object, verifies the lock and checks admission for its purpose against
those exact contents. The ledger alone issues the generation. On transfer
its conditional put writes the current lock ID and the previous ledger
generation plus one. A retry that finds the pair it already wrote reuses
that generation. Stamping preserves `state_revision`, deployment IDs,
inputs, progress and results.

The operation-record stamp copies the exact pair issued by the ledger. Its
conditional put preserves the operation contents and can skip generations
when an admission ended between stamps. An exact match already satisfies
the stamp. Once an admission has its pair, a higher generation or a
different lock ID at that generation is a refusal on either object.

Each admission may submit one stamp and up to five retries per object,
including a conditional create in that budget. This counts logical stamp
attempts. The storage layer handles transport retries and read-back within
an attempt. Only a definite version conflict permits a new attempt.
Reread the winning object and recheck the current lock, generation,
admission purpose and authorization against that version.
A newly outstanding deployment takes its usual exact-ID path. A bootstrap
handoff still requires the version in its receipt. If the sixth submission
conflicts, make the same read and checks. If another stamp attempt would be
needed, end stamping for that object under this admission. Return a typed
contention refusal with the object, attempt count, admission ID and lock
disposition. Preserve completed stamps and start no work that depended on
the missing stamp.

On contention, report whether the exact lock was released, retained or its
release is unconfirmed. Clean release requires the sole remaining holder,
exact lock ownership, a settled logical outcome and settled I/O. A failed
startup that has already stamped the ledger cannot use the read-only preflight
release. The caller reads cluster status before trying again under a fresh
admission. For a retained lock, use normal succession for a leased S3
server or the documented transfer for an unleased owner. An unconfirmed
release must never be replayed against a newer lock.
[Admission release](../../crates/omnigraph-cluster/src/admission.rs) ·
[Writer topology](../user/deployment.md#writer-topology)

On supersession, retire the captured admission and its handles. The old
owner must neither retry its claim nor release the successor's lock. A
client can route new work to the current owner or obtain a fresh admission
through the normal protocol. Look up previously submitted deployments and
recorded operations by their original IDs. An unknown outcome grants no
permission to replay the work. A branch-level
`writer_fenced` can also mean the current admission lacks a claim on
that branch. Only evidence of admission loss retires the whole admission.

A lost stamp reply enters the existing control-write settlement path.
Reading back this admission's valid stamp can prove success. Reading the
old version alone leaves the PUT in doubt. Retain the unsettled key and
start no dependent work until settlement proves the stamp.
[Storage outcomes](2026-10-19-storage-outcomes-and-restartable-ownership.md) ·
[Operation write outcomes](../../crates/omnigraph-cluster/src/operations.rs)

The server takes over the ledger before serving. With the same lifetime
lock, online apply uses that stamp. Direct apply and exact-ID reconciliation
take over the ledger under their own locks before their first effect.
Direct CLI writes and maintenance on a managed graph take
`GraphOperation` admission. Before opening a writable handle, that path
stamps the ledger and binds the resulting pair to the handle. On a branch
claimed by a previous owner, the publishing command must take its own
claim with `--claim` and the actor's `branch_claim` permission. A publish
without that claim returns `writer_fenced`.
[CLI writable open](../../crates/omnigraph-cli/src/admission.rs) ·
[Direct claims](2026-11-09-writer-epoch-fence.md)

An outstanding deployment admits only its authorized reconciler, after the
documented stopped-writers and I/O-settlement checks. If the earlier owner's
acceptance wins the CAS, ordinary startup reads the outstanding ID and
refuses serving. Reconciliation preserves the accepted ID, input and
progress. Looking up a terminal result requires no stamp. Fresh bootstrap
creates its stamped ledger conditionally. The receipt-based serving handoff
verifies the exact receipt and stamps against its recorded ledger version.
[Admission](../../crates/omnigraph-cluster/src/admission.rs) ·
[Deployment execution](../../crates/omnigraph-cluster/src/deployment/execution.rs) ·
[Bootstrap handoff](../../crates/omnigraph-cluster/src/deployment/bootstrap.rs)

At startup the server stamps the valid operation record for that ledger.
A direct writer does the same before settling the record for a graph
deletion. For a confirmed absence it conditionally creates an empty,
stamped record. If another create wins, it validates and preserves the
winning contents. A foreign or unreadable record stays in place. Recorded
operations report `operation_record_foreign` or the read error. Ordinary
graphs can serve, and graph deletion logs and skips that record.
Only fresh bootstrap initializes the stamped ledger. Serving and writing
require that ledger. If an existing operation record lacks a stamp, the server
preserves its bytes for inspection and refuses recorded operations.
Local roots retain their existing exclusion requirement because their
conditional update uses a separate read, compare and put.
[Operation records](2026-10-29-remote-optimize-through-the-serving-owner.md) ·
[Storage outcomes and ownership](2026-10-19-storage-outcomes-and-restartable-ownership.md#7-restartable-ownership-the-lock-lease)

**A crash between the stamps.** Suppose B stamps the ledger and dies before
sending its operation-record stamp. The ledger carries B's admission and
the operation record still carries A's. B has neither served nor started
an operation. C acquires its own lock, checks the ledger for its purpose
and stamps it from B's version. C then validates and stamps the operation
record from the version it actually reads. A's pending operation PUT can
still win there until C's stamp lands. C preserves any winning update and
claims each graph's `main` before making it writable. A completed stamp
stays in place even if the next stamp exhausts its retry budget.

**Detached candidates.** A proposal and an unattached snapshot publish a
detached `__manifest` version that no linear version takes, and §5 of the
storage RFC says not to fence one with the next linear version. They are
reachable only through a tag. Whether a late create of a dropped
candidate's tag can make it addressable again is decided by the drop record
of [Graph access and cross-process writes](2026-10-16-graph-access-serving-and-cross-process-writes.md).
This RFC changes nothing there and lists the case under tests.

### Rule 2: a name is never used twice

Inside a graph the rule already holds. Lance names data files by UUID, and
a branch's chain lives under a native name minted per incarnation, so a
branch created again under its name starts a new chain. A late file under
such a name is unreferenced. The collector treats it as it treats any
leftover: a staged version by its recorded authority, and a file no
manifest names by the seven-day floor ([cleanup](../dev/lance-fences.md#cleanup)).
That floor is the one place age decides, as it is in every system surveyed.

The orphan sweep compares the collector's wall clock at inventory with the
store's `last_modified` for the object. An unreferenced file is eligible
when `collector_now - last_modified > 7 days`. Equality keeps the file.
Safety requires that every inventory which can still see an active upload
as unreferenced observes an age of at most seven days. A writer stall uses
up that window. So does a collector clock ahead of the store. With a known
maximum positive clock offset, the writer has at most seven days minus that
offset before the manifest must protect its file. A freshly uploaded file
can be selected immediately if the offset alone exceeds seven days.
[Orphan sweep](../../crates/omnigraph/src/db/omnigraph/collector.rs)

**The graph root** is recorded in the cluster ledger. On a fresh v5
cluster, accepting a create allocates `<storage>/graphs/<id>.<incarnation>.omni`
and persists that exact root before the first graph write. Recovery inspects the
accepted root. The achieved revision retains the root's name,
`<id>.<incarnation>.omni`, for serving and removal, and resolves it under the
storage root the ledger is read from: the ledger records the identity of each
root and no location for an applied graph. Two things still bind a cluster to
its path. An outstanding deployment settles only under the canonical root that
accepted it. A named branch reads the data it inherited at the path where the
branch was created
([#1233](https://github.com/ModernRelay/omnigraph/issues/1233)). Removing a
graph deletes its recorded root. Declaring the same ID again allocates a new
incarnation.

A late file from the removed graph then lands under a root nothing opens.
It cannot block the create, become the new catalog's latest version, or be
the target of a delete aimed at the new graph. It is a leak: the ledger's
removal record may be gone when the file arrives, so nothing owns deleting
it. A scan of `graphs/` for roots the ledger does not name could report such
files. This RFC does not add one.

### Rule 3: a delete follows a published release

Today `cleanup` captures its view under process-local gates, plans,
validates that branches, heads and tags are unchanged, and deletes
([cleanup](../dev/lance-fences.md#cleanup)). The decision exists only in
that process. Between its validation and its last delete nothing in storage
says what was decided, so another process can root a commit the first is
about to drop.

The release on `main` records a floor for each branch incarnation. The
floor is a graph commit in that branch's publication order. Claims, branch
registrations and releases leave the graph head in place, so they do not
consume any of `--keep`'s graph commits. The current head always survives.
Where `--older-than` keeps a commit whose successor has an earlier timestamp,
the floor retains both. [Maintenance](../user/operations/maintenance.md)

The same release identifies the **exceptions below the floor**. A branch's
fork point and a selected merge base carry their exact origin incarnation,
graph commit and published snapshot. A merge-input tag can also retain a
snapshot solely for its unique nonce and target witness. The release keeps
the lineage needed to resolve these identities across retirement and name
reuse. A reader can distinguish a released snapshot from damage to one the
release protects. Floors only advance. Once a completed release excludes a
snapshot, a later release cannot add it back, even if its files still open.

**Ordering a release with tag creation.** Each merge already creates native
tags for its exact inputs, including a three-way merge's base. These writes
can outlive their creator. The collector therefore uses two conditional
control writes on `main` when changing a release. Only the second authorizes
new deletes. A merge still makes one graph-content publication on its target.
[Merge preparation](../../crates/omnigraph/src/exec/merge.rs) ·
[Tag ownership](../../crates/omnigraph-catalog/src/retention.rs)

1. **Prepare.** Under the current `main` writer epoch, publish a preparation
   naming the last completed release, the proposed floors and the exact
   branch and merge bases that will stay independently protected. Compute
   them from the existing collector's validated capture. An independent
   exception must already be independently eligible under the predecessor.
   A nonce-specific exception cannot become a general root. The preparation
   closes admission of new merge-input pins on snapshots losing protection.
2. **Inventory and finish.** After the preparation lands, list the native
   tags. Carry each still-live merge-input nonce and its exact snapshot into
   the final exceptions if the previous release protected that snapshot for
   this use and it would otherwise lose protection. Keep the existing
   protections for other tag kinds and their lifetimes. Check the current
   writer epoch, preparation identity and validated capture at the final
   CAS. Only then publish the completed release.
   A conflict restarts validation. A changed branch inventory or a change
   to a proposed base requires a fresh preparation. Bound the inventory and
   encoded exceptions before authorizing deletion. Incomplete lineage,
   listing or pin evidence for a protected root fails closed. A client that
   lost the response to either CAS reads back the preparation identity and
   its outcome before it retries or issues a DELETE.

After **all** its tag PUTs land, the merge reads the authoritative release
on `main` and revalidates its inputs before using them. Under a completed
release, a commit in range or an independently protected base can acquire
a fresh tag. A tag-only exception admits just the recorded nonce, snapshot
and target witness while that witness is live. During preparation the merge
may proceed only for inputs independently eligible on both sides. Otherwise
it releases its own tags and returns a retryable conflict, or the reclaimed
refusal for an input already released. A fork from history checks its source
against the completed release at its branch-row CAS. It retries a competing
preparation. A tag-only exception grants its merge no general right to fork.

A merge that validated before preparation already left its tags for the
subsequent inventory. For a newly excluded snapshot, only a nonce recorded
by that inventory can retain its pin after completion. If
the creator dies before validation, the next collector applies the same
decision. It can unlink an ungranted merge-input nonce for a released
snapshot without opening its missing pins, even if its target head is
unchanged. A duplicate PUT after unlink remains ineligible. A missing pin
of a granted tag, a protected base or another retained root still reports
a table error. The first release inventories and verifies existing roots
and tags under the upgrade conditions below. A missing legacy pin without
release evidence is an error.

**Recovery and repeated cleanup.** Every invocation first reads the current
`main` head from storage and checks its writer authority against that
version, including its admission generation on a managed graph. This check
also applies when the requested retention decision is identical to the
completed release. A displaced or never-admitted caller on a claimed root
gets `writer_fenced` before issuing any DELETE. On an unclaimed root the
epoch-zero check admits a publisher as today.

An authorized successor can finish an interrupted preparation by repeating
the inventory against the same preparation and checking its authority at
the final CAS. It can also discard that preparation by CAS, leaving the
previous completed release in effect. If the entire decision, including
exceptions, is unchanged, it publishes nothing and resumes the sweep from
the completed release. Every replay traces current roots and their shared
files. A completed release keeps its recorded pin exceptions until a
successor decision safely retires them. Deletion is justified only for
objects reachable exclusively from released snapshots. A process displaced
after authorization may finish those deletes. Retired-tree and orphan
sweeps keep their separate checks, including the clock bound in rule 2.

**Historical forks and future merge bases.** A fork at an eligible commit
still succeeds. If ancestry later selects a base that a completed release
already excluded, both a dry run and a real merge return the reclaimed
refusal before opening or tagging the base. The collector uses the same
decision before tracing a selected base. It skips that released snapshot
and continues marking all other roots. A selected base still protected
below its floor supports a real merge. Missing bytes alone never establish
that a base was released.

The distinction matters on stock 0.17.1. After two merges from `main` into
`feature`, `cleanup --keep 2` allowed a fork from the first merge. That
fork selected the earlier, reclaimed base. After five unrelated writes to
`Person`, the next cleanup exited 0 but reported a table error and removed
zero versions. The control without the fork removed four. Removing only the
fork let cleanup remove five. With a completed release recording the first
collection, the next cleanup can make progress while the fork remains.
An affected legacy graph lacks that proof. Restore the missing base or
remove the affected fork before establishing its first verified release.

### What the server reports

The chain's `writer_epoch` row is the record of a takeover. There is no
second record. `branch list --detailed` reports `writer_epoch`, which the
writer-epoch RFC adds, and one more boolean, `held`: whether the chain's
current row is the claim this process landed. `held` comes from a fresh read
of the chain's head, never from the installed snapshot. The writer-epoch RFC
serves a held branch from that snapshot, where a displaced owner still sees
its own epoch until its next publish is refused; answered from there, `held`
would be true at a server that no longer owns the branch. The read costs one
head request per branch the process holds, in a detailed listing only.
Readiness keeps its meaning.

Compare epochs only within the same graph and native branch incarnation.
A recreated branch starts a new sequence. On a managed graph the fresh
row and the handle's captured admission must match before reporting
`held: true`. An old handle in a readmitted process cannot report the new
admission's claim.

## Invariants

The contract keeps E1, E2, E4, E7, `branch:1` and `reclaim:3`.
For `reclaim:1`, cleanup protects the selected bases of its captured live
heads that remain eligible. A later fork can need an ancestor already
released. Record that qualification in the contract when rule 3 ships.
When rule 3 ships, `G2` will refuse a new sweep on a claimed root from a
displaced writer while allowing an authorized sweep of a completed release
to finish. `G5`, `G7` and `G15` keep their existing scope.
[Contract](../dev/contract.md#gaps)

Against [the architectural invariants](../dev/invariants.md):

- **2, one publication door.** Preparing and completing a release both use
  the `main` publisher. Preparation orders input admission. Completion
  makes one retention decision for the whole graph. Neither changes table
  pins, graph lineage or the accepted schema contract.
- **5, crash convergence.** The invariant lets the collector reclaim a
  staged version only when its publication authority is provably gone. This
  RFC gives a retention decision the same footing: a delete follows a
  published fact. The collector's safety property then holds for a delete
  that arrives late, not only for a run that finishes. The seven-day floor
  for a file no manifest names is unchanged, and so is the assumption about
  time it rests on.
- **6, identity is not inferred from a path.** A graph root stops being
  derived from a name and becomes a recorded identity.
- **11, bounded and observable.** After admission, the branch claim and
  control stamps fence pending writes at their storage versions. A
  displaced collector gets `writer_fenced`. Branches and tags at released
  commits receive the reclaimed refusal. Claims, stamps and control-object
  writes under a superseded admission also return a typed refusal.
- **12, one source of truth.** The branch row records its takeover. The
  completed release on `main` records eligibility below each floor. A
  collector can reconstruct the sweep after a crash from that release and
  the existing graph roots.
- **13, evidence matches the boundary.** Below.

Deny-list:

- "a job queue for state derivable from accepted manifest state, where an
  idempotent reconciler suffices": the collector becomes that reconciler. No
  queue is added.
- "process-local locks presented as distributed writer fencing": `cleanup`
  stops resting on its gates for safety. They remain contention control.
- "a cloud-only correctness fix": the claim and the release use the manifest
  put-if-absent, which local roots have, and the graph root's incarnation is
  a path. One part is narrower: the control-object stamp needs a conditional
  update, which a local root emulates, so local roots keep today's boundary
  there, as they do for the lock lease. The admission generation lives in
  the ledger, which every cluster root has, leased or not.
- "silent retries, partial results, swallowed errors, or acknowledgement
  before durable graph visibility": untouched.

Support boundaries. Rule 3 fences a history sweep through the completed
release and the invoking collector's authority check. The seven-day
orphan sweep retains the clock assumption in rule 2.
Its removal of a retired row's entry, `optimize`'s configuration commit and
the stamp-only route of `omnigraph upgrade` stay outside the publisher and
outside this RFC. The deployment operator remains responsible for excluding
raw and older writers. A raw writer can bypass the format check.

## Compatibility and reversibility

- **Storage.** The preparation and completed release use a new control-fact
  kind. Its encoding distinguishes the two states, the predecessor decision
  and the exact below-floor exceptions. An older loader
  refuses an object type it does not hold, so the row lives under a storage
  stamp raised by the stamp-only route with writers stopped. That stamp is
  at or above the branch-row stamp: below format 18 a branch create is not a
  publication on `main`, and nothing orders it against a release. The
  `writer_epoch` row gains the admission generation of its claim, under the
  same rule.
- **First release on an existing root.** Before preparing the first release,
  the deployment operator supplies the offline upgrade with an attestation
  naming the exact storage root and the evidence covering its cleanup
  history. Keep legacy writers excluded. Account for every process or
  principal that could have issued a destructive cleanup since the namespace
  was first used. An enforced storage policy that denied those deletes to
  every principal throughout that time is sufficient. Where deletes were
  possible, evidence must cover all issuers and show that every submitted
  delete, including retries, has completed or was definitively refused. A
  later owner's clean shutdown, an empty log or a successful read of a pin
  cannot settle an earlier request. Even the issuing process's storage scope
  can drain after an unanswered delete of a Lance data file.
  [Storage request classification](../../crates/omnigraph-storage/src/scoped.rs)

  Without that evidence, the upgrade refuses in-place activation
  before preparing a release or sending a delete. After attestation, the
  first inventory must open each retained manifest and verify the referenced
  files, including data and managed Blob payloads. An unreadable retained
  file blocks completion and the sweep.

  Before cutting over to a fresh prefix, deny the verifier access to the
  original prefix and verify every retained manifest and referenced file at
  the destination against a trusted backup. A named branch can read inherited
  data from the original prefix and pass verification while that prefix is
  accessible. If any retained history depends on the original path, keep using
  that root. If it is missing, stop writers, settle prior I/O and restore the
  backup at its original path. The first release at that root still requires the
  attestation above. If new history is acceptable, export from the readable
  source and rebuild at a fresh prefix with new branch ancestry and snapshots.
  [Rebuild guarantees and managed cutover](../user/operations/upgrade.md#what-an-exportimport-rebuild-preserves)
- **Layout.** Fresh bootstrap creates ledger v5. Each graph creation has its own
  physical root. Existing clusters use their originating build. There is no
  in-place conversion to v5.
- **Control objects.** Two fields, the owner's lock ID and admission
  generation, in the ledger and in the operation record, under the same
  ledger change. The lock record does not change. `state_revision` keeps its
  one meaning, and a stamp does not advance it. An older binary refuses the
  new ledger version. That drops, deliberately, the constraint that an older
  binary keeps reading `state.json`
  ([operation record](../../crates/omnigraph-cluster/src/operations.rs)).
- **Wire.** One boolean, `held`, in `branch list --detailed`. `cleanup` can
  answer `writer_fenced`. A branch create, and a merge that would tag a
  released commit, can answer the reclaimed refusal. A claim, a stamp or a
  control-object write under a superseded admission answers a typed refusal
  whose code is settled with the writer-epoch RFC. No default changes.
- **Mixed binaries.** As for every stamp raise: an older binary's open fails
  the stamp guard.
- **Revert.** A reverting build may stop advancing retention. It must
  understand the previous completed release and either finish or discard
  any pending preparation by CAS. Forks, merge-input pins and every sweep
  continue to honor the completed floors and exact exceptions. An old delete
  request can still arrive after all writers stop. Release evidence must survive
  for as long as its origin can be referenced. A graph created under an
  incarnation keeps its recorded root.

## Alternatives

| Alternative | Reason not selected |
|---|---|
| Prove that earlier owners stopped and their requests settled, this RFC's first draft | No store reports that a dead client's request will never arrive, and a stalled process can resume. None of the systems below attempts it |
| Keep the lease alone, or wait one more interval | A paused holder wakes after any interval. A store's signature window bounds a request already signed, not a writer that resumes and signs again, and it would be a promise that depends on a clock ([contract, Time](../dev/contract.md#boundary)) |
| A server-wide handoff record, or a result bound to the serving generation that a caller presents | A second authority to keep in step with the chains. The epoch only rises, so a per-branch fact already outlives the owner that made it true |
| Validate before each delete, without publishing | Today's collector. The validation is stale by the time the delete is sent. Neon closes that with a database outside the store that every owner consults, which Omnigraph does not have |
| Rely on the store to refuse or undo a delete: versioning, Object Lock, a Blob lease, a conditional delete | Support differs by backend and is absent on local roots. `object_store` exposes neither conditional delete nor a lease ID. A delete marker still hides the object. The deployment operator may add versioning as defense in depth. |
| Put the generation in every object key, as Neon does | Lance names its files |
| Refuse to declare a removed graph ID again, or mark the old root | The marker is one more object a late delete of the old root can remove, and the refusal makes a name permanent. A new root per incarnation needs neither |
| Do nothing | The server stays unfenced, `cleanup` stays safe from one process only, and a reused root stays exposed to its predecessor |

### Precedent audit

Read at the commits linked, with the storage documentation of S3, Azure
Blob, Google Cloud Storage and MinIO.

- **SlateDB.** A new writer raises `writer_epoch` in the manifest by a
  conditional create, then writes an empty object in the next WAL slot so
  the old writer's next write collides
  ([manifest RFC](https://github.com/slatedb/slatedb/blob/871b7396e87fde096ff9912ff595abef837205aa/rfcs/0001-manifest.md)).
  Its [boundary-file RFC](https://github.com/slatedb/slatedb/blob/871b7396e87fde096ff9912ff595abef837205aa/rfcs/0026-garbage-collector-boundary.md)
  states the limit: "Once GC deletes a sequenced metadata object,
  create-if-absent no longer remembers that the ID was already used." Rule 1
  and its requirement that a version stay taken.
- **Neon.** Its requirement is to "work within S3's limitation that there
  are no atomics and clients can't be fenced". It puts a generation in every
  key and sends a delete only after the index that unlinks the key is
  durable
  ([generation numbers RFC](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/docs/rfcs/025-generation-numbers.md)).
  It relies on a database outside the store and on IDs that are never
  reused. Rules 2 and 3.
- **Chroma wal3.** A deletion plan installed by compare-and-swap and read
  again before any delete
  ([README](https://github.com/chroma-core/chroma/blob/de23e66316caa9edbc571427c9d9e617a8abf458/rust/wal3/README.md)).
  Rule 3.
- **delta-rs.** Its default vacuum removes only files a committed `remove`
  names; a file no commit names goes by age
  ([vacuum](https://github.com/delta-io/delta-rs/blob/2ff032f1090e81af4939dc67b49c325fcc2d1b20/crates/core/src/operations/vacuum.rs)).
  Rule 3 and the age floor.
- **FoundationDB, Raft, Temporal and BookKeeper** cut an old owner off by
  having the storage tier itself refuse that owner's writes. An object store
  can hold the generation. It cannot play that part for any other key.
- **The stores.** None can refuse a late conditional create while the name
  is free: the condition only picks one winner. A conditional delete does
  not help for an immutable file, whose version never changes.

## Evidence and tests

### Observations on 0.17.1

The experiments used the official [0.17.1 release](https://github.com/ModernRelay/omnigraph/releases/tag/v0.17.1).

- In the two-owner MinIO trials, a cgroup OOM killed the writer (exit 137
  and an increased OOM counter). In the three-owner trial, the first writer
  received `SIGKILL`, and two successive servers acquired distinct lock IDs.
  Authenticated branch queries and commit listings supplied the rows and
  history reported above. All three runs used ordinary lease admission.
- On a file root, removing a managed graph and creating it again succeeded.
  After another removal verified absence, the fixture restored one old
  `__manifest/data/*.lance` file to simulate a late upload. The same create
  returned `graph_root_exists`. The native check includes nested objects
  when establishing absence on object storage. [Root existence](../../crates/omnigraph-cluster/src/store.rs)
- A file-root fixture seeded an orphan `accepted` optimize record before
  restart. The record was still `accepted` after readiness. The first authorized
  operation GET returned `interrupted`, persisted the terminal record and
  freed the active slot. Thus even an admitted lookup can issue a control
  write during recovery. [Operation lookup](../../crates/omnigraph-server/src/recorded_operations.rs)

### Tests for each rule

Extend the existing owners ([testing](../dev/testing.md)). Each case delays
one storage request and records its result.

| Rule | Case | Required observation | Owner |
|---|---|---|---|
| 1 | Hold the earlier owner's manifest put across its death. The successor is admitted and claims `main`. Deliver the put before the claim lands, and in a second run after it. | Before: the commit is on the branch at the first read after the claim, with its rows, ID and parent. After: the put is refused, the row is absent, and the successor's next write succeeds. | The external-writer family of [engine failpoints](../../crates/omnigraph/tests/failpoints.rs); `dst_publication_requests_get_a_definite_outcome_issue_1067` in [DST scenarios](../../crates/omnigraph-dst/tests/scenarios.rs) |
| 1 | The three-owner order: A's put is pending, B is admitted and releases cleanly, C is admitted. | B's claim took the version A's put names, so the put is refused whenever it arrives. | `dst_successor_takes_over_a_dead_owners_lease_issue_1067` |
| 1 | An owner stalls with its clock stopped, the successor claims, the owner resumes. | A listing on the owner straight after the successor's claim, before any write, reports `held: false`, and the successor's reports `held: true`. The owner's next publish answers `writer_fenced`. | Engine failpoints |
| 1 | Process A claims in generation 1 and releases. B starts its generation-2 claim and stalls before reading the branch. A reacquires as generation 3 in the same process and claims, then B resumes. Also try a generation-1 handle's publish and delayed completion. Repeat on a named branch's first write. | A's second admission durably advances both generation and epoch. B's claim and the old handle's publish are refused. The old handle's delayed completion leaves generation 3 able to publish. | Catalog in-source tests and engine failpoints |
| 1 | Restore a graph blocked at boot while a peer serves. Hold the former owner's put, preview a schema change, then apply it. In separate runs, interrupt after the schema attempt starts and reconcile by exact ID under a new admission. | Preview leaves the manifest version unchanged. The accepted intent uses the post-claim base, the schema lands once, the late put loses and the peer stays available during apply. Reconciliation proves the original commit or a competing occupant at its exact version. Missing evidence keeps the same ID outstanding without replay. | [Boot tests](../../crates/omnigraph-server/tests/boot_settings.rs) and [deployment failpoints](../../crates/omnigraph-cluster/tests/failpoints.rs) |
| 1 | A branch delete passes its check on `main` and stalls before the tombstone. The successor claims `main` and the branch. The delete resumes. | Target: the tombstone is refused, and the branch stays readable and writable at the successor. Today the tombstone lands; this is the regression for the delete's new order. | Catalog in-source tests |
| 1 | Deliver the earlier owner's ledger acceptance and operation-record write before and after the corresponding stamp. Also resume an acceptance that reads the ledger only after the stamp, and a displaced startup retrying its stamp. | Each late put loses or is refused on the current stamp. Each earlier winning update is preserved. A winning acceptance leaves startup reporting the outstanding ID. | [Cluster failpoints](../../crates/omnigraph-cluster/tests/failpoints.rs) · [Boot tests](../../crates/omnigraph-server/tests/boot_settings.rs) |
| 1 | For each control object, inject five definite conflicts and let attempt six succeed. Repeat with six conflicts whose winners still permit transfer, then call again under the same admission. Separately deliver a superseding stamp, or lose a stamp reply and read back the new stamp or the old version while the PUT is pending. | Each retry uses the winner's version. Exhaustion reports the lock disposition and produces no seventh PUT, including on reentry. A fresh admission can take over normally. A superseded handle cannot change or unlock the successor. A lost reply goes to settlement. A completed ledger stamp survives failure on the operation record. | Cluster failpoints · Boot tests |
| 1 | Kill a server after it accepts a deletion. After settling prior I/O and transferring ownership, try serving, direct apply, recovery under a different ID and recovery without the required grant. Then reconcile the exact ID under a fresh lock, transfer ownership and serve again. Separately run direct apply on a settled cluster after shutdown. | None of the first four attempts changes the ledger or deletes data. The authorized reconciler stamps the original outstanding record, completes the deletion and returns its receipt. The successor observes the same result. Direct apply stamps under its own lock and publishes one result. | Cluster failpoints · Boot tests |
| 1 | Cleanly shut down server A. Run an authorized direct CLI `load --claim` under admission B to add a known row on `main`. Try to start a server while B's unleased lock is retained. After B exits and its I/O settles, exclude concurrent admissions and unlocks, unlock B by exact ID, then start server C. | The first restart reports `state_lock_held` and leaves B's lock and stamp intact. Check each owner's ledger pair and the corresponding generation on `main`. The three lock IDs are distinct and the generations consecutive. The ledger's `state_revision` stays constant. C reads B's row and can publish the next write. | [CLI direct S3 journey](../../crates/omnigraph-cli/tests/integration/cli_cluster_e2e.rs) |
| 1 | Race the first operation-record create with takeover in both orders. Also boot with a foreign or malformed record. | The winning operation survives when its create arrives first. When the successor creates first, the old create loses. Foreign or malformed bytes are preserved, recorded operations refuse and a healthy graph answers a query. | Cluster in-source tests · Boot tests |
| 1 | Hand off a fresh S3 bootstrap receipt. In a second run change the ledger version between receipt verification and stamping. | The first handoff preserves the original result and serves with the successor's stamp. The changed ledger prevents the second handoff from serving, and replaying the receipt grants no admission. | [Bootstrap tests](../../crates/omnigraph-cluster/src/deployment/bootstrap.rs) |
| 1 | Deliver a copy of a conditional tag create after the proposal's tag was removed. | The dropped proposal stays unaddressable by its commit ID and cannot be published. | Catalog in-source tests |
| 2 | Remove a graph and declare it again. Then deliver a file, a `__manifest` version and a delete, each from the old root's lifetime. | The create succeeds under a new root. The new graph's head, rows and objects are unchanged. | Cluster in-source tests |
| 2 | Hold a writer between upload and manifest publication. Vary store modification time and collector time independently, including an observed age of exactly seven days and a fresh upload with the collector more than seven days ahead. If the sweep selects the file, delay its DELETE until after the writer publishes. | At up to seven days the sweep selects no such file and the committed rows can be read. Beyond the bound, record both timestamps and show that delivering the selected DELETE makes the committed data file unreadable. | Collector tests |
| 3 | On a root whose `main` is claimed, a process never admitted, and an owner displaced by that claim, each run `cleanup`. | `writer_fenced` before any delete. Every object is present. | The collector family of engine failpoints |
| 3 | A collector publishes its release and stalls. A branch create at a released commit is tried. The collector's deletes then land. | The create is refused. After the deletes, every pin of every retained `__manifest` version on every live branch opens. | Collector tests; engine failpoints |
| 3 | Race a release with a branch create at a commit the release would drop. | One lands first. The other reloads, and is refused or plans again. | Engine failpoints |
| 3 | Publish only control facts on `main` after the head commit. Run `cleanup --keep 1`, fork the head by its commit ID, then run `cleanup` twice more on the idle graph. | The fork succeeds. The retained commits are the same after each run, and the later runs publish no release. | Engine integration, `merge_cleanup` |
| 3 | Validate a tag just before preparation. Separately deliver a tag after the post-preparation inventory, kill its creator before the floor read, and replay its PUT after unlink. Keep the target head fixed. | The first nonce survives completion and all its pins open. The ungranted nonce on the released input never becomes a root. A restarted collector removes it and reclaims unrelated versions in the same table with no error. | Catalog in-source tests and engine failpoints |
| 3 | Merge `main` into `feature` twice, clean with `--keep 2`, fork from the first merge, then make five unrelated writes to the same table. | The fork opens. Dry-run and real merge report the released base before opening its pins. With the fork still present, the next confirmed cleanup reclaims obsolete versions and reports no table error. A missing pin for a separately retained base still fails closed. | DST scenarios and engine integration, `merge_cleanup` |
| 3 | Advance both branches around a selected merge base, run `cleanup --keep 1`, reopen, and run the real three-way merge. | The release names the below-floor base as an independent exception. The merge can tag it and publishes both branches' changes. | [Existing repeated-merge regression](../../crates/omnigraph/tests/integration/merge_cleanup.rs) |
| 3 | Interrupt cleanup after preparation and separately after completion but before the first DELETE. Run the same policy without any graph writes, first from a displaced caller and then from the successor. | The displaced caller deletes nothing. After preparation, the successor repeats the inventory before completing. After completion it rechecks its authority, resumes the sweep and makes no redundant release publication. | Collector failpoints and DST |
| 3 | Hold a collector's delete across shutdown. Start a build that has reverted rule 3, try a fork at the released commit, then deliver the delete. | The fork is refused by the floor the reverted build still enforces. | Engine failpoints |
| 3 | Upgrade a legacy root whose storage policy excluded destructive cleanup from creation. Supply the root-specific attestation with all legacy writers excluded. | The first release completes after the retained manifests, data and managed Blob payloads verify. | Upgrade tests and collector failpoints |
| 3 | Hold a legacy cleanup DELETE of a retained data file across a later owner's clean shutdown. Repeat with a managed Blob payload. Try the first release without attestation while the pin opens, then deliver the delete and account for its completion before retrying with attestation. | Without attestation the upgrade prepares no release and sends no delete. After settlement the manifest still opens, but verification identifies the missing file. No release completes and the collector issues no delete. | Upgrade tests and collector failpoints |

DST checks that every pin and referenced file of every retained snapshot
opens after any ordering of preparations, tag PUTs, completions, crashes,
forks and late deletes. A table with a proved released merge base still
reclaims other obsolete versions. The storage-cost golden must cover the
preparation, tag inventory and completion for a changed release, the
authority read for an unchanged release, the per-graph claim and the
fresh read behind `held`.

When `GraphOperation` gains its ledger stamp, add two labeled cases to the
DST storage-cost golden. `DirectGraphAdmission` measures fresh admission
for a direct CLI command on a managed graph. `DirectGraphAdmissionReuse`
measures reopening under that admission on the same root in the same command.
Measure the cluster storage adapter's calls, including versioned reads and
conditional writes. On an uncontended transfer assert one conditional
stamp PUT to `__cluster/state.json` and zero additional stamp PUTs on
reuse. Measure the branch claim separately. The implementation PR records
the measured counts in [the golden](../../crates/omnigraph-dst/cost_table.txt)
and explains the new rows. [Cost test ownership](../dev/test-ownership.md#dst-storage-cost-golden)

The rules ask two things of a store: put-if-absent, which Lance's commit
path already requires for concurrent writers
([object stores](https://lance.org/guide/object_store/)), and, for the
control objects, a conditional update. The MinIO trials above stay as
recorded observations of a branch nobody claimed.

Lance surfaces reviewed: the published transaction specification's commit
protocol with its Overwrite and UpdateConfig compatibility rules, the branch
and tag format, file naming in the storage layout, and, for the pinned
13.0.0, the fences under
[catalog publication](../dev/lance-fences.md#catalog-publication),
[manifest request resolution](../dev/lance-fences.md#manifest-request-resolution)
and [cleanup](../dev/lance-fences.md#cleanup). This RFC relies on no Lance
behavior those fences do not already pin.

### Native S3 qualification

In addition to normal graph access, boot and takeover need `s3:GetObject`
on the control objects and lease records and `s3:ListBucket` for lease
observation and confirmed absence. The serving role uses these conditional
`s3:PutObject` requests under `__cluster/`.

| Object | Required write |
|---|---|
| `lock.json` | Create with `If-None-Match: *`. Acquisition from a released or superseded owner and clean release both use `If-Match` on the ETag read. A successful release leaves a released marker at the key. |
| `lease/<lock-id>/beat-<seq>.json`, `lease/<old-lock-id>/superseded.json` | Create with `If-None-Match: *` to renew a lease or initiate ordinary takeover, respectively. |
| `state.json` | Replace the existing ledger using `If-Match` on its ETag. Fresh bootstrap alone also needs create-if-absent permission. |
| `operations.json` | On confirmed absence, create with `If-None-Match: *`. Stamp a valid existing record with `If-Match` on its ETag. Both writes are boot requirements even when no recorded operation is requested. |

Lease maintenance also uses `s3:DeleteObject` under `__cluster/lease/*`.
After acknowledging beat `n`, the owner prunes beat `n−2` when it exists.
On clean shutdown it stops renewal, lists and deletes its lease directory's
contents, then issues a delete for the exact `lease/<lock-id>` key. A
returned pruning error leaves the beat acknowledged. A returned directory
cleanup error is logged and the checked release of `lock.json` still runs.
Repeated pruning failures grow the live owner's directory. A successor
lists the whole directory on each observation. Beats left after a clean
release are inert. Takeover intentionally retains the predecessor's
directory and supersession marker.
[Lease renewal](../../crates/omnigraph-cluster/src/lease.rs) ·
[Checked release](../../crates/omnigraph-cluster/src/admission.rs) ·
[Lease cleanup](../../crates/omnigraph-cluster/src/store.rs)

Qualify the effective serving role with conditional writes on the keys
above and lease cleanup scoped to `__cluster/lease/*`. Keep deletion of
`lock.json`, `state.json` and `operations.json` denied for that role.
Use a fresh prefix for each trial. Run any required administrative
ownership transfer in the deployment recovery case under its own role.

- Boot with recorded operations disabled, first with an absent operation
  record and then with a valid existing record. Verify both stamps and
  readiness in each run. Let a lease reach beat 2, verify beat 0 disappears,
  and cleanly release it. Verify the owner's current lease keys are gone
  and `lock.json` holds its released marker.
- Repeat with access denied only for lease deletion. After S3 refuses the
  prune, verify a later beat succeeds and beat 0 remains. A clean shutdown
  must report the cleanup warning, leave the beats visible, and still
  publish its released lock marker.
- Deny creation of the supersession marker on a held, silent lease.
  The successor must report a permission failure before acquiring the lock
  and leave both stamps intact. Separately deny the conditional PUT on a
  valid operation record. The ledger keeps its completed successor stamp,
  the operation record keeps the predecessor stamp, and startup reports a
  permission failure before readiness.

The deployment operator owns hosted IAM policy, rollout order and
qualification with the deployed serving role. It qualifies clean boot even
with recorded operations disabled and qualifies takeover before enabling
it. Omnigraph owns the native request contracts and their AWS tests.

**Manual release qualification.** The implementation must add one
explicitly invoked, ignored test named `native_aws_s3_takeover` in the
[CLI real-server journey](../../crates/omnigraph-cli/tests/integration/cli_cluster_e2e.rs),
using the [cluster S3 suite](../../crates/omnigraph-cluster/tests/s3_cluster.rs)
for storage assertions. Before publishing the first release that qualifies
AWS takeover, and when its lock, stamp or claim protocol changes, the
release maintainer runs it from the candidate commit on a Unix host with a
real AWS S3 test bucket in `OMNIGRAPH_S3_TEST_BUCKET` and roles provisioned
for the permission trials. Once the proposed test lands, the command is

```bash
set -euo pipefail
cargo build --release --locked --target-dir target -p omnigraph-server --features aws
env "CARGO_BIN_EXE_omnigraph-server=$PWD/target/release/omnigraph-server" \
  cargo test --release --locked --target-dir target -p omnigraph-cli --test integration \
  cli_cluster_e2e::native_aws_s3_takeover -- --exact --ignored --nocapture \
  2>&1 | tee native-aws-s3-takeover.log
grep -Eq '^test result: ok\. 1 passed; 0 failed; 0 ignored;' native-aws-s3-takeover.log
```

The test must assert that every permission trial and crash ordering ran
and report each result. A missing bucket or role, a skipped case, or a
fallback to local storage or an emulator fails qualification. Keep the log,
verified upstream AWS endpoint and region, candidate commit, case outcomes
and S3 request IDs with the release qualification record. The existing RustFS CI
job exercises the emulator. [CI workflow](../../.github/workflows/ci.yml)

For the three crash cases, hold the outgoing conditional request in a test
fixture outside its sender. Once the fixture has the full request, kill the
server with `SIGKILL`, wait for its exit, and let the successor acquire the
normal lease. At the specified point, forward the original signed request
to S3 while its signature is valid. Record the key, precondition and S3
response. A losing PUT must fail its precondition on that key. An
authentication or transport error fails the test. A configured qualification
run fails if any case skips or uses an S3-compatible emulator.

1. **Branch publication.** Seed acknowledged commits on `main` and a peer
   branch. Hold A's next manifest PUT. In one run deliver it before B's
   claim lands. B's first authenticated read must show A's new row. Verify
   that A's commit is the head of `main`, occurs once in history and has
   the original head as its parent. In a second run deliver it after the
   claim. S3 rejects the stale create, `main` retains its original graph
   commit and the row is absent. B's next write succeeds. In both runs
   verify the acknowledged rows and ancestry on both branches and the
   peer's original head.
2. **Deployment acceptance.** In a separate run hold A's conditional PUT
   accepting deployment D. If it wins before B's ledger stamp, ordinary
   startup reports `cluster_deployment_outstanding` and cannot serve.
   After the documented recovery checks, reconcile D by exact ID and
   verify its retained input and result on restart. If B stamps the clean
   ledger first, S3 rejects A's PUT, D is absent and B serves.
3. **Crash between stamps.** Start with both records stamped `(A, 1)`,
   where A is the lock ID. Hold A's PUT adding a known operation ID to the
   valid record and kill A. Let S3 commit B's `state.json` stamp, hold
   its successful reply in the fixture, and kill B before it can send
   its `operations.json` stamp. Verify the fixture saw no operation PUT
   from B and read the objects directly. The ledger must contain
   `(B, 2)` and the operation
   record must still contain `(A, 1)`. Admit C.
   In one run, park C after it stamps the ledger and reads the operation
   record. Deliver A's PUT, wait for S3 to accept it, then release C.
   C's first operation stamp conflicts. C rereads and preserves the operation
   exactly once under its original ID. In the other run deliver A's PUT
   after C's stamp. S3 rejects it and the ID stays absent. Inspect the
   durable record before any status lookup can settle it. In both runs
   assert that `state.json` and `operations.json` each contain `(C, 3)`,
   the ledger's deployment history and `state_revision` survived, and C
   can serve a graph write after claiming `main`.

### Findings outside this decision

The survey behind the inventory also found the following. None follows from
the three rules, and none is a prerequisite for them. Each needs its own
issue; two have one. The startup refusal can land first.

| Finding | Evidence and acceptance test |
|---|---|
| **Startup refusal** | **Reproduced on file roots.** Invalid `OMNIGRAPH_SHUTDOWN_GRACE_SECONDS` and an occupied listener port each caused exit 1. After correcting the setting or freeing the port, the next start returned `state_lock_held`. Validate pure options before acquisition. For a completed bind refusal, release the exact lock when no work could have escaped. Both corrected starts must succeed without administrator action. Interrupt startup separately to verify retention when effects are uncertain. [Entrypoint](../../crates/omnigraph-server/src/main.rs) · [Boot tests](../../crates/omnigraph-server/tests/boot_settings.rs) |
| **Missing ordinary write receipt** | **Reproduced on a file root.** Drop an authenticated insert's successful response, publish an unrelated write, retry. The unguarded retry added a second row and commit. The head-guarded control returned 412 and retained one row, without identifying its original commit. Preserve this distinction in any request-ID design and test across restart. [G7](../dev/contract.md#gaps) · [Issue #513](https://github.com/ModernRelay/omnigraph/issues/513) |
| **Merge cleanup by name** | **Source finding.** The engine releases the source gate after capture, while the target merge is still running. Optional deletion later resolves the name. Advance the source before target publication, and separately recreate its name at the captured head before cleanup. Preserve both changed sources and the merge outcome. Delete an eligible source only if its incarnation and head still match the original capture at deletion. Include `already_up_to_date`, whose `commit` is null. [Merge failpoint tests](../../crates/omnigraph/tests/failpoints.rs) · [Served merge tests](../../crates/omnigraph-server/tests/integration/data_routes.rs) |
| **Abandoned graph transition** | **Source and existing unit test.** In the public embedding API, a dropped or expired closed same-view ticket can leave inventory reporting `wait_for_transition`. Require status to distinguish a live owner from a graph needing intervention. An expired ticket must never reopen the view and a healthy neighboring graph must stay queryable. [Registry and tests](../../crates/omnigraph-server/src/registry.rs) |
| **Unsettled maintenance** | **Source finding.** Four unresolved publications can block a fifth optimize on another graph. Today's refusal includes graph names, IDs and resolution progress from the cluster-wide record. Restart with four and test with two maintainers whose grants cover different graphs. Preserve the capacity refusal and disclose details only for records the caller may inspect. An unchanged settlement head keeps the outcome in doubt. Verify a settling publication frees the slot. [Record and limits](../../crates/omnigraph-cluster/src/operations.rs) · [Admission diagnostic](../../crates/omnigraph-server/src/recorded_operations.rs) |
| **Deployment interruption** | **Source finding.** Kill the process just after acceptance, including with an accepted deletion that has removed no files. Restart must refuse serving until exact-ID reconciliation and ownership transfer. Separately, fail the live process's achieved-snapshot read after the result is durable. Verify containment closes admission on healthy peers too. After ownership transfer, verify the original receipt without replay and check active bindings and permissions with a blocked peer under both boot policies. [Deployment failure windows](../../crates/omnigraph-cluster/tests/failpoints.rs) · [Boot and activation tests](../../crates/omnigraph-server/tests/boot_settings.rs) |
| **Unbounded traversal working memory** | **Documented G15.** Cold adjacency builds are single-flight per handle and cache entries are capped by count. Construction and retention still lack byte bounds. Exercise one large cold traversal and successive historical ones under a fixed memory budget. Require a bounded answer or refusal and a successful query on a neighbor. This finding does not identify the workload behind the injected OOM. [G15](../dev/contract.md#gaps) · [Issue #724](https://github.com/ModernRelay/omnigraph/issues/724) |

## Rollout

The first implementation PR for [issue #1589](https://github.com/ModernRelay/omnigraph/issues/1589)
delivers step 1 on freshly bootstrapped clusters. Its recovery tests cover bounded stamp retries and a crash
after the ledger stamp lands and before the operation-record stamp is sent.

1. **The control-object stamp**, under a new ledger version. It comes first
   because it issues the admission generation that step 2 records. Serving,
   direct graph operations (including maintenance), direct apply and
   exact-ID recovery must all acquire their ledger stamp before the
   generation becomes a write precondition.
2. **The claim reaches the server.** Phases 2 and 3 of the writer-epoch RFC
   ([rollout](2026-11-09-writer-epoch-fence.md#rollout),
   [issue 1528](https://github.com/ModernRelay/omnigraph/issues/1528)). This
   RFC adds the claim's admission generation and `held` in the same step.
   From here a takeover of `main` is complete before its graph becomes
   writable. The release maintainer records the candidate's passing
   [native S3 qualification](#native-s3-qualification) before publishing
   AWS takeover support. The deployment operator then qualifies the
   deployed serving role before enabling takeover.
3. **The graph root's incarnation.** Fresh clusters use ledger v5. The recovery
   test removes and recreates a graph, then delivers its predecessor's data PUT,
   manifest PUT and DELETE. The successor retains its files, rows and head and
   accepts another write.
4. **The release and the collector as its reconciler**, at or above the
   branch-row stamp. With step 2, a displaced collector is refused on a
   claimed root. Without it, the release still orders the deletes against
   branch create and tags.

   The collector now checks its authority against a fresh read of `main`
   before inventory and again before the first sweep effect, including an empty sweep.
   A displaced handle or a handle that never held the claim is refused.
   The next increment must order historical forks and merge pins against a
   durable release before its completion can authorize deletes.

`implementation` moves to `in-progress` when the first of steps 1, 3 and 4
lands, and to `complete` when all three have. Step 2 moves the writer-epoch
RFC's field, not this one's. The support boundary in the invariants and
`G2` change with step 4.

## Unresolved questions

- **Who claims a branch other than `main` after a restart.** The
  writer-epoch RFC leaves this open
  ([unresolved questions](2026-11-09-writer-epoch-fence.md#unresolved-questions))
  and requires every claim to be explicit. Until it is settled, a restarted
  server's takeover is complete on `main` only. This RFC's preference is
  that the admitted lock holder claims a branch at its first write there:
  the lease already decides which server owns the cluster, and an
  orchestrator then has nothing to remember per branch. That RFC's
  maintainers decide.
- **How an orchestrator reads a startup refusal.** The caller actions for
  contention and supersession are defined above. The transport for their
  codes (exit status, termination message or structured output) is open.
- **The order of a branch delete.** Whether the deleter claims the branch,
  publishes the retired row on `main` and only then tombstones, so that the
  delete follows a fenced decision. The branch-row RFC's maintainers decide.
- **Encoding and cost of the release.** Choose a bounded representation on
  `main` for per-incarnation floors, independently retained snapshots and
  nonce-specific exceptions. Measure tag inventory and the two control
  writes under the expected branch and merge workload before accepting the
  storage format.
- **The orphan sweep's assumption about time.** Whether to remove it, by a
  check the writer makes before its commit or by a published sweep cutoff.
- **Late files under a retired root.** Whether to add the scan that reports
  them.

## Decision log

- 2026-11-29: Proposed the writer-handoff cutoff after observing both arrival
  orders on 0.17.1. The other recovery gaps are recorded with their evidence
  and test owners. The existing storage RFC continues to govern lease takeover.
- 2026-11-29: The three-owner trial showed why a clean intervening release
  cannot anchor a cutoff. Require proof across prior owners, revalidate
  admission after exclusion, and bind completion to the serving generation.
  Include interrupted fencing, deployment recovery and managed-root reuse
  in qualification. A branch-head guarantee must name its exact scope.
- 2026-11-29: Replaced the proof-based handoff with three rules, after reading
  how SlateDB, Neon, Chroma wal3, Delta Lake, Iceberg, FoundationDB, Raft,
  Temporal, BookKeeper and the object stores treat an earlier owner. This
  supersedes the two entries above where they require proof across prior
  owners, completion bound to the serving generation, and a fence a new owner
  resumes. A completed takeover is the writer epoch's claim. `cleanup`
  publishes a release before it deletes. A graph root carries its
  incarnation. The successor stamps the two control objects.
- 2026-11-29, from review of the RFC PR. Each change with what it corrects.
  A claim, a stamp and every control-object write are bound to an admission
  generation: a fenced owner can claim again, and a resumed writer reads its
  successor's version. The claim precedes a graph becoming writable, not
  boot. A claim on `main` does not cover a delete an earlier owner had
  begun. A floor is a graph commit, not a `__manifest` version. A tag's
  creator reads the floor after its tag exists. The sentence that nothing
  roots a released version again is withdrawn for merge bases. A floor
  survives a revert. `held` comes from a fresh read of the chain. The orphan
  sweep's assumption about time is stated. The refusal of a never-admitted
  `cleanup` is scoped to a claimed root.
- 2026-11-29, after replaying cleanup with the historical fork still live.
  Keep the fork available and use the completed release to identify a
  reclaimed base before tracing it. Preserve eligible merge bases and
  in-flight inputs through a preparation followed by a tag inventory and
  one completed decision. A fresh owner can finish either interrupted
  step. Bind the claim fast path to the admission, take the graph claim
  before schema-intent capture, and allow an authorized exact-ID
  reconciler to take over the control stamp.
- 2026-11-29: The admission generation lives in the ledger's stamp and is
  issued by taking it over. `state_revision` stays a count of changes to the
  ledger's deployment content, and the constraint that an older binary
  keeps reading `state.json` is dropped. The stamp therefore ships first.
  The boundary with an orchestrator scopes evidence-free succession to a
  leased S3 server and records the deployment operator's recovery obligations.
- 2026-11-29. Accepted the recovery contract within the stated support
  boundaries. Implementation starts with the ledger and operation-record
  stamps. Automatic claims on named branches and a change to branch-delete
  ordering remain decisions for their respective RFCs.

---
rfc: "2026-11-29-server-state-transitions-and-recovery"
title: "Server state transitions and recovery"
track: maintainer
status: draft
implementation: not-started
authors:
  - aaltshuler
created: 2026-11-29
updated: 2026-11-29
discussion: https://github.com/ModernRelay/omnigraph/issues/1589
supersedes: []
superseded_by: []
blocked_on:
  - "A command or route that claims a branch, and the server's claim of `main` after admission: phases 2 and 3 of 2026-11-09-writer-epoch-fence (issue 1528)."
  - "The decision, with the maintainers of 2026-11-09-writer-epoch-fence, on who claims a branch other than `main` after a restart."
  - "A storage stamp and upgrade route for the release row, and a ledger change that records each graph's root, each with its own compatibility design."
  - "The admission generation: where the cluster lock keeps a number that rises with each admission and survives release, on leased and unleased roots."
  - "The order of a branch delete's publications, decided with the maintainers of 2026-11-19-branch-row-in-the-catalog."
---

# RFC: Server state transitions and recovery

## Summary

An object store checks no owner on a request. A server that replaces another
cannot prove that the earlier owner has stopped, or that every request it
sent has arrived. This RFC proposes that Omnigraph never needs that proof.
Three rules make the effects an earlier owner can still cause either lose,
land where nothing reads them, or stay harmless at any delay:

1. **The new owner writes first.** Its claim takes the next version of the
   chain the earlier owner could still win, and raises the writer epoch. A
   claim is bound to the cluster admission that made it, so an owner that
   lost its admission cannot claim again.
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
incarnation, and `cleanup` publishes its release before it deletes.

Unchanged: ordinary readiness, the version CAS and the writer epoch's check.
The lock lease still decides who is admitted, and gains one number. Nothing
waits for an earlier owner. Two cases stay outside the rules and are stated
where they arise: the sweep of files no manifest names still rests on an
assumption about time, and a branch delete an earlier owner had begun can
still finish.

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

| Situation | What a caller or operator sees |
|---|---|
| A replacement server reports ready. | As today. `/readyz` says the process can serve. It says nothing about an earlier owner. |
| A caller needs an earlier owner cut off from a branch. | It reads the branch's `writer_epoch` and `held` in `branch list --detailed`. `held: true` means a fresh read of the chain shows the claim this process landed as its current epoch. From that version on, no publish by an earlier owner lands on the branch, and an owner whose admission was superseded cannot claim it again. |
| The earlier owner's commit arrives late. | Before the claim lands it is a commit of the earlier generation, and the first read after the claim shows it. After the claim it is refused, and the earlier owner's next publish answers `writer_fenced`. |
| A displaced process runs `cleanup` on a root whose `main` is claimed. | Its release is refused `writer_fenced` and it deletes nothing. A run that had already published its release may finish at any delay. On a root nobody has claimed, a release refuses no one. |
| A branch is created at a commit a release dropped. | Refused, as a read of a reclaimed commit is today. The current head is never released. |
| A graph is removed from a deployment and declared again. | It gets a new root. A file that arrives late under the old root neither blocks the create nor appears in the new graph. |
| The earlier owner's deployment acceptance or operation-record write arrives late. | On an object-store root the store refuses it once the successor has stamped the object. |

The server claims the `main` of a graph before that graph becomes writable:
at boot, or when an online deployment opens it later. Who claims any other
branch after a restart is [unresolved](#unresolved-questions); until that
branch is claimed its takeover is not complete and `held` is false there.

Operator obligations do not change. One mutation-capable writer process per
cluster stays the supported topology (`G2`), and excluding raw and older
writers stays the operator's job. Deployment recovery is as documented in
[Inspect and recover a deployment](../user/clusters/index.md#inspect-and-recover-a-deployment).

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
claim wakes after its successor has claimed. The cluster lock therefore
gains an **admission generation**, a number that rises with every admission
and survives release. A claim made under a cluster admission records its
generation in the row, and is refused, typed, on every attempt whose loaded
row records a higher one. The comparison is on the chain the claim swaps
on, so the version CAS orders it as it orders the epoch. An owner whose
admission was superseded cannot raise an epoch its successor has claimed. On
a branch the successor has not yet claimed it still can, and that branch's
takeover is not complete. A standalone root has no admission; a claim there
stays an operator's decision, as the writer-epoch RFC has it.

**The claim precedes writability.** A graph becomes writable at boot, or
later, when an online deployment opens a graph that was blocked or is new
([server deployment](../../crates/omnigraph-server/src/deployment.rs)). The
claim of its `main` is a prerequisite in both places, before the handle is
installed and under the same admission.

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

**An interrupted takeover** has no state of its own. Each claim is one
publication. A successor that dies after claiming some branches leaves each
of them at an epoch no process holds, where every writer is refused until
the next claim, and leaves the rest unclaimed and visibly so. The next owner
claims again. Nothing is resumed.

**Control objects.** The ledger, `__cluster/state.json`, and the operation
record, `__cluster/operations.json`, are each written by a conditional put
against the version the writer read
([ledger](../../crates/omnigraph-cluster/src/store.rs),
[operation record](../../crates/omnigraph-cluster/src/operations.rs)). After
admission and before it serves, the successor writes each object once,
conditionally, recording its lock ID and admission generation. A write the
earlier owner already sent then fails its precondition. A write it builds
afterwards reads the successor's version, so the precondition alone would
pass: deployment acceptance checks admission before it reads the ledger
([deployment execution](../../crates/omnigraph-cluster/src/deployment/execution.rs)).
Every write of a control object therefore requires that the version it read
names the writer's own lock ID, and is refused before its put otherwise. A
stamp is refused when the object records a higher admission generation, so
a displaced startup cannot stamp over its successor.

The lock ID is in the object because an object's version can be a digest of
its bytes: a rewrite of identical bytes would leave the earlier owner's
precondition true. The successor reruns
admission on what it wrote over. An acceptance of the earlier owner that
landed before the stamp is part of the recovered ledger and leaves its
deployment outstanding, as today. A local root's conditional update is a
read, a compare and a put
([Storage outcomes per operation and restartable ownership, §7](2026-10-19-storage-outcomes-and-restartable-ownership.md#7-restartable-ownership-the-lock-lease)),
so local roots keep today's boundary for these two objects.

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

It is also the one delete these rules do not make safe at any delay. A
writer that uploads a file, stalls for longer than the floor, and then
commits the version that names it publishes a pin to a file the sweep may
have removed. Nothing in storage makes an aged file ineligible for
publication once the sweep has selected it. The guarantee is stated to
match: rules 1 and 3 hold at any delay, and the orphan sweep holds while no
write spans seven days between a file's upload and the commit that names
it, as today.

**The graph root** is the exception. Its path is derived from the graph ID
([cluster store](../../crates/omnigraph-cluster/src/store.rs)), so removing
a graph and declaring it again reuses every name under it. This RFC makes
the root a recorded identity. A graph created after the change gets
`<storage>/graphs/<id>.<incarnation>.omni`, with the incarnation minted at
creation and recorded in the cluster ledger beside the graph. An existing
graph keeps the root it has, recorded as it is. Removal deletes the recorded
root, as it deletes the derived one today, and a later declaration mints a
new incarnation.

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

The decision becomes a publication. A **release** is a control fact on
`main` that records, for each live branch, its **floor**: the graph commit
before which that branch's history is released.

The unit is the graph commit, as `--keep` counts
([maintenance](../user/operations/maintenance.md)), not the `__manifest`
version. A version that publishes no commit (a claim, a branch row, a
release) carries the commit of the head before it. So the current head is
never before a floor, however far control facts have advanced the chain,
and no control fact counts toward `--keep`. A run whose floors equal the
published ones publishes nothing, so repeated cleanup of an idle graph
retains the same commits.

- Only the publisher writes it, so it asserts the epoch of `main` like every
  publication there. On a root whose `main` is claimed, a displaced or
  never-admitted process is refused before it deletes anything. On a root
  nobody has claimed the assertion refuses no one, as for every publication
  at epoch 0; the release then only orders the deletes against the roots
  below.
- A floor never moves back for a branch incarnation, and a revert does not
  remove it ([compatibility](#compatibility-and-reversibility)).
- A branch create at a released commit is refused. A create is a
  publication on `main` at or above format 18, so the version CAS orders it
  against the release: whichever lands second reloads and sees the other.
- A tag is not a publication. Merge pins its inputs with Lance tags written
  beside the publisher
  ([retention](../../crates/omnigraph-catalog/src/retention.rs)), and such a
  tag can land between the collector's inventory and its delete
  ([writes](../dev/writes.md)). So each side writes first and reads second.
  The collector lists tags after its release is published and retains what
  they name. A tag's creator reads the published floors after its tag
  exists, and withdraws the tag and refuses when the tagged commit is
  released. Whichever ran second sees the other.
- The collector marks from published floors, never from a private plan: the
  commits at or after each floor, plus what it retains before one today (the
  selected merge bases, tagged snapshots and a branch's base). It deletes
  only what is unrooted under floors it read from a published version.

A delete may then arrive at any delay, twice, or from a collector that has
since been displaced. After a release, no publication makes a released
commit readable state again: a new commit pins a new table version or
carries its parent's pin, a new branch starts at or after a floor, and a new
tag before a floor is withdrawn. The DST oracle under tests states the
consequence: every pin of every retained commit opens.

**A merge can still select a released base.** The collector retains the
merge base of each pair of live heads. A fork from a retained commit of one
branch can have, as its base with another branch, a commit that branch
released before the fork existed. The fork is permitted and opens. A merge
that selects the released base is refused as reclaimed. This is today's
behavior, reproduced on 0.17.1: `main` merged into `feature` at two of its
commits, `cleanup --keep 2`, a fork from the first merge, `merge-base`
selecting the earlier `main` commit, and the dry-run merge answering that a
historical published dataset version was reclaimed. So the clause of
`reclaim:1` that `cleanup` never removes a commit needed as a merge ancestor
holds for live heads only, and the contract has no gap row for the rest. The
refusal is loud and reads no deleted file, so a late delete stays safe.
Whether a release should also retain the base of every retained commit is an
[unresolved question](#unresolved-questions).

A floor is a prefix of a branch's commits. `--keep` already selects one.
Where `--older-than` would drop a commit after one it keeps, because
manifest times are not monotonic in the version, the release keeps both. The
cutoff is still chosen by a clock, as today; what changes is that the choice
is durable before its first effect, and the collector becomes an idempotent
reconciler of published state.

Two things stay as they are. A retired branch's tree already follows a
publication, its retired row. A file no manifest names is still swept by
age, under the assumption rule 2 states.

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

The epoch only rises, so the statement outlives the owner that made it true.
A later owner that claims raises the epoch again, and one that does not
claim cannot publish there. No result is bound to a serving generation and
none is presented with a request. A caller that recorded an epoch before a
takeover can also compare numbers: any higher epoch means every owner at or
below the recorded one is cut off.

## Invariants

Contract: keeps E1, E2, E4, E7, `branch:1` and `reclaim:3`, and `reclaim:1`
as far as it holds today: rule 3 records where a merge ancestor is not
retained, a difference with no gap row. As a draft it closes no gap.
Implemented, it changes `G2`: a displaced writer can no longer start a
`cleanup` on a claimed root, and one whose release it had published finishes
harmlessly. The server's claim of `main` is the writer-epoch RFC's change to
that row. `G5`, `G7` and `G15` are untouched
([the contract](../dev/contract.md#gaps)).

Against [the architectural invariants](../dev/invariants.md):

- **2, one publication door.** The claim and the release are control facts
  published through the publisher. Neither changes a `table` row or the
  schema contract, and neither is a per-table publication.
- **5, crash convergence.** The invariant lets the collector reclaim a
  staged version only when its publication authority is provably gone. This
  RFC gives a retention decision the same footing: a delete follows a
  published fact. The collector's safety property then holds for a delete
  that arrives late, not only for a run that finishes. The seven-day floor
  for a file no manifest names is unchanged, and so is the assumption about
  time it rests on.
- **6, identity is not inferred from a path.** A graph root stops being
  derived from a name and becomes a recorded identity.
- **11, bounded and observable.** Nothing waits and no timer bounds an
  earlier owner. Each refusal is typed: `writer_fenced` for a displaced
  collector, the reclaimed refusal for a branch or a tag at a released
  commit, and a refusal of its own for a claim, a stamp or a control-object
  write under a superseded admission.
- **12, one source of truth.** The chain's row is the only record of a
  takeover, and `held` is derived from it. A floor copies nothing: once its
  versions are deleted it is the only record that they were released.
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
  there, as they do for the lock lease. The admission generation must exist
  on every root, leased or not; where it lives is a gate on acceptance.
- "silent retries, partial results, swallowed errors, or acknowledgement
  before durable graph visibility": untouched.

Support boundaries. Once rule 3 lands, the collector's deletes follow a
fenced publication and leave the list of writes the epoch does not fence.
Its removal of a retired row's entry, `optimize`'s configuration commit and
the stamp-only route of `omnigraph upgrade` stay outside the publisher and
outside this RFC. "Excluding raw and older writers remains an operator
obligation" is unchanged: the stamp refuses an older binary, and nothing
refuses a raw writer.

## Compatibility and reversibility

- **Storage.** The release is a new control-fact kind. An older loader
  refuses an object type it does not hold, so the row lives under a storage
  stamp raised by the stamp-only route with writers stopped. That stamp is
  at or above the branch-row stamp: below format 18 a branch create is not a
  publication on `main`, and nothing orders it against a release. The
  `writer_epoch` row gains the admission generation of its claim, under the
  same rule.
- **Layout.** The ledger records each graph's root. An existing graph keeps
  `<id>.omni`; only a graph created after the change carries an incarnation.
  The ledger change needs its own version, so that an older binary refuses
  it instead of deriving a root that is not the graph's.
- **Control objects.** Two fields, the owner's lock ID and admission
  generation, in the ledger and in the operation record, and the generation
  in the lock record, under the same ledger change.
- **Wire.** One boolean, `held`, in `branch list --detailed`. `cleanup` can
  answer `writer_fenced`. A branch create, and a merge that would tag a
  released commit, can answer the reclaimed refusal. A claim, a stamp or a
  control-object write under a superseded admission answers a typed refusal
  whose code is settled with the writer-epoch RFC. No default changes.
- **Mixed binaries.** As for every stamp raise: an older binary's open fails
  the stamp guard.
- **Revert.** A published floor is permanent. Stopping the writers settles
  nothing about a delete already sent, so a reverting release keeps the row
  kind and keeps refusing a branch or a tag at a released commit. It may
  stop publishing new releases and return to today's collector under the
  one-process rule. A floor may be removed only after a trace finds no
  object it releases still present: a late delete then has nothing left to
  remove, and a fork of a released commit fails its own pin check. The
  graph-root change does not revert for a graph already created under an
  incarnation: that root is its recorded identity.

## Alternatives

| Alternative | Reason not selected |
|---|---|
| Prove that earlier owners stopped and their requests settled, this RFC's first draft | No store reports that a dead client's request will never arrive, and a stalled process can resume. None of the systems below attempts it |
| Keep the lease alone, or wait one more interval | A paused holder wakes after any interval. A store's signature window bounds a request already signed, not a writer that resumes and signs again, and it would be a promise that depends on a clock ([contract, Time](../dev/contract.md#boundary)) |
| A server-wide handoff record, or a result bound to the serving generation that a caller presents | A second authority to keep in step with the chains. The epoch only rises, so a per-branch fact already outlives the owner that made it true |
| Validate before each delete, without publishing | Today's collector. The validation is stale by the time the delete is sent. Neon closes that with a database outside the store that every owner consults, which Omnigraph does not have |
| Rely on the store to refuse or undo a delete: versioning, Object Lock, a Blob lease, a conditional delete | It differs per backend and is absent on local roots; `object_store` exposes no conditional delete and no lease ID; a delete marker still hides the object. An operator may add versioning as defense in depth |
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
| 1 | An owner stalls inside its claim. The successor is admitted and claims. The owner resumes. Repeat with a claim made at a first write on a named branch. | The owner's claim is refused for its superseded admission. The successor's next publish succeeds. | Catalog in-source tests; engine failpoints |
| 1 | A graph blocked at boot recovers through an online deployment while a peer serves. A put of the graph's previous owner is held across the recovery. | The graph's `main` is claimed before its handle is installed, and the held put is refused. The peer stays available. | [Boot tests](../../crates/omnigraph-server/tests/boot_settings.rs) |
| 1 | A branch delete passes its check on `main` and stalls before the tombstone. The successor claims `main` and the branch. The delete resumes. | Target: the tombstone is refused, and the branch stays readable and writable at the successor. Today the tombstone lands; this is the regression for the delete's new order. | Catalog in-source tests |
| 1 | The earlier owner's ledger acceptance, and its operation-record write, arrive after the successor's stamp. | The store refuses both, and each object is as the successor wrote it. An acceptance that landed before the stamp leaves its deployment outstanding. | [Cluster failpoints](../../crates/omnigraph-cluster/tests/failpoints.rs); [boot tests](../../crates/omnigraph-server/tests/boot_settings.rs) |
| 1 | A deployment acceptance passes its admission check and stalls. The successor stamps the ledger. The acceptance resumes and reads the ledger. Separately, a displaced startup retries its stamp. | The acceptance is refused before its put, because the ledger names another lock ID. The stamp is refused by its generation. The ledger is as the successor wrote it. | Cluster failpoints |
| 1 | Deliver a copy of a conditional tag create after the proposal's tag was removed. | The dropped proposal stays unaddressable by its commit ID and cannot be published. | Catalog in-source tests |
| 2 | Remove a graph and declare it again. Then deliver a file, a `__manifest` version and a delete, each from the old root's lifetime. | The create succeeds under a new root. The new graph's head, rows and objects are unchanged. | Cluster in-source tests |
| 2 | A writer uploads a file and stalls before the commit that names it. The sweep runs. | Within the floor the file is not selected and the commit's pins open. Past the floor the case is outside the guarantee, and is recorded as the boundary. | Collector tests |
| 3 | On a root whose `main` is claimed, a process never admitted, and an owner displaced by that claim, each run `cleanup`. | `writer_fenced` before any delete. Every object is present. | The collector family of engine failpoints |
| 3 | A collector publishes its release and stalls. A branch create at a released commit is tried. The collector's deletes then land. | The create is refused. After the deletes, every pin of every retained `__manifest` version on every live branch opens. | Collector tests; engine failpoints |
| 3 | Race a release with a branch create at a commit the release would drop. | One lands first. The other reloads, and is refused or plans again. | Engine failpoints |
| 3 | Publish only control facts on `main` after the head commit. Run `cleanup --keep 1`, fork the head by its commit ID, then run `cleanup` twice more on the idle graph. | The fork succeeds. The retained commits are the same after each run, and the later runs publish no release. | Engine integration, `merge_cleanup` |
| 3 | Delay a merge-input tag create across a release, in both orders. | Either the creator reads the floor and withdraws its tag, or the collector lists the tag and retains its snapshot. No retained tag names a deleted version. | Catalog in-source tests; engine failpoints |
| 3 | Merge `main` into `feature` at two commits. Run `cleanup --keep 2`, fork from the first merge, and merge the fork into `main`. | The fork opens. Its merge is refused as reclaimed and reads no deleted object. If releases come to retain such bases, it succeeds. | DST scenarios |
| 3 | Hold a collector's delete across shutdown. Start a build that has reverted rule 3, try a fork at the released commit, then deliver the delete. | The fork is refused by the floor the reverted build still enforces. | Engine failpoints |

DST gains the oracle "after any order of releases, late deletes, forks, tags
and merges, every pin of every retained commit on every live branch opens".
The storage-cost golden gains a row for the release publication, one for the
server's claim before a graph becomes writable, and one for the head read
behind `held`.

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

1. **The claim reaches the server.** Phases 2 and 3 of the writer-epoch RFC
   ([rollout](2026-11-09-writer-epoch-fence.md#rollout),
   [issue 1528](https://github.com/ModernRelay/omnigraph/issues/1528)). This
   RFC adds the admission generation and `held` in the same step. From here
   a takeover of `main` is complete before its graph becomes writable.
2. **The graph root's incarnation.** Independent of step 1. From here a
   graph declared again cannot be reached by its predecessor.
3. **The release and the collector as its reconciler**, at or above the
   branch-row stamp. With step 1, a displaced collector is refused on a
   claimed root. Without it, the release still orders the deletes against
   branch create and tags.
4. **The control-object stamp**, under the ledger change of step 2.

`implementation` moves to `in-progress` when the first of steps 2 to 4
lands, and to `complete` when all three have. Step 1 moves the writer-epoch
RFC's field, not this one's. The support boundary in the invariants and
`G2` change with step 3.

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
- **Where the admission generation lives.** A leased lock is replaced by a
  conditional update, which can carry the number. A lock that is created and
  deleted needs the number to survive the delete; the ledger is the
  candidate.
- **The order of a branch delete.** Whether the deleter claims the branch,
  publishes the retired row on `main` and only then tombstones, so that the
  delete follows a fenced decision. The branch-row RFC's maintainers decide.
- **The shape of the release.** One row on `main` keyed by branch
  incarnation, or a field of each branch row.
- **Merge bases of retained commits.** Whether a release also retains the
  base each retained commit would select against every live head, which
  makes the merge-ancestor clause of `reclaim:1` true for a later fork. This
  RFC's preference is to retain them; the cost per run needs measuring. The
  alternative is to refuse the fork at create.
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

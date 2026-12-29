---
rfc: "2026-12-29-native-writer-recovery"
title: "Native writer recovery on the original storage"
track: maintainer
status: draft
implementation: not-started
authors:
  - Andrew Altshuler (@aaltshuler)
created: 2026-12-29
updated: 2026-12-29
discussion: "https://github.com/ModernRelay/omnigraph/issues/1589"
supersedes: []
superseded_by: []
blocked_on:
  - "Catalog and engine owners must demonstrate both arrival orders for every publication on a named branch, the tombstone included."
  - "Cluster and server owners must demonstrate repeated crash, clean restart and takeover on S3 with independent processes."
---

# RFC: Native writer recovery on the original storage

Contract: keeps `E1`, `E2`, `E3`, `E4`, `E5`, `E6`, `E7`, `read.changes`,
`read:2`, `write:8`, `merge:1`, `branch:1`, `branch:4`; changes `write:7`,
`G2` and `D7`

## Summary

After a crash, a new server can serve the same storage at once. It takes each
branch over the first time it uses that branch:

- **A write takes the branch over by itself.** It records the server's
  generation in a row that every publication already rewrites. It sends no
  extra request and makes no extra version.
- **A request that only reads the branch's head claims the branch first**, if
  a request of an earlier server could still be on its way there. A claim adds
  one version to the branch, at most once per server start.

The promise: **once a server has answered from a branch, nothing that an
earlier server sent can change that branch.**

`main` keeps the claim that it gets at every start today. The server touches
no other branch at startup. There is no recovery mode, no list of branches and
no background work. One server at a time still serves a cluster. This narrows
[gap G2](../dev/contract.md#gaps). Several servers at once stay with
[#1758](https://github.com/ModernRelay/omnigraph/issues/1758).

## Motivation

### A dead server's request can still land

An object store does not know that a sender died. It applies a request
whenever the request arrives, as long as the version it names is still free:

```text
server 1   sends a write: version 8 of `feature`     (still on its way)
           is killed
server 2   claims `main`
           reads `feature` at version 7 and answers
storage    version 8 is still free, so the old write lands
```

[#1589](https://github.com/ModernRelay/omnigraph/issues/1589) shows it on
MinIO. [Server state transitions and recovery](../adr/2026-11-29-server-state-transitions-and-recovery.md)
closed it for `main`, which the new server claims before it serves. This RFC
settles two cases that the decision left out:

- **Named branches**, which nobody takes over. A named branch is any branch
  other than `main`.
- **A delete that the old server had started.** The old server checks `main`
  and pauses. The new server claims `main` and uses `feature`. The old server
  wakes up, and its tombstone still ends `feature`.

### A read needs it as much as a write

[`E4`](../dev/contract.md#rules-for-every-operation) tells a caller with an
unknown outcome to settle it by reading history. A crash leaves exactly such
callers. One of them reads the branch, does not find its write and sends it
again. That is right only if the first write can no longer land. A takeover
that waits for the next write comes too late for this caller.

### A claim is not free

A claim is one `__manifest` version. [Nothing deletes a version of a live
branch's `__manifest`](../dev/lance-fences.md#catalog-freshness-probe)
([#644](https://github.com/ModernRelay/omnigraph/issues/644)), so a claim
stays as long as its branch.

[The work](../dev/workload.md#quantities) expects tens of task branches with
hundreds of commits each, and many more short branches that are mostly
discarded. Claiming every live branch at every start pays for branches that
nobody uses, and makes the time to serve grow with their number.

## User and operational behavior

No command, flag, route or startup result is added. An operator starts
`omnigraph-server --cluster s3://…` after a crash as after a clean stop. The
takeover of a silent owner's lock does not change. A graph that cannot open
still does not hold back the others.

| Event | What happens |
|---|---|
| The first write to a branch | Nothing new |
| The first request after a start that only reads a branch | It can wait for one claim. Requests that arrive together share it |
| The claim fails | That request is refused with a typed error and can be sent again. Other branches are not affected |
| A write has an unknown outcome after a crash | Read the branch on the new server. A write that is not there never will be |
| The old server wakes up and writes to a branch that the new one has used, or deletes it | `writer_fenced` with both generations, as on `main` today. The old server then stops serving |
| A direct command writes to a named branch of a stopped cluster | It needs no `--claim`, as today. A write to `main` still does |

- **Send clients to the new server.** Until the old one learns that it was
  replaced, it can answer reads from memory.
- **To settle a write, read the branch that it went to**, for example its
  commit list. A lookup by commit ID is what a caller is told to use today. It
  claims nothing, so "not found" settles nothing.
  [Section 2](#2-a-request-that-only-reads-claims-first) lists the other
  requests of that kind.
- **To settle a whole cluster, read each live branch once.**
- **The claim is the server's own act**, like the one on `main`. It asks no
  permission of the caller, adds no commit and moves no head. A request that
  policy refuses never causes one.

## Design

Each server start and each direct writing command is an ***admission***. The
cluster ledger gives every admission a ***generation***, a number that only
rises. "Earlier" means a lower generation.

### 1. Every write records its generation

A branch's `writer_epoch` row already has a field for the generation,
`admission`. Only a claim fills it today. Every publication that writes the
branch's rows will fill it:

```text
{"epoch": 0, "admission": 5, "native": "feature.01KD…", "attempt_id": "01KD…"}
```

The publisher already loads this row, checks it on every attempt and writes it
back with the branch's other rows (`publish_attempts` in
`crates/omnigraph-catalog/src/publisher.rs`). So the write sends the same
requests and makes the same version. The epoch does not change.

The check exists too. `assert_writer_epoch` refuses a publisher whose
generation is below the recorded one. After the new server's first write:

- an old request that is still on its way names a version that now exists, so
  the store refuses it;
- a retry, or a write that the old server builds later, loads the higher
  generation and is refused.

### 2. A request that only reads claims first

Some requests answer from the head of a named branch and publish nothing
there: a query, an export, a change-feed poll, the source of a merge or a fork,
a proposal (`as commit`) or its drop, and a write that ends without a commit
because no row matched or a constraint refused it. The server answers them only
from a ***settled*** branch, one where no earlier admission can land a request
any more:

```text
request on a named branch
  |
  +-- publishes there ------> records the generation with its commit
  |
  +-- only uses the head
        +-- settled --------> answers
        +-- not settled ----> claims, then answers
```

A branch is settled when its row holds a generation of at least
`unsettled_before` (section 5), or when this server registered the branch
(section 4). It stays settled for as long as the server runs, so the server
remembers it. A branch that is deleted or not ready answers as it does today. A
direct writing command follows the same rule with its own generation. On `main`
it keeps today's rules.

The claim publishes the next version with the same rows and the server's
generation. It differs from today's claim in two ways:

- **It leaves the epoch alone.** A raised epoch would shut out every later
  admission until that one claimed too ([Reasoning](#reasoning)).
- **It takes no lock.** The store decides who gets the version, inside one
  server as between two. Today's claim takes the exclusive schema permit, which
  stops the whole graph, and the branch's gate, which a merge into the branch
  holds until it has published. Besides, a request that needs a claim often
  holds one of these already, and none of them can be taken twice. A write or a
  merge that loses its version to a claim takes the next one, because a claim
  does not move the head that they check.

If an old request wins the version first, the claim loads it and takes the
next one. The request answers from the version that the claim made, so it sees
that write. Attempts are bounded as for any publication. Requests of one server
that need the same claim share it. A write that ended without a commit is
prepared again if the claim found a new head. Each claim is logged and counted.

These requests claim nothing, and their answers promise less:

| Request | Why |
|---|---|
| A read or a lookup by commit ID | A commit that is found on a branch does not depend on its head. A lookup that finds nothing has read the head of every live branch, so "not found" is not final |
| `branch list --detailed` | It reads every head. Its `held` field will mark the branches that this server has taken over |
| `cleanup` | It reads every head to decide what to keep. It keeps the files of a write that can still land |
| A load check and a merge dry run | They promise to write nothing. Their result can change before the real run anyway |
| A direct read-only command | It has no admission |

### 3. A delete checks the generation

A delete ends a branch with a tombstone on the branch's own chain. The
tombstone checks nothing today (`EpochAssertion::None`). It will check the
generation and still ignore the epoch. The attempt already loads the row, so
the check sends no request.

A tombstone that lands before the new server uses the branch counts as a
delete that happened. Readers get `branch_deleted`, and the next
`branch delete` finishes it, as today. After that use the tombstone is
refused, on every retry.

A standalone graph has no generations. There a process can still delete a
branch that another one claimed, as
`branch_claim_does_not_refuse_deleting_the_branch` requires
(`crates/omnigraph/tests/failpoints.rs`).

### 4. New branches

A new branch starts with a copy of its source's row. The copy names the
source, so it does not count, and the branch has no generation until its first
write. The server that registered it still needs no claim: the native name
holds a fresh ULID, so no earlier request can name it.

An old server that wakes up could look that name up and write there. To find a
branch, the publisher opens the newest `main`
(`open_manifest_dataset_through_main`), which by then carries the new server's
claim. So on a branch with no generation of its own, the publisher checks the
one on `main`. This holds for a write, a tombstone and a claim. Without it an
old server could claim the new branch, and its next write would pass. A server
that published the newest version of `main` itself knows the answer and reads
nothing more. Any other publisher reads that row once, at the first
publication on such a branch.

### 5. What a clean stop may forget

A server must know which earlier admissions may have left a request behind.
"The last stop was clean" does not tell it:

```text
server 3   sends a write to `feature`, then crashes
server 4   never uses `feature`, stops cleanly
server 5   reads `feature`: server 3's write can still land
```

One number does. ***`unsettled_before`*** means that an admission below it may
have left a request behind.

**Phase 1 stores nothing.** Every admission takes its own generation as the
number. A branch is then settled only if this server wrote, claimed or
registered it, so the first read after any restart can cost a claim.

**Phase 2 keeps the number** in the record that a clean stop leaves in
`__cluster/lock.json`. The server writes that record at every clean stop
anyway, so this sends no request.

| The start replaces | Its `unsettled_before` |
|---|---|
| A released record with the number | That number |
| Anything else: a silent owner's record, a released record without the number, or no record | Its own generation |

Two cases would lose a crash, so each needs a rule:

- **A publication that was never answered.** A clean release does not wait for
  it. The storage scope counts a numbered manifest as settled, although it
  "can still win and publish late" (`KeyClass::Immutable` in
  `crates/omnigraph-storage/src/scoped.rs`). A server that stops with one
  writes its own generation plus one. The scope has a flag for an unanswered
  manifest write (`hold_transaction_deletes`). It also stays set after a second
  attempt settled that write, so it errs toward more claims. An owner whose
  storage is not tracked leaves no number.
- **A start that is refused.** It can replace a silent owner's record, be
  refused before it stamps the ledger, and release the lock
  (`acquire_with_store_checked` in `crates/omnigraph-cluster/src/admission.rs`).
  It must put back what it found: the number, or no number.

A local root deletes its lock at a clean stop. On Azure, and after a direct
graph command, an operator removes it. The next start then finds no record and
uses its own generation, as in phase 1. That is safe and costs more claims.

### 6. Requests that do not compete for a branch's version

| Late request of an old server | Why it does no harm |
|---|---|
| Registration or retirement of a branch, and cleanup's decision | Each is a version of `main`, which the new server claims at start |
| The ref and files of a branch that `main` already registers | They complete that branch at its registered fork point. Lance refuses a clone onto an existing dataset, so they cannot touch a branch in use |
| Cleanup's deletes | They follow a release that was [published first](../adr/2026-11-29-server-state-transitions-and-recovery.md) |
| Table versions and staged files | Nothing reads them until a publication names them |
| The ledger and the operation record | On S3 each write names the version it replaces and checks the admission stamp. On a local disk two owners must be kept apart, as today |
| `optimize`'s configuration commit, and the removal of a retired entry | They move a version of `main`, but no row and no head |
| Any other unconditional request to a reused key | Each one that Omnigraph sends is registered with the reason why a late one is harmless (`MUTABLE_KEY_REQUESTS` in `crates/omnigraph/tests/forbidden_apis.rs`). A new one fails that test. Lance adds a version hint, which readers check before they trust it |

Two things stay as they are. A proposal or a snapshot can still appear or
disappear late, because its tag is not a version of a branch. An interrupted
create answers `branch_not_ready` until its files arrive or `branch delete`
removes it.

### 7. What changes in other documents

The pull request for phase 1 changes [the contract](../dev/contract.md):

- `write:7`: "nothing bounds how much later it lands" gains "until a newer
  server has answered from the branch; after that it never lands".
- `G2`: a displaced server "can still delete a branch" becomes "can still
  delete a branch that the newer server has not used".
- `D7`: the first read of a branch can wait for its claim.
- The `branch` row of [the kinds](../dev/contract.md#kinds-of-operation) gains
  the claim that a server makes before its first answer from a named branch.

The [support boundary](../dev/invariants.md#current-support-boundaries) and
the [write guide](../dev/writes.md#writer-epoch) say that a tombstone checks
nothing. The message for an unknown publication and the
[storage failures guide](../user/operations/storage-failures.md) say to look
the commit up, where they must say to read the branch. All four change with it.

For a cluster's graphs, this RFC also changes three rules of
[Writer epoch fence on the branch manifest](2026-11-09-writer-epoch-fence.md),
which is a draft too:

- "Every claim is explicit" holds for the epoch. An admission takes a named
  branch over with its first use.
- "No other path writes the row" holds for the epoch. Every publication writes
  the generation.
- Its open question is who may take over a named branch after a restart. The
  answer is the admitted server.

Standalone graphs have no admission. They keep the explicit claim and every
other rule of that RFC.

## Reasoning

**One version per branch is the least that can work.** A late request names a
branch and a version. The store refuses it only if that version exists. It
does not look at the ledger, at a lease or at `main`. So each branch needs one
new version of its own. The cheapest one is a version that was going to be
written anyway.

**The first use is early enough.** Until the new server has answered from a
branch, nobody can tell whether an old write landed before the restart or
after it. Both are correct, because its caller never got an answer. The order
starts to matter with the first answer. Taking the branch over earlier buys
nothing and costs a version on every branch that nobody uses. Work should
follow the branches in use, not everything that is stored (invariant 11).

**One rule covers every case.** A crash, a clean restart, a direct command and
an old server that wakes up all follow it: the higher generation takes the
branch and the lower one is refused. Phase 2 notices a clean stop only to save
claims. A recovery mode would be a second path that runs only after a crash,
and so the least tested one.

**A generation, not an epoch.** The epoch says which process holds a branch.
Above 0 it refuses every process that holds nothing. If the first write raised
it, the next server and every direct command would be refused on that branch
until they claimed it. A generation only rises, so a newer admission passes
and an older one is refused, with no claim in between.

**An implicit takeover is safe here.** The fence RFC rejected adopting a branch
at the first publish: a restarted old owner is a new process and would rejoin
a branch that its successor holds. A generation removes that case. A process
that restarts must win the cluster's lock again, and then it is the successor,
with a higher generation. A process that only woke up keeps its old generation
and is refused. Winning the lock is the deliberate act.

**The branch's own row stays the only record of its owner.** The number in the
lock names no branch and no owner. It says which admissions may have left a
request behind, and only the lock's owner can know that. If it is lost, the
server claims more often and nothing else changes. So it cannot become a second
truth that drifts from the first (invariant 12).

**`main` keeps its claim.** Every start uses `main` anyway. The claim there does
more than fence. The server checks the accepted schema again after it, and
reads of `main` skip a storage probe because the server holds the branch.

**It leaves room for several servers.** The contract's target is any number of
writing servers (`G2`). A takeover of single branches fits that. A server that
claimed every branch at start would take branches from servers that still use
them.

**Others do the same.** Pravega records an owner epoch for each segment. A
store with a higher epoch claims a segment when it opens it,
[for reading as well as for writing](https://github.com/pravega/pravega/blob/3142a01075bfae78d66588e46ff87e6e10225744/segmentstore/storage/src/main/java/io/pravega/segmentstore/storage/chunklayer/ChunkedSegmentStorage.java#L656-L677).
SlateDB makes a new writer check its epoch
[before it serves reads or writes](https://github.com/slatedb/slatedb/blob/00da3d95194b3a0f3cfab11a3906468e5f2b296f/slatedb/src/fence.rs#L84-L88).

### What it costs

Extra versions on one named branch, per server start:

| The branch | Claim every live branch at start | Separate claim at first use | This RFC |
|---|---|---|---|
| is not used | 1 | 0 | 0 |
| is written first | 1 | 1 | 0 |
| is read first | 1 | 1 | 1 |
| is read first after a clean stop, with phase 2 | 1 | 1 | 0 |
| is created by this server | 1, before its first write | 1 | 0 |

Each extra version also costs the requests of a claim. On `main` those are 2
GETs, 2 LISTs and 3 PUTs (`ManagedWriterClaim` in the
[storage-cost golden](../dev/test-ownership.md#dst-storage-cost-golden)).
The golden has no row for a named branch yet. A claim there must also find the
branch through `main`. The saving is for the small commits and short branches
of [Author and Speculate](../dev/workload.md#what-an-agent-does).

The design trades these things for that:

- The first read of an unsettled branch is slower by one claim.
- That read needs a store that accepts writes, as opening `main` already does.
- The first write to a branch without a generation can add one read of `main`'s
  row (section 4).
- In phase 2 a branch that was created and never written still costs one claim,
  at the first read by a later server. It has no generation to show.

## Invariants

[The invariants](../dev/invariants.md) that this design touches:

- **1, the substrate.** The fence is Lance's next version, written only if
  absent. The [strict overwrite](../dev/lance-fences.md#catalog-publication)
  with zero retries stays the only publish.
- **2 and 4, one publication.** The generation travels in the commit's own
  publication. A claim is a control fact, as today. It changes no table
  pointer, schema contract or lineage.
- **3, one coherent view.** An answer uses one view, taken at or after the
  claim. It holds every old write that landed, and no later one can follow.
- **5, crash convergence.** There is no side record of an effect. The number in
  the lock names admissions, and nothing is replayed from it.
- **6, stable identity.** The row counts only on the native branch it names.
- **10, trust.** The generation comes from the admission that holds the
  cluster's lock, never from a request.
- **11, bounded work.** The cost follows the branches that are used, not the
  live branches or their history. Attempts are bounded, and a failed claim
  refuses one request.
- **12, one source of truth.** The branch's row is the only record of who took
  it over.
- **13, evidence.** See [Evidence and tests](#evidence-and-tests).

The deny-list items that come close are "process-local locks presented as
distributed writer fencing", "a cloud-only correctness fix" and "maintained
parallel truth". The fence is a version in storage and no lock. The rule runs
on every backend. No list of branches is stored. No invariant is weakened.

## Compatibility and reversibility

- **Graph storage does not change.** The field exists, and a row at epoch 0
  with a generation decodes today. Release 0.18.1 has the same check and writes
  the row back as it read it. What is new is that a branch carries a generation
  without a claim.
- **The promise needs phase 1 on both sides.** A branch that an older build
  wrote is safe, because its first read claims it. An older build that wakes up
  is not. Its delete checks nothing, and it does not look at `main` for a new
  branch. Stop it before the upgrade: every process on a graph is upgraded
  together today (`D23`).
- **A program without an admission** can still read a cluster's graph. Its
  writes are refused on every branch that a server has written, as they are on
  `main` today.
- **A graph still belongs with its ledger.** An older ledger, restored alone,
  would hand out generations that the branches have already passed. That is
  true for `main` today.
- **The proposed graph log needs one more step.** For a write and a claim it
  gives what the rule needs: the next number has one winner. A delete there has
  two numbers. It writes a `__manifest` version first and a log entry second
  ([`GraphLogCommit`](../../crates/omnigraph-catalog/src/graph_log/publisher.rs)).
  A claim that writes only an entry does not stop an old tombstone. The log must
  close that before it ships.
- **Phase 2 adds one lock state**: released, with the number. It needs its own
  lock version, as the leased state did, and older builds refuse it. No cluster
  is rebuilt, because every start rewrites the lock and a record without the
  number stays valid.
- **Reverting phase 1** leaves generations that older builds already check.
  Reverting phase 2 needs a build that still reads its lock state.

Read-through clones, offline lock recovery, damaged storage and several
servers at once stay outside this RFC.

## Alternatives

| Alternative | Why not |
|---|---|
| Do nothing and claim only `main` | An old write or delete can still land on a named branch after the new server has answered from it |
| Claim every live branch before serving, the first form of this RFC | It pays one lasting version per live branch at every takeover, used or not. All traffic waits for it, one damaged branch blocks its graph, and a server that dies on the way starts again from zero |
| A separate claim before the first use, for writes too | The same promise. It adds a version and a claim's requests to a write that can carry the generation for nothing |
| Take over at the first write only | A caller that reads first gets an answer that can still change, and that is the caller that `E4` sends to read |
| Ask the branch who wrote it last, and claim if that server crashed | The crashed server's first write to a branch can still be on its way, so the branch has no mark of it |
| Remember only whether the last stop was clean | It forgets a crash before that stop (section 5) |
| Check the branches in the background after start | An answer given before the check finishes is not protected |
| Keep a list of the branches in use | A second record to keep in step with every branch, wrong when a server crashes between the two writes. [The decision for `main`](../adr/2026-11-29-server-state-transitions-and-recovery.md) rejected one handoff record for the same reason |
| Keep `unsettled_before` in the cluster ledger | The ledger has one readable version. By [today's policy](../dev/versioning.md#current-storage-contract) a new one refuses every existing cluster until it is rebuilt |
| Wait longer, or trust the lease alone | A paused server can wake after any wait |
| A recovery mode with its own flag and startup result | An automatic restart cannot know when to ask for it. Nothing is left that must finish before serving |
| Copy the cluster to new storage after each crash | It moves all the data of a healthy root. It stays the way out when storage is damaged |
| Put every branch's head on `main` | One claim would cover everything, but writes to different branches would compete for one version |

## Evidence and tests

An exhaustive model of one branch shaped this rule. It tries every order of
writes, deletes, claims, late arrivals, crashes, clean stops, refused starts
and old servers that wake up, for up to four starts with four requests, five
with three and six with two. The promise held in both phases. It broke within
nine steps when any one part was removed: the generation on writes, the claim
before an answer, the check of the tombstone, the check on `main` for writes
and for claims, and each of the two rules for the lock. The model is not the
code and is not checked in. DST must show the same on the real publisher.

Lance is pinned at 15.0.0. A clone commit onto an existing dataset is refused
in `commit/builder.rs` of `lance-table-runtime`, and the first version is
written only if absent (`commit/create.rs`). So a late create can never append
to a branch in use.

Extend the [existing owners](../dev/test-ownership.md):

| Owner | Required evidence |
|---|---|
| Catalog `tests.rs` and engine `failpoints.rs` | Hold a write, a merge, an index build and a tombstone of the old server. Deliver each before and after the new server's first use, by a write and by a read. Refuse the old server's retry. Refuse its write, claim and delete on a branch that was registered after it was replaced. A claim moves no head, adds no commit and leaves the epoch at 0 |
| Engine `integration/branching.rs` | Requests that arrive together share one claim. A merge source, a fork source, a proposal, its drop and a write without a commit each claim. The requests that section 2 exempts do not. A first read does not wait for a running merge into its branch, and neither refuses the other |
| `forbidden_apis.rs` | `branch_claim_is_the_only_writer_of_the_epoch_row_and_the_holder` changes on purpose. The epoch keeps one writer. The generation gets a second one, the publisher |
| `lance_surface_guards.rs` | A clone onto an existing dataset is refused and changes nothing |
| Cluster `state_lock.rs`, `admission.rs` and their fault tests | Phase 2: each row of the lock table, a stop with an unanswered publication, an owner without tracked storage, a start refused before its stamp, and a forced unlock |
| CLI `cli_cluster_e2e.rs` | Crashes and clean restarts in turn, on a cluster with named branches. A direct command writes to one without `--claim`, and the next server takes it back. Repeat with a held request on a named branch in the [AWS qualification](../dev/native-s3-qualification.md#manual-release-qualification) |
| DST, on today's `__manifest` chain | Crash, clean stop, refused start and late delivery among random operations on named branches. One oracle: after server *n* has answered from a branch, no publication of an admission below *n* lands there |
| [Format tests](../dev/testing.md#internal-format-tests) | Phase 1: the stored declaration of `WriterEpochRow` does not change, and the released 0.18.1 server writes to a branch at epoch 0 with a generation and keeps that generation. Phase 2: a registry entry, a writer specimen and refusals for the new lock version |

Cost acceptance, as rows of the golden for a server that holds `main`:

- The first write to a named branch sends the requests that the same write
  sends today and makes one version.
- The first read of an unsettled branch adds one claim. The next one adds
  nothing.
- A delete adds nothing.
- No existing row changes.

## Rollout

1. **Phase 1. No stored shape changes.** Record the generation with every
   write. Check it for tombstones, and check the one on `main` for new
   branches. Then add the claim before a first answer. Every start treats all
   earlier admissions as unsettled. The documents of section 7, the operator
   guide and the agent skill change with it.
2. **Phase 2. The number in the released lock record.** It removes the claim
   after a clean stop. It adds a lock state, so ship it only if the claim count
   of phase 1 shows that it pays.

Each phase is safe alone. `implementation` moves to `partial` after phase 1.

## Unresolved questions

- Does a `writer_epoch` row at epoch 0 that carries a generation need a new
  storage stamp? This RFC says no: no field is added, and the previous release
  checks the value and keeps it. A yes would mean a rebuild of every graph, and
  the cost of this RFC would have to be judged again.

## Decision log

- 2026-12-29 — Proposed a server-wide completion condition for #1589. The
  single-writer boundary and the separate decision about concurrent writers
  remain in place.
- 2026-12-29 — Replaced that condition with a takeover of each branch at its
  first use. The promise that callers need is about an answer from one branch,
  and only that branch's next version can keep it. This removes the claim of
  every live branch before serving, `--recover-from` and its startup result,
  the `creating` state of a registration, the reservations in the operation
  record and the named `--claim` for direct commands. The open question about a
  late initial clone is answered by Lance 15, which refuses it.

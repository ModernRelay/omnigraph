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
`read:2`, `write:8`, `merge:1`, `branch:1`, `branch:4` and the gap `G7`.
Changes `write:7`, `G2` and `D7`.

## Summary

After a crash, a new server can serve the same storage once it has claimed
`main`. It takes over ordinary named branches at first use.

- **A write takes the branch over by itself.** It records the server's
  generation in the same version as the write. A branch with only an
  inherited row may need one extra read of `main`.
- **A request that only reads the branch's head claims the branch first**, if
  a request of an earlier server could still be on its way there. A claim adds
  one version to the branch, at most once per server start.

**Once a server publishes on a branch or answers from its settled head,
no earlier admission can publish on that branch lifetime.** A branch
deleted and recreated under the same name has a new lifetime. Branches
with an explicit writer epoch keep their existing holder check.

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

[`E4`](../dev/contract.md#rules-for-every-operation) tells a caller who
lost a reply to look for its own mark in history. That check needs a
settled head. Otherwise the original write can still land after the caller
has checked. Waiting for the next write to take over comes too late.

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
| The first write to an ordinary named branch | Its publication takes over the branch |
| A named branch already has an explicit writer epoch | Only the current holder may use it for a settled read or a write. Otherwise the request returns `writer_fenced` |
| The first read of an ordinary branch's current head | It can wait for one claim. Requests that arrive together share it |
| The claim fails | Refuse that request with a typed error. A retry cannot acquire an explicit epoch. Other branches remain available |
| A write has an unknown outcome after a crash | Check the original branch lifetime and the caller's mark before deciding whether to retry |
| The old server wakes up and tries to write to or delete a branch the new one has settled | `writer_fenced` with both generations, as on `main` today. The old server then stops serving |
| A direct command writes to an ordinary named branch of a stopped cluster | It needs no `--claim`, as today. The flag still applies only to `main` on cluster graphs |

- **Send clients to the new server.** Until the old one learns that it was
  replaced, it can answer reads from memory.
- **A first read can fence an earlier writer.** The server does this only
  after authorizing the request. This adds no commit and moves no head.
  [Section 2](#2-a-request-that-only-reads-claims-first) lists the reads
  that leave the branch unsettled.

### When a reply is lost

The caller starts a fresh history read on the successor. A mark unique to
the attempt proves the write landed. To establish absence, verify the
original branch lifetime and check every page from the settled head back
to the last known head before the attempt. If the lifetime, mark or
coverage is uncertain, keep the outcome unknown. Never replay automatically
on a miss. This check is specific to the lost reply. Server startup
requires no history walk.

For example, a write on `feature` can reach `main` through a merge before
someone deletes and recreates `feature`. The new branch's history can omit
that write. Sending it again can apply the change twice. The fence stops
late publication on the original lifetime. Client retries still follow
[`G7`](../dev/contract.md#gaps).

## Design

Each server start and each direct writing command is an ***admission***. The
cluster ledger gives every admission a ***generation***, a number that only
rises. "Earlier" means a lower generation.

An **ordinary named branch** has a resolved writer epoch of zero. A fork
inherits its source's row, but that row names a different native branch
and resolves to zero on the fork. Key all cached decisions and shared
claims by graph root, native branch lifetime and admission.

### Explicit writer epochs

For a named branch at epoch `E > 0`, require this process to hold `E` on
that lifetime under the current admission before publishing data or
answering from a settled head. A newer generation or a clean stop alone
cannot confer ownership. If the holder check fails, return `writer_fenced`.
The tombstone has its own rule in section 3.

The admitted process can take over through the existing explicit
[`claim_branch_writer_with_outcome_as`](../../crates/omnigraph/src/db/omnigraph.rs)
with `branch_claim` authorization, separately from the user request and
before taking its gates. The existing holder gets `AlreadyHeld` without
writing. For a takeover, pin the native lifetime and the first observed
epoch throughout the attempt. Publish `E + 1` with the current admission.
Install the holder only after proving that exact claim landed. A lost
reply requires checking the attempted version and attempt ID. A competing
claim fences the loser. Never raise its expected epoch on retry.

This keeps the embedded API's explicit claims intact. The cluster CLI
cannot take over a named branch with `--claim`. Neither a read nor a
retried write initiates an explicit claim.

### 1. Every write records its generation

A branch's `writer_epoch` row already has a field for the generation,
`admission`. Only a claim fills it today. Every publication that writes the
branch's rows will fill it:

```text
{"epoch": 0, "admission": 5, "native": "feature.01KD…", "attempt_id": "01KD…"}
```

The publisher already loads this row, checks it on every attempt and writes it
back with the branch's other rows (`publish_attempts` in
`crates/omnigraph-catalog/src/publisher.rs`). Recording the generation
adds no version and leaves the epoch unchanged. Section 4 covers the
extra read a new branch can need.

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

For an ordinary named branch, first reject a generation above this
admission's. A matching lifetime's row at or above `unsettled_before`
(section 5) then proves settlement. So does registration by this server
(section 4). A deleted or unready branch answers as it does today.
A direct writing command follows the same rule with its own generation.
On `main` it keeps today's rules.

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

On conflict, reload the same lifetime and repeat the checks. A winning
tombstone gives `branch_deleted`. A changed lifetime, a competing explicit
epoch or a higher generation stops the claim. If an older write won, claim
the next version and answer from the resulting view, including that write.
If this admission already settled the branch, reuse that result. Attempts
are bounded as for any publication. Concurrent requests share the claim.
If a write produced no commit and the claim found a new head, prepare
the write again. Log and count each claim.

These requests claim nothing, and their answers promise less:

| Request | Why |
|---|---|
| A read or a lookup by commit ID | A commit that is found on a branch does not depend on its head. A lookup that finds nothing has read the head of every live branch, so "not found" is not final |
| `branch list --detailed` | It reads every head. `held` reports explicit epoch ownership. It cannot prove that a write was absent |
| `cleanup` | It reads every head to decide what to keep. It keeps the files of a write that can still land |
| A load check and a merge dry run | They promise to write nothing. Their result can change before the real run anyway |
| A direct read-only command | It has no admission |

### 3. A delete checks the generation

A delete ends a branch with a tombstone on the branch's own chain. The
tombstone checks nothing today (`EpochAssertion::None`). It will check the
generation and still ignore the epoch. The attempt already loads the row.
Section 4 applies when that row belongs to the parent.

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
  writes its own generation plus one. In
  [`release_settled`](../../crates/omnigraph-cluster/src/store.rs), close
  the original I/O scope and await `wait_idle()`. Preserve the existing
  refusal on uncertain mutable requests. **Then** sample
  `hold_transaction_deletes` on that same scope before writing the release
  record. A cancellation during the drain can set the flag as the last
  request drops. The fresh scope used to write the lock cannot see it.
  If clear, carry forward `unsettled_before`. A flag left set after a
  successful reissue merely costs extra claims. Untracked storage leaves
  no number.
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

- `write:7` gains a bound. An earlier admission cannot publish on the same
  lifetime after its successor publishes or answers from the settled head.
  The exempt reads in section 2 give no such guarantee. `G7` stays open.
- `G2` limits a displaced server's delete to a branch the successor has
  yet to settle.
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
- The admitted server settles ordinary named branches. Existing explicit
  epochs still require the [authorized claim](#explicit-writer-epochs).

Standalone graphs have no admission. They keep the explicit claim and every
other rule of that RFC.

## Reasoning

**One version per branch is the least that can work.** A late request names a
branch and a version. The store refuses it only if that version exists. It
does not look at the ledger, at a lease or at `main`. So each branch needs one
new version of its own. The cheapest one is a version that was going to be
written anyway.

**The first use is early enough.** An old write can win before the first
settled answer. That answer must then include the write. A caller cannot
draw the same conclusion from a listing or a dry run. Claiming every branch
at startup would also charge one version for each unused branch (invariant 11).

**One rule covers every case.** A crash, a clean restart, a direct command and
an old server that wakes up all follow it: the higher generation takes the
branch and the lower one is refused. Phase 2 notices a clean stop only to save
claims. A recovery mode would be a second path that runs only after a crash,
and so the least tested one.

**Why keep epoch zero?** The epoch says which process holds a branch.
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

The table counts extra versions on one ordinary named branch per start,
assuming an uncontended claim. An explicit takeover at a nonzero epoch
still costs its own version.

| The branch | Claim every live branch at start | Separate claim at first use | This RFC |
|---|---|---|---|
| is not used | 1 | 0 | 0 |
| is written first | 1 | 1 | 0 |
| is read first | 1 | 1 | 1 |
| is read first with a generation that passes the phase 2 check | 1 | 1 | 0 |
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
- **3, one coherent view.** A settled answer uses one view taken at or
  after settlement of that lifetime, including any earlier write that won.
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
- **Phase 2 adds one lock state**: released, with the number. It needs its own
  lock version, as the leased state did, and older builds refuse it. No cluster
  is rebuilt, because every start rewrites the lock and a record without the
  number stays valid.
- **Reverting phase 1** leaves generations that older builds already check.
  Reverting phase 2 needs a build that still reads its lock state.

Read-through clones, offline lock recovery, damaged storage and several
servers at once stay outside this RFC.

### Graph log (WAL)

Qualify the manifest publisher first. Keep recovery on the
[experimental graph log](https://github.com/ModernRelay/omnigraph/pull/1714)
disabled until a claim and **every** competing publication have one
durable order on the affected lifetime.

[`GraphLogCommit`](../../crates/omnigraph-catalog/src/graph_log/publisher.rs)
appends a claim directly to the log. It writes a manifest first for a
history spill, a schema contract or a branch row, including registration,
retirement and a tombstone. A crash between those writes can leave the
manifest visible to one reader while another sees the log claim. A
checkpoint copied from an already accepted entry has a different order
and cannot establish safety for these cases.

Before enabling takeover, show that an earlier publication either wins
and is included in recovery or loses and can never become visible later.
Resolve an ambiguous append at its original log, native lifetime and
position. Compare the complete attempted entry, including the whole group,
with the stored bytes or their retained digest. Keep the position occupied
against delayed creates. If the evidence is insufficient, leave the
outcome unknown and refuse to serve that branch.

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
| Catalog `tests.rs` and engine `failpoints.rs` | Hold a write, a merge, an index build and a tombstone of the old server. Deliver each before and after the new server's first use, by a write and by a read. A winning tombstone must stop a pending claim. Refuse the old server's retry and its write, claim and delete on a new branch. An ordinary claim moves no head, adds no commit and leaves the epoch at 0 |
| Engine `failpoints.rs` | Restart over an explicit epoch. Refuse takeover by a read, a write or a denied claim. Race two authorized claims from the same epoch and lose the winner's reply. Verify one increment, exact read-back, a fenced loser and a successful write by the winner. Repeat with the name reused |
| Server and CLI history tests | Lose a write's reply, merge the branch elsewhere, delete and recreate it. The new history cannot settle the original request. Repeat with a partial page, a cursor from before recovery and a missing commit lookup. Check a fresh, complete read of the original lifetime as a positive control |
| Engine `integration/branching.rs` | Requests that arrive together share one claim. A merge source, a fork source, a proposal, its drop and a write without a commit each claim. The requests that section 2 exempts do not. A first read does not wait for a running merge into its branch, and neither refuses the other |
| `forbidden_apis.rs` | `branch_claim_is_the_only_writer_of_the_epoch_row_and_the_holder` changes on purpose. The epoch keeps one writer. The generation gets a second one, the publisher |
| `lance_surface_guards.rs` | A clone onto an existing dataset is refused and changes nothing |
| Cluster `state_lock.rs`, `admission.rs` and their fault tests | Phase 2 covers each row of the lock table, untracked storage, a start refused before its stamp and a forced unlock. Cancel the last pending manifest write during shutdown drain. Verify the released number advances, then deliver the delayed write on either side of the successor's first claim |
| CLI `cli_cluster_e2e.rs` | Crashes and clean restarts in turn, on a cluster with named branches. A direct command writes to one without `--claim`, and the next server takes it back. Repeat with a held request on a named branch in the [AWS qualification](../dev/native-s3-qualification.md#manual-release-qualification) |
| DST, on today's `__manifest` chain | Crash, clean stop, refused start and late delivery among random operations on named branches. Once admission *n* publishes or answers from a settled head, no earlier admission can publish on that lifetime. Exempt reads must leave the race open |
| Graph log harness, before WAL takeover | Crash between manifest and entry for each case above. Race the claim in both orders. Reopen independently and compare head, lifetime, export and change feed. Also test a wrong log at the same position, a partial group match and a delayed create after retirement of an entry |
| [Format tests](../dev/testing.md#internal-format-tests) | Phase 1: the stored declaration of `WriterEpochRow` does not change, and the released 0.18.1 server writes to a branch at epoch 0 with a generation and keeps that generation. Phase 2: a registry entry, a writer specimen and refusals for the new lock version |

Cost acceptance, as rows of the golden for a server that holds `main`:

- The first write on an ordinary named branch takes no extra version.
  With a matching generation or a known current `main` row, the write and
  delete each add zero requests. Measure the inherited row separately.
  Allow one extra read of `main` per uncontended attempt in section 4.
- The first read of an unsettled ordinary branch adds one claim. The
  next one adds nothing.
- Keep existing counts outside those cases. Measure explicit claims separately.

## Rollout

1. **Phase 1. No stored shape changes.** Record the generation with every
   write. Check it for tombstones, and check the one on `main` for new
   branches. Then add the claim before a first answer. Every start treats all
   earlier admissions as unsettled. The documents of section 7, the operator
   guide and the agent skill change with it.
2. **Phase 2. The number in the released lock record.** It saves claims
   after a clean stop when the branch passes the check in section 5. Ship
   it only if the claim count of phase 1 shows that it pays.

Phase 1 stands alone. Phase 2 requires phase 1. `implementation` moves to
`partial` after phase 1.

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
- 2026-12-29 — Limited the guarantee to a settled branch lifetime. Kept
  explicit epochs under their holder check, required the original I/O
  scope to drain before saving the clean-stop number, and separated WAL
  qualification from the manifest path.

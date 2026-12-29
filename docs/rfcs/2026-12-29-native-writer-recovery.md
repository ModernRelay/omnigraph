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
  - "Catalog and engine owners must demonstrate both arrival orders for each branch transition."
  - "Cluster and server owners must account for every delayed effect and demonstrate repeated takeover on S3."
---

# RFC: Native writer recovery on the original storage

Contract: keeps E1, E2, E3, E4, E5, E6, E7, `read:2`, `branch:1`, `branch:4`, `reclaim:1`

## Summary

After a server crash, let a replacement serve the same healthy S3 cluster
once it can answer one question for **every** graph. Can a request the old
server already sent still change what a caller sees?

A completed handoff means that each earlier effect is already reflected in
the recovered state, can no longer win, or cannot affect a supported answer.
The replacement keeps the cluster, graph roots, branch identities, commit IDs
and retained history. Recovery needs no copy of the graph. One server at a
time may serve the cluster. This narrows the crash case in
[gap G2](../dev/contract.md#gaps). Concurrent writers remain outside the
proposal ([#1758](https://github.com/ModernRelay/omnigraph/issues/1758)).

## Motivation

In [#1589](https://github.com/ModernRelay/omnigraph/issues/1589), a killed
server's request changed a manifest after its successor answered a query.
[Server state transitions and recovery](../adr/2026-11-29-server-state-transitions-and-recovery.md)
introduced a claim on each graph's `main`. It left named branches and a
delete already in flight unresolved.

Consider a delete of `feature`. The old server checks `main`, then pauses.
The new server acquires the lease and claims `main` and even `feature`.
Today the delete can still publish a tombstone on `feature`. Readers see
`branch_deleted` even if the later retirement on `main` fails. The
[existing regression](../../crates/omnigraph/tests/failpoints.rs)
`branch_claim_does_not_refuse_deleting_the_branch` demonstrates the gap.
Checking the lease again before sending the delete leaves the same race.

[Agents create and discard branches frequently](../dev/workload.md#the-hypothesis).
Recovery should pay for the current catalog and live branches. Copying every
table or walking every old commit makes downtime depend on unrelated history.

## User and operational behavior

Keep `omnigraph-server --cluster s3://…`. When a server takes over a leased
lock, it keeps **all** user traffic closed, including reads, MCP, deployments
and recorded operations. Liveness may answer. Readiness stays unavailable
until every applied graph passes. A single blocked graph blocks this handoff.
Ordinary startup after a clean release retains per-graph availability.

A supervisor may additionally pass `--recover-from <lock-id>` to require
one exact predecessor. A missing, released, unleased, incompatible or different
lock refuses before any write. A live heartbeat still refuses takeover.
This option grants no new storage rights. It cannot bootstrap, open a
read-through clone or choose a different predecessor on retry.

With the option, emit one JSON line on stdout and send diagnostics to
stderr. Without the option, keep ordinary output and apply the same safety
checks to every takeover. Neither invocation can take over an incompatible
lock or recover a read-through clone. A crash can leave no result.

| Outcome | What the caller can do |
|---|---|
| `complete` | Match the predecessor, ledger and successor to this launch. Check that this process is still ready before routing to it. |
| `refused` | Follow the reported reason. A pending deployment needs reconciliation by its original ID. A competing owner must be left alone. |
| `unknown` or missing result | Keep traffic closed. Observe the current owner and settle the attempted effects before choosing another action. |

The versioned result carries the outcome, reason, effects (`none`,
`partial` or `unknown` on failure), expected or observed predecessor lock ID,
ledger ID, successor lock ID and admission generation when known. Success
also requires the boot `state_revision`, post-stamp `state_cas` and counts
of applied graphs and claimed branches, including `main`. Emit `complete`
only after opening the process gate. Match the revision and CAS on that
process's `/readyz` before routing. A result cannot authorize another start.
Keep lock IDs off anonymous health routes.

Before starting recovery, the supervisor must exclude the old process
from further work and disconnect its clients, including existing connections.
Keep raw and incompatible writers out for the cluster's lifetime. An old
handle can still answer a read from memory. Quiesce direct readers too if
they need the same barrier. A lost result after activation is no evidence
that the successor stopped.

## Design

### 1. Admit one successor

Reuse the [S3 lease protocol](../dev/control-plane.md) and its existing
silence interval. Bind the expected owner to the first version read. The
conditional replacement of that exact lock decides the winner. A contender
that loses stops. A claim marker alone grants nothing. Maintain the new
lease throughout recovery and close admission on lease loss.

**Winning a takeover inherits the unfinished handoff.** Until completion
the new lock must survive every exit, including a refused preflight and a
graceful shutdown. Skip the normal release on a failed ledger stamp. A
subsequent start must recover from the actual winner, even if it never
served a request. Never use an unlock to turn this into a clean restart.
Only a completed owner can resume the usual settled release protocol.

Stamp the ledger and the operation record with the same lock ID and
generation. Each conditional update preserves an earlier update that won
the race. Require positive confirmation of both stamps. Ordinary startup's
ability to leave an unreadable or foreign operation record in place is
insufficient here. Require an existing, compatible record for takeover.
Only a proven fresh or clean transition can initialize it. Refuse an
outstanding deployment, a changed ledger, an unaccounted operation or an
uncertain stamp. A deployment that won the ledger race retains its exact
reconciliation authority. If it cannot be reconciled while the root is held,
stop for operator recovery. Preserve interrupted operations and publication
nonces. Never replay a user write with an unknown outcome on restart.

### 2. Claim every live branch before serving

Use the [writer epoch](../dev/writes.md#writer-epoch) and the existing
[branch registration](../adr/2026-11-19-branch-row-in-the-catalog.md).
This proposal changes the latter decision's exception for tombstones.

1. Bind the graph to this admission. Claim `main`, reload the winning
   snapshot and verify the applied schema again. Enumerate its registrations
   by native name and Lance identifier. A ref listing or a caller's filtered
   branch list cannot establish completeness.
2. For each live lifetime, resolve any interrupted transition below. Claim
   every surviving branch under the same admission. Each claim advances a
   control version without moving the graph head. Bind the claim to the
   exact lifetime, admission generation, first epoch read and attempt ID.
3. Reopen the accepted views. Recheck the resulting registration set,
   identities, claims and schema. Account for every change made during
   settlement. An unexplained change stops this attempt. Invalidate
   displaced handles. A late callback cannot replace a newer installed view.
4. Recheck the lock, both stamps and applied inventory at the process gate.
   Install only complete views with their validated policies and queries.
   Open service once for this admission. No atomic write across branches is
   needed because requests through this server cannot observe intermediate
   steps. A recovery that cannot finish stays unavailable.

**Every write to a live branch's chain, including the tombstone, must
assert its writer epoch on every attempt.** Keep the existing checks on
registration and retirement on `main`. A conflict reloads within the
existing bounded retry policy. A stale writer cannot borrow the new
generation, refresh its way into ownership or follow a reused logical name.
Each deciding write competes for the same next version as its claim.
If an old publication wins first, the claimant loads that version before
trying again. A higher admission generation prevents an older owner from
claiming the branch back.

| Request already sent | Request wins first | Claim wins first |
|---|---|---|
| Data, schema or merge publication | Serve the winning head after validating it | Old conditional write loses |
| Registration on `main` | Include the exact new lifetime in recovery | Old registration loses and cannot create a visible branch |
| Tombstone on the named branch | Finish retirement of that lifetime | Old tombstone loses, including on retry |
| Retirement on `main` | Preserve retirement | Settle a proven tombstone under the successor's claim |

For a lost reply, read the attempted version and match its own attempt ID
or existing publication proof. A later matching name or head proves nothing
about the sender. Unknown effects keep service closed. A fresh admission
must establish its own claims even if a prior successor died after its last one.

### 3. Finish interrupted branch changes

**Create.** The current registration records the native name, identifier,
parent native name and version, creation time and attempt ID. Add an explicit
`creating` state to that registration. It reserves the name and protects the
fork from cleanup. Readers see `branch_not_ready`. No write can target it.
After installing the exact ref and shallow clone, claim the new lifetime
under the server admission, then conditionally mark that same registration
ready on `main`. A concurrent retirement and this transition compete for
the same `creating` row. The loser must honor the winner. This costs
one more publication on `main` per create. It distinguishes an unfinished
create from a damaged branch that once served writes.

Resume a `creating` row at its recorded fork only. Install an absent ref
only before the tree exists. Reuse a matching ref and validate the clone's
origin and identity. Competing initial clones may only create the first
version if absent. A late creator cannot overwrite or append to the winner.
Allow only the initial clone and proven control claims before activation.
A missing fork, conflicting ref, missing published version or unexpected
content refuses recovery. Never rebuild a ready branch from its fork.
A retired row stays retired even if delayed files appear.

**Delete.** A tombstone ends a chain. Read the terminal fact before trying
to claim or write that chain. Settle its history and retire only its exact
registration under the current `main` claim. If the claim races a winning
tombstone, reopen and take this same path. Do not write a second tombstone,
credit another attempt with its effect or repeat a merge whose source delete
was interrupted. Preserve partial outcomes. A reused name always has a fresh
identity. A create retired before activation needs no new tree.

### 4. Account for effects outside branch publication

The [current support boundaries](../dev/invariants.md#current-support-boundaries)
also cover operations that do not compete for a head. A claim cannot recall
a file delete. Existing retention decisions must still protect every retained
pin, tag and borrowed file. Fresh unreachable staging files can remain for
normal collection.

For each effect a leased server can dispatch outside these claims, either
prove it harmless or reserve it durably in the stamped operation record
**before** dispatch. Audit proposal and snapshot tag changes, maintenance
configuration writes, cleanup sweeps and removal of retired entries.
An operation reachable only by an unleased writer stays outside takeover.
Use one reservation per affected operation and scope, bound to its admission.
Even a clean start must refuse the effect if it cannot confirm the record
and stamp. Require the current stamp on insertion and removal.

Keep the reservation until every send, including storage retries, settled
or can no longer change a supported answer. Seeing a tag absent does not
exclude a duplicate create still in flight. A lost response needs positive
settlement or a condition the request can never meet again. Never evict
uncertainty with old results or release cleanly with an unresolved reservation.

The order matters. An old reservation that lands first survives stamping and
blocks completion until resolved. One that loses cannot dispatch. Bound
outstanding reservations and refuse excess work before effects. If native
evidence cannot settle one, refuse in-place recovery. The record tracks
uncertainty only. It cannot decide branch membership or publish a commit.

### 5. Keep the guarantee after startup

Use the same claim rules on clean server opens, graph activation and reload.
A newly created branch must be claimed before it becomes writable, including
forks from `load` and mutations. A denied request cannot trigger a claim.
Server claims are internal to admission. Clients gain no claim permission.

After clean shutdown, extend the direct CLI's existing `--claim` to the
exact named publication targets of an admitted cluster command. Authorize
the command and `branch_claim` for every required target before effects.
Claim `main` first when registration or retirement is involved, then the
specific live lifetime for a tombstone. Respect the existing merge and
optional delete as separate steps. Preserve the original refusal without
the necessary claim. A direct fork can still create a new lifetime at
epoch zero under its unleased exclusive admission. It must finish the
registration before targeting it. The next server claims it on open.

## Invariants

[Invariants 1–6 and 8–13](../dev/invariants.md) apply. The catalog remains
the single authority for graph visibility. Claims preserve lineage and
transaction pins. The operation record cannot substitute for a missing
manifest. An unavailable dependency, an exhausted budget or an unsupported
format yields a typed failure. No second catalog, process-local fence,
history replay or provider-specific graph writer is introduced.

## Compatibility and reversibility

Start with ordinary S3 roots that support the required conditional writes.
Local disks, Azure, read-through clones, offline lock recovery, damaged
storage and simultaneous writers are outside this handoff. The
[Relocated cluster and graph roots](2026-12-23-relocated-cluster-and-graph-roots.md)
remains independent.

Use [the format registry](../../crates/omnigraph-formats/README.md) for the
new lock, operation record, branch entry and startup result versions.
A new leased lock identifies a writer that obeys the dispatch rules. An old
abandoned lease cannot prove that. Require a settled clean transition under
the owning build before upgrade. Never infer eligibility from silence or
today's branch list. Interrupted old creates must be resolved before upgrade.
An existing validated ready registration can keep its encoding.

Use a new released lock encoding too. Every later admission, including a
direct command, must preserve the format boundary through release. Returning
to the current v2 released marker would let an old server acquire the root.
Require older readers and writers to refuse incompatible duties before
effects. Gate the enclosing format where a nested version alone cannot
enforce refusal. Keep retained snapshots readable through their supported
decoders. Downgrade by switching binaries
alone is unsupported once the new records exist. No new HTTP route or
change to the anonymous health response is proposed.

## Alternatives

- **Claim only `main`, or claim the branches a client lists.** Less startup
  work, but a delayed branch delete can still win and policy can hide branches.
- **Claim on first write.** Cheaper for idle branches. A late predecessor can
  change a branch after a successful read and before its first write.
- **Infer an interrupted create from missing files.** Saves the second
  registration write. If the tree of a previously ready branch is missing,
  recreating it at the fork silently discards its acknowledged changes.
- **Copy to isolated storage after every crash.** Useful when evidence is
  missing. It requires another store and moves data even for a healthy root.
- **Put every head on `main`.** Simplifies the handoff but serializes
  independent branch writes for the entire life of the graph.

## Evidence and tests

Lance 15.0.0 owns [branch refs and clones](https://lance.org/format/table/branch_tag/)
and [table transactions](https://lance.org/format/table/transaction/).
The relevant surfaces are `Dataset::reserve_branch` and `complete_branch`,
`Operation::Clone`, strict overwrite in `lance-table-runtime` and the
conditional put commit handler in `lance-table`. Preserve [catalog
publication](../dev/lance-fences.md#catalog-publication), bound sessions,
exact ref reads and zero Lance retries. Omnigraph owns the cross-table
decision and the lifetime checks.

Extend the [existing test owners](../dev/test-ownership.md). Each schedule
must admit at most one successor at a time, lose zero acknowledged effects,
keep every retained snapshot readable and expose zero partial recoveries
through the successor.

| Owner | Required evidence |
|---|---|
| Catalog and engine `failpoints.rs` | Park every row in the arrival-order table on either side of its claim. Exercise missing replies, stale retries, name reuse, creation after row/ref/clone, deletion after tombstone and interruption during settlement. Preserve a negative control for the old behavior. |
| Cluster lease, state lock and admission stamp tests | Race two successors, a clean release and a paused owner. Kill the winner after each durable step. Fail preflight after takeover, then try an ordinary restart. Attempt an older generation's delayed claim. Race reservation and stamp in both orders. Deliver a duplicate tag create after drop. Refuse missing or foreign evidence. |
| Server `multi_graph.rs`, `operation_routes.rs` and S3 integration | One blocked graph among healthy ones. No query, MCP, write or deployment before completion. Repeat crash and recovery twice, verifying original IDs, branch reads, new writes, policy denials, deployment and clean release. Repeat on real S3 with independent processes. |
| Direct CLI and formats | Exercise authorized and denied named claims after clean shutdown, mixed targets, old readers, upgrade from a clean root, refusal of an old held lock and refusal of downgrade. |
| Storage cost and benchmarks | Hold graph and live branch counts fixed while increasing history and table bytes. Require zero copied table bytes and zero full history walks for ordinary takeover. Measure claims, requests, peak memory and time to first authorized read and acknowledged write separately. |

Bound concurrent opens and claims, retries, settlement pages and total startup
work. Report the blocking stage and scope on exhaustion. Report timings as
measurements with fixture sizes. The lease interval alone predicts no
end-to-end recovery time.

## Rollout

1. Land format gates, epoch assertions, creation settlement and tests for
   delayed effects. Keep the new takeover unavailable.
2. Exercise compatible writers, subsequent clean starts and direct commands.
   Enable the new leased format only once all dispatch paths are covered.
3. Enable the complete result after the S3 and repeated-crash evidence passes.
   Update the contract gap, support boundaries, guides, CLI and skill with
   the owning changes. Keep other recovery paths for refused cases.

## Unresolved questions

Can the existing clone commit handler prove that a retried initial clone can
never append after another process's first claim? If the answer is no, the
handler must enforce first-version-only creation before this design can ship.

## Decision log

- 2026-12-29 — Proposed a server-wide completion condition for #1589. The
  single-writer boundary and the separate decision about concurrent writers
  remain in place.

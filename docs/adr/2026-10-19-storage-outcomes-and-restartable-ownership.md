# ADR: Storage outcomes per operation and restartable ownership

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-10-19, as an RFC
- **Outcome:** accepted and shipped.

## Context

A server stopped twice in two days because one storage request failed (#1067).
In the second incident a throttled write failed before any manifest request was
sent. The server could not tell that from a lost answer, so it called the write
uncertain, closed every graph and exited. The cluster lock had no lease, so
nothing could restart it until an operator removed the lock by hand. It was down
for about 16 hours.

PR #1092 fixed the commit path within the old rules. Three problems remained.
One request that stayed unanswered still stopped every graph. Storage clients
made one attempt, so a short fault failed an operation that a retry would have
completed. And a stopped owner stayed stopped.

## Decision

The outcome of a storage request belongs to the operation that sent it. Nothing
a single request does closes the process.

### Requests by class

- Each request has a class, fixed by the key it writes. A fresh key is written
  once under a unique name and nothing reads it until a publication names it. A
  conditional key is written only if absent, or only if unchanged. A mutable key
  is overwritten or deleted with no condition. The few mutable keys are listed,
  and each is harmless if it lands late.
- Reads and fresh writes use Lance's retrying client. Conditional and mutable
  requests make one attempt each.
- A conditional request with no clear answer is sent again unchanged and then
  read back. Only the commit's own record of its request may tell Lance that a
  version is absent, so Lance never deletes the transaction file of a request
  that may still land.
- A mutable request with an unknown outcome blocks further mutations of that
  key. Beyond 4,096 unsettled keys the scope refuses all new writes. Clean
  release requires that every key be settled.

### Writes and the server

- A graph write ends committed, not committed, or unknown. An unknown
  publication is recorded nowhere and blocks nothing. Its `__manifest` version
  is created only if absent, so it lands before the branch's next publication or
  never. A proposal or snapshot is not fenced this way: its tag stays in doubt
  until it is read back.
- The server answers an unknown write with `outcome_unknown` and keeps serving.
  It still stops for a panic, a write owner dropped unfinished, a proven
  publication it could not adopt, an opaque DataFusion failure and an uncertain
  deployment.

### The lease

- Only a server's lock on S3 is leased, 30 seconds by default
  (`OMNIGRAPH_CLUSTER_LEASE_SECONDS`, 2 to 600). The lock record carries the
  value, so a successor uses the owner's.
- The owner writes a new heartbeat object every third of a lease. It fences
  its storage scope when it cannot renew within two intervals, finds a
  successor's claim or loses the lock. The scope refuses new mutations and
  cancels running writes. Reads continue. A write already sent may still
  land, so cancellation leaves its outcome uncertain. The storage layer
  enforces the deadline even if the process pauses and resumes.
- A successor waits for a lease and a half of silence that it observed itself,
  writes a claim, then replaces the lock only if it is unchanged. The claim only
  warns the owner. The conditional replace alone decides the next owner.
- Local and Azure locks keep the exact-ID unlock. Local storage has no
  conditional update. A CLI or deployment lock is not leased, because nothing in
  those processes would stop their writes when a lease ran out.
- The lease decides who is alive. Correctness still rests on conditional
  publication.

## Alternatives

- **Keep stopping the server, and add only the lease.** Every unanswered request
  would still stop every graph for at least a lease.
- **A registry of pending publications in the server.** It repeated what the
  version key already decides, with its own limits and shutdown rule.
  Simulation found it landing a crashed operation's commit under that
  operation's rerun, which then failed.
- **Settle an unknown write with an empty publication.** It adds a commit nobody
  asked for, and drops a write the store may be about to apply.
- **Renew the lease by rewriting the lock record.** Renewal would compete with
  release and takeover on one key, and a lost answer would leave the owner
  unsure which version it holds.
- **Take a local lock over by overwriting it.** A delete the old owner already
  sent could remove the new owner's record.
- **Add the shutdown grace to the successor's wait.** That is a clock the
  successor cannot see. A fenced owner sends nothing, as a crashed one does.
- **Heartbeats on the one-attempt client.** One unanswered beat would leave its
  key unsettled and block a clean release.
- **One engine process per graph.** It limits a fault to a graph, not to an
  operation, and still needs everything above.

## Consequences

- No graph format, manifest record or HTTP code changed. Older binaries refuse
  the new lock record, which is safe. A lock written by an older binary is never
  taken over.
- It replaced the rule of Owned server operations and of Engine settlement and
  resource bounds that an ambiguous storage outcome stops the server.
- An unknown publication is settled only once something writes its version.
  Server state transitions and recovery later showed a killed server's write
  landing after two successors that wrote nothing. It added a claim that takes
  a branch's next version first. The lease still governs takeover.

### Left out

- The per-key storage tracking is installed only in the server. Embedded and
  direct CLI writers lack it.
- Leased local locks wait for a conditional update on local storage.
- A direct writer's lock on S3 stays unleased; #1712 proposes leasing it now
  that writes are fenced by writer epochs.

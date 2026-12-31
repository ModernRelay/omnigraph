# ADR 0019: Heads and fences

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-04, as RFC 0019
- **Outcome:** replaced by two RFCs that took one half each. ADR 0023 built the
  key fences. RFC 0024 took over the head rows, then measured the design and
  rejected it.

## Context

`__manifest` gains a row for each table version that a commit writes. To learn
the current version of every table, a write had to replay those rows, so its
cost grew with history.

PR #318 wanted to fix this in memory. It kept the replayed result in the process
and used it as input for the next write. It also opened tables at the version
the write had started from. This RFC argued against both as a permanent design:

- The copy in memory does not remove the replay. It adds a second way to answer
  the same question, and the two must agree after every later change.
- Opening at the starting version saves about one request. It also gives two
  writers more time to insert the same key without seeing each other. Both
  succeed, and the table holds the key twice.

## Proposal

- **Head rows.** `__manifest` holds one row per table with its current version.
  Each commit updates the row together with the history rows, so the two cannot
  disagree. Reading the current state then means reading one row per table. The
  history rows stay for reads of the past.
- **Key fences.** Mark the key columns of each table as Lance's unenforced
  primary key, and send merges through the Lance path that records which keys a
  transaction inserted. Two concurrent inserts of one key then conflict, and one
  of them tries again.
- **One format change** for both.
- **A rule for caches.** State at a fixed version can be cached freely, because
  it never changes. A copy in memory of the moving head is only a hint, and the
  commit must check it on every use. The project's architectural invariants
  adopted this rule.

## Decision

### Why it was replaced

- The two halves are separate decisions. Each is hard to reverse, and each needs
  different things from Lance and a different rollout.
- The RFC said that fences could start with new tables only. That was wrong.
  Lance checks for a conflict only from the side of the transaction that commits
  second. A write without a fence can still commit after a fenced one, so every
  write needs the fence and older binaries must be kept out. ADR 0023 requires
  both.
- The RFC proposed an edge's two endpoints as its key. ADR 0023 uses the edge's
  id.
- RFC 0024 measured the head rows. Finding a row through an index took a
  constant number of rows. The bytes read from the manifest table still grew
  with history.

## Alternatives

- **A copy of the current state in memory as input for a write.** A read can
  tolerate a copy that is slightly old. A write cannot: it would store a wrong
  commit for good.
- **Opening at the starting version before the fences exist.** One saved request
  is not worth a silent duplicate. With fences the same race becomes a conflict,
  and the saving is safe to take.

## Consequences

- Existing graphs need a migration: a head row for every live table, and the
  key marked on every existing table. A table that already has a different
  key is refused.
- Every commit rewrites the head row of each table it touches. This adds no
  new point of contention, because each commit already rewrites the branch's
  head row.
- To record inserted keys, data merges must leave the indexed path for a hash
  join. The RFC left that cost on large tables to be measured. The other route
  is an upstream change to the indexed path.
- A strict insert that meets a fenced conflict is refused, not retried.
- Neither half removes the cost of one commit for each write. Only work that
  can wait to be seen can avoid it, and the RFC left that to the write-ahead
  log of ADR 0018, which was later rejected.

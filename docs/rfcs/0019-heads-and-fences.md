# RFC 0019: Heads and fences

> **Archived. Do not edit.** This page records what was proposed and why it was
> replaced. It does not describe current behavior. To reopen the idea, propose a
> new RFC. The full text is in this file's Git history.

**Outcome:** replaced by two RFCs that took one half each. RFC 0023 built the
key fences. RFC 0024 took over the head rows, then measured the design and
rejected it.

## Problem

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

## Why it was replaced

- The two halves are separate decisions. Each is hard to reverse, and each needs
  different things from Lance and a different rollout.
- The RFC said that fences could start with new tables only. That was wrong.
  Lance checks for a conflict only from the side of the transaction that commits
  second. A write without a fence can still commit after a fenced one, so every
  write needs the fence and older binaries must be kept out. RFC 0023 requires
  both.
- The RFC proposed an edge's two endpoints as its key. RFC 0023 uses the edge's
  id.
- RFC 0024 measured the head rows. Finding a row through an index took a
  constant number of rows. The bytes read from the manifest table still grew
  with history.

## Rejected within the proposal

- **A copy of the current state in memory as input for a write.** A read can
  tolerate a copy that is slightly old. A write cannot: it would store a wrong
  commit for good.
- **Opening at the starting version before the fences exist.** One saved request
  is not worth a silent duplicate. With fences the same race becomes a conflict,
  and the saving is safe to take.

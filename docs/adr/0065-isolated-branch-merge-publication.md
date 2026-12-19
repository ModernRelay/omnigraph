# ADR 0065: Isolated branch merge publication

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-09, as RFC 0065
- **Outcome:** replaced by ADR 0067, Detached table commits, before any of it
  was built.

## Context

A merge changed its tables before it published the graph. When it failed between
the two, tables the graph was still using held part of its work. Recovery had to
work out what had happened and undo it before anyone could write again, so one
failed merge blocked every later write (issue #694).

## Proposal

- Build each merge's results on private Lance branches that no graph snapshot
  names, and leave the target's tables untouched.
- Make the whole result visible in one `__manifest` publication.
- Keep a durable record for each attempt, with three states: preparing,
  publication pending and abandoned. An abandoned attempt is garbage for
  `cleanup` to collect and never blocks a writer.

## Decision

### Why it was replaced

- It solved the problem for merges only. ADR 0067 applies one rule to every
  write: each table effect is a detached commit that nothing can see until the
  graph publishes it.
- It kept native Lance branches on the tables. Deleting one is not a
  compare-and-swap, so a delete in one process can race with a write in another.
- A Lance branch copies its parent's version history and adds an entry. If each
  write continued from the branch before it, that history would grow with every
  write. The proposal required a way to bound it and had not found one.
- It needed ancestry and retention support that Lance did not provide.

The proposal had considered detached commits and passed over them, because
Lance 11 needed extra work to continue from one and to keep it from being
collected. ADR 0067 and its follow-up, Detached-only tables, did that work.

## Alternatives

- **Clean up after a failed merge in the old protocol.** It still changes live
  tables first, and it does not cover a cancelled merge.
- **Private branches with no durable record.** After a crash, `cleanup` could not
  tell work in progress from garbage.
- **Delete the record as soon as an attempt fails.** A late write can recreate
  storage that nothing then knows to collect.
- **A new dataset path for each attempt.** It had to meet the same limits on
  history and retention, and nothing showed that it would.
- **A new transaction log or background queue.** It would be a second authority
  for work the existing records already describe.

## Consequences

### Kept by the replacement

- Prepare the result where no reader can see it, then publish once.
- A publication whose answer is lost is unknown, not failed. Not finding the
  result is no proof that it cannot still land.
- Age alone does not prove that an attempt was abandoned.

# ADR: Writes carried over row-preserving publications

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-11-10, as an RFC
- **Outcome:** accepted and shipped. It closed issue #1331.

## Context

A write prepares its work first, then takes the branch's lock and checks that the
branch has not moved. If anything was published in between, the write had to start
again, and an update or a delete was refused with a conflict.

`optimize` counted as a change, although it rewrites files and changes no row. With
steady writes on object storage, nearly every write during `optimize` started
again, and throughput collapsed.

## Decision

- A write is carried over a publication that changed no row. It keeps its prepared
  work and continues on the new head.
- The proof comes from stored data. The schema and the set of tables must be the
  same. Every table that moved must have the same row count, and every Lance commit
  between the old and the new version must be a compaction or an index build.
- The rule looks at what those commits did, never at who made them.
- For a table the write changes, Lance's own conflict check decides. An insert is
  compatible with a compaction. An update or delete of a row in a file that the
  compaction replaced is a conflict.
- The carry happens before the write has any lasting effect. The table keeps the
  compaction, and its history stays one chain.
- A write that cannot be carried runs its request again on the current head, with
  the branch's lock held from the start to the publication. Nothing in the same
  process can overtake it then, so it is sent back once at most.
- This covers updates, deletes and overwriting loads too. They read their rows
  again, which is what a caller who sent the request again would get.
- If the branch was created again, or the schema changed, a write that selects
  existing rows is refused instead. Its request may no longer mean the same thing.
- A caller who names the expected head always gets an exact check. Such a write is
  never carried.
- `optimize` no longer waits for writers.

The cost of the second attempt falls on others. While it prepares, other writers on
the branch wait. A schema change or a branch create waits as well, and can hold up
the writers behind it.

## Alternatives

- **Carry a write only if its own tables did not move.** Small writes create the
  files that `optimize` compacts, so the usual case is a write to the table that
  was just compacted.
- **Let the write win and discard the compaction.** A busy table would never stay
  compacted. The final check on the exact table version would also get weaker, and
  the table's history would split.
- **Write our own conflict check.** Lance already has one, and it can run before
  anything is committed.
- **Mark maintenance commits in the history.** It is a format change. It trusts a
  label instead of checking the data, and every later maintenance command would
  have to set it correctly.
- **Make `optimize` wait for running writes.** This was the earlier fix. It needs a
  second record of who is writing, it does not stop writers from sending each other
  back, and it gives up after a time limit. A narrower form still makes maintenance
  wait for writers.
- **Keep refusing updates and deletes when another write got in first.** Once the
  other writers were sure to finish, these lost almost every race. The caller could
  only send the same request again.

## Consequences

- Lance's conflict check now decides part of a write's outcome. A Lance
  release that changes its rules changes this behavior with it.
- The once-only bound holds inside one process. A write sent back by another
  process's publication can prepare again up to 32 times. One writing process
  stays the supported setup.
- The proof reads up to 32 commits for each table that moved, with the
  branch's lock held. Past that the write prepares again. After an `optimize`
  that compacted many tables, each overlapping write opens every one of them.
- No storage format changes. Older binaries read a carried write, and undoing
  the change leaves nothing behind.
- Three parts of the engine still decide on their own which Lance commits
  change no row, each with its own limits. One owner for that rule was left
  for later.

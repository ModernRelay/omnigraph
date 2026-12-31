# ADR 0023: Substrate-native key-conflict fencing

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-10, as RFC 0023
- **Outcome:** accepted and shipped. ADR 0067 later removed the recovery files
  that the original text relies on. RFC 0040 later gave the id column a new name
  on some graphs.

## Context

Two writers could both see that id `K` was absent, both insert it, and both
succeed. The graph put the two commits in order, but nothing told Lance that
they inserted the same key. The table then held `K` twice. Every later upsert,
edge lookup and merge then worked from a broken key.

Lance has a tool for this. A transaction can carry a filter: a compact summary
of the keys it inserted. If the filters of two concurrent transactions overlap,
the second one conflicts. But Lance checks only from the side of the transaction
that commits second. A write without a filter that commits after a filtered one
is accepted. So the protection works only if no writer ever leaves the filter
out.

## Decision

- The id column is marked as the primary key of every node and edge table. Lance
  does not enforce such a key by itself. The mark tells Lance which column the
  filter covers. It is set when the table is created and never changes. An
  edge's endpoints are ordinary columns.
- Every insert and upsert into these tables carries Lance's filter over exactly
  that column. A prepared write without the filter is refused.
- A plain Lance `Append` is never used on these tables, even when every row is
  believed to be new.
- A strict insert stays strict. An id that already exists is a `KeyConflict`,
  and the insert never turns into an upsert.
- The filter is approximate and can report a conflict that is not real. So
  before it reports a duplicate, a strict insert looks up its ids again. If none
  exists, it prepares the insert again.
- A retry runs the whole operation again from a new snapshot. Repeating only the
  commit is wrong, because an insert may have become an update and the checks
  may now give a different answer.
- A mutation or load writes each table in one transaction. It is refused before
  it changes anything if the input is over a fixed limit on rows or bytes. The
  caller splits a larger load, and each part is its own graph commit.
- A branch merge splits its rows into parts of that same size and publishes all
  of them together.
- A merge can skip looking for its new rows in the target. This needs proof from
  the complete source history since the branch point: each commit inserted rows
  only, and is marked as having checked that its ids were absent. The rows still
  commit with the filter. If any part of the proof is missing, the merge takes
  the general route.

The filter covers two inserts of one id and nothing else. Unique values on
different ids, edge endpoints and limits on the number of edges depend on the
check in ADR 0022.

## Alternatives

- **The two endpoints as the key of an edge.** An edge is identified by its id.
  Moving an endpoint is an update of the same edge.
- **Add the key to tables in existing graphs, or only to their new tables.** An
  older program could still write to that graph without a filter and commit
  second. Existing graphs were exported and loaded into a new graph, which older
  programs refuse to open.
- **Keep `Append` as a fast path for merges where every row is new.** "Every row
  is new" was decided from a snapshot, and another writer can make it false. The
  fast path had been added because the general merge ran out of memory on tables
  with embeddings (PR #277). That is why merges are split into parts.
- **One transaction for a whole merge.** Lance builds that join with no memory
  limit, so its memory use could not be bounded.
- **A lock table or a transaction manager in Omnigraph.** Lance already detects
  the conflict.

## Consequences

### Left out

- Support for several writer processes. The filter closes one race between them.
  Crash recovery at the time still needed a single writer process.
- Automatic repair of duplicate ids in an old graph. Choosing the right row
  needs knowledge of the application.

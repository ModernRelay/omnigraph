# ADR 0013: Write-path latency and bounded history cost

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-19, as RFC 0013
- **Outcome:** replaced by ADR 0022, Unified graph-write protocol, and ADR 0028,
  Stable schema identity and table incarnation. Part of it was built first: the
  cost tests, the direct table open, compaction of the internal tables, and
  commit history inside `__manifest`.

## Context

On object storage, writing one edge took hundreds of requests, and the number
grew with every commit in the graph's history. On an old graph one small write
took minutes. Tests did not show it, because the results were correct and a
local disk answers too fast for the cost to be seen.

There were three causes:

- Each write opened the same table many times through Lance's namespace layer.
  Each open looked up the latest version again, at a cost that grew with
  history. This was the largest cause.
- Each write read the internal tables in full. They gained a fragment (a set of
  data files) on every commit, and nothing compacted them.
- Each stage of a write read the current state from storage again, although the
  write had already captured a snapshot.

## Proposal

- A write is a function of one snapshot, captured once. Every stage before the
  commit reads that snapshot. Only the checks for other writers, at the commit,
  read fresh state.
- Open a table directly by its path and version. The Lance namespace is a
  catalog for finding a table, and a write already knows where its tables are.
- Use one publish routine for load, mutation, schema apply and merge, in place
  of four separate ones. The complete plan is stored before anything changes,
  and crash recovery runs the same plan as the live commit.
- Keep commit history in `__manifest` and publish it together with the table
  versions. Every write also updates one row for the head of its branch.
- Let `optimize` compact the internal tables too.
- Give each writer process an epoch: a number claimed by compare-and-swap and
  checked on every publication. A process that was replaced is then refused.
- Test cost as a contract: count storage requests at several history depths and
  require the count to stay flat. The test store must limit concurrency, because
  unlimited parallel requests hide growth that a real store would show.

## Decision

### Why it was replaced

- ADR 0022 turned the single snapshot and the single publication into one
  protocol for every writer. It also stated what a write must check again before
  it publishes.
- ADR 0028 replaced mutable table names with stable ids as the key of every
  table's history.
- The stored recovery plan became part of ADR 0022. ADR 0067 later removed the
  need for it.
- The writer epoch was not built here. The RFC Writer epoch fence on the branch
  manifest took it up later.

## Alternatives

- **Only cache schema checks and table opens within a request.** This saves a
  fixed part of the cost and leaves the part that grows with history.
- **Stop after the direct table open.** It removed the largest cause and shipped
  first. The internal tables would still grow, and the four publish routines
  would stay.
- **Turn Lance's automatic cleanup back on.** It deletes old table versions that
  `__manifest` still points to.
- **Compact during every Nth write.** It puts a sudden cost on that one write. A
  separate maintenance pass can find the same work without a queue.
- **Compare the versions of the tables a write only read, and nothing more.** A
  prototype had no effect. Two writers that touch different tables change no
  common row in `__manifest`, so neither one conflicts or checks again. One
  could remove a node by overwriting its table while the other added an edge to
  that node. The branch head row gives them a common row.
- **A lease with a time limit, in place of the epoch.** A stalled writer can
  wake up after its lease has ended and still write. The epoch stops it at
  publication.
- **Replace `__manifest` with one flat file.** It is cheaper to read and needs
  no compaction. The Lance table was kept because it matched the multi-table
  transactions that Lance was planning, which would have replaced either form.
  The RFC said to look at this again if that Lance work came late.
- **Wait for Lance multi-table transactions.** They were an early proposal that
  depended on other unbuilt work.

## Consequences

### Left out

- Deleting old `__manifest` versions. Lance commits a version by creating its
  file only if it is absent. If cleanup has deleted that file, a stalled writer
  can create it again and believe that its commit succeeded. Deletion first
  needs a durable lower limit that every writer checks.

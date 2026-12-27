# ADR 0057: Accepted-context reuse and bounded merge preparation

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-05, as RFC 0057
- **Outcome:** accepted; the reuse of the captured context shipped in PR #662.
  Parallel preparation missed its own speed gate and was not adopted: PR #668
  was closed, and merges kept preparing one table at a time.

## Context

A branch merge prepared each touched table before it wrote anything. Two costs
repeated for every table.

- The merge opened an existing target table through the generic mutation
  opener. That opener resolved the branch again, and read and checked the
  schema again, although the merge had already captured both and would check
  them again before its effects. In the measured fixtures this was eight extra
  storage requests per table.
- Tables were prepared one after another. Most of that time was spent waiting
  for storage, and preparing a second table could overlap the wait without
  changing what the merge published.

An earlier prototype showed that overlap gave the larger gain.

## Decision

### Reuse the captured context

- When a merge opens an existing target table, it uses what its own attempt
  already holds: the table's catalog entry, with its stable identity and path,
  the table's native branch binding, and the existing storage boundary. There is
  no new transaction type, cache, or copy of authority that can be refreshed on
  its own.
- The opener always returns an opened table. The effect phase uses that same
  table and does not reopen a table head after the effects start. An inherited
  target that needs a first-touch fork keeps the deferred-fork path.
- Every existing check stays: the schema-apply exclusion, the recovery
  barriers, the revalidation of merge inputs, and the final authority, manifest
  version and physical baseline checks. A failed check follows the existing
  retry rule, and a new attempt captures its whole view again.

### Prepare tables in parallel, within bounds

- Up to four eligible tables are prepared at once, through the existing
  classifier and staging code. Results are collected in the original table
  order, so conflicts and errors come out in the same order as before. Blob
  tables keep the serial path.
- A worker may write only its own scratch datasets. It never touches a graph
  table, a native ref or recovery state, and it never publishes.
- Extra memory held by parallel work is charged to one allowance per merge,
  four times the keyed-write limit (128 MiB). Under pressure the merge settles
  the current window, discards its work, and tries again at two tables, then at
  one. One table at a time keeps today's limits, so a merge that fit before is
  never refused because of the parallel allowance.
- Only small snapshots of known size qualify. Anything else is prepared
  serially.
- Workers stay inside the merge. On an error or a cancel, every worker settles
  before its scratch is cleaned up. HTTP merges stay at one table, because a
  disconnect dropped the request that owned the work.
- Validation, lock order, serial table effects and the one graph publication do
  not change.
- Production stays at one table until the gates pass: at least a 2× median
  speedup at eight and 29 tables over the serial path that already reuses the
  context, no more than 10% slower at one table, and evidence for memory,
  cancellation and recovery.

### What was built

Context reuse shipped on its own. The scheduler came close to 2× at both sizes
but stayed under it, and about half of the remaining time was serial
publication, which it does not overlap. Its pull request was closed, and no
production path ran more than one table at a time.

## Alternatives

- **Keep the current behavior.** It keeps the repeated reads and the serial
  waits.
- **Context reuse alone.** Kept as an independent first step. On its own it
  gives a smaller gain.
- **Parallel preparation alone.** It leaves the repeated opener work.
- **A global schema cache.** It brings lifetime and invalidation problems, and
  it does not reuse the native binding. Reuse within one attempt is enough.
- **Parallel table commits, or shorter locks.** They change what recovery must
  handle, and need a proposal of their own.
- **Lance merge-insert in place of the comparison.** It is an upsert. It has no
  graph ancestry, no three-way conflicts and no validation across tables.
- **Persistent catalog and fragment trees, or precomputed merge bases.** They
  address catalog and history cost, but are a much larger storage change.

## Consequences

- No new flag, request field or environment variable. Storage, wire formats
  and merge outcomes do not change, and each part can be reverted on its own.
- Merge cost still grows with catalog size, history depth and unrelated
  fragments. This decision does not change that.
- Concurrent merges into different targets still wait on the same graph-wide
  coordination.

### Left out

- Parallel merge preparation, dropped after it missed its gate. The remaining
  merge time is in serial publication and in history resolution, which need
  their own work.

# ADR 0027: Lineage-based merge deltas

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-10, as RFC 0027
- **Outcome:** accepted and shipped in PR #540, with one change of method. The
  draft expected to find changed rows through Lance's row version columns. What
  was built compares the files of the two table versions instead.

## Context

A three-way merge found what had changed by reading the base, source and target
tables in full, wide columns such as embeddings included. A change to one row
could cost as much as reading every row.

Two facts blocked the obvious fix, which was to select rows by the version that
last changed them:

- Selecting on a version column still reads that column for every row.
- A deleted row is gone from the version that deleted it, so no column there can
  reveal it. Finding deletions meant comparing every id in both versions.

## Decision

- Find the rows that may have changed from storage metadata, then read full rows
  for those candidates only.
- Lance stores a table as fragments, and it never rewrites a data file in place.
  A fragment with the same files in two versions holds the same rows, so the
  merge skips it without reading it.
- When only a fragment's list of deleted rows changed, the difference between the
  two lists gives the candidates. When a fragment is new, gone or rewritten on
  one side, all of its rows are candidates.
- The candidates may include rows that did not change, such as rows that
  compaction moved. They must never leave out a row that did.
- The same three-way comparison as before decides each candidate. Conflict kinds,
  delete rules and constraint checks do not change.
- The full ordered comparison stays as the fallback. A merge uses it when the
  metadata cannot prove that the candidates are complete, or when there are too
  many of them. Missing the fast path never fails a merge.
- One mode runs both methods and fails if they disagree, so tests can hold the
  fast path to the full comparison.

## Alternatives

- **Select rows by Lance's row version columns.** For the two reasons under
  Problem.
- **Wait for a change log from Lance.** It needed a public interface that lists
  deleted rows between two versions. A prototype or a private interface was not
  enough to depend on.
- **Store the deleted ids with each graph commit.** This is a new storage format
  with its own compatibility cost, for facts the existing metadata already gives.
- **Ship inserts and updates first, and keep the full scan for deletes.** A merge
  with one delete would still read every id, so the cost claim would be false.
- **Remove the full comparison.** No metadata covers every shape of change, and
  missing metadata must never break a merge.

## Consequences

### Left out

- Diffs and the change feed had the same cost. This RFC meant to cover them, but
  Change discovery by fragment and row identity did that later.

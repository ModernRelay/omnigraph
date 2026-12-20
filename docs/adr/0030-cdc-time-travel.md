# ADR 0030: Graph diffs, change feeds and retained history

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-05, as RFC 0030
- **Outcome:** accepted. The commit diff, the change feed with its baseline, the
  graph diff, branch review and the merge dry run shipped. Entity history, a
  publication time and crossing a schema boundary were not built.

## Context

Callers needed to know what changed in a graph: what one commit did, what a
branch did commit by commit, and how two points differ. The only answer was a
net diff for embedded Rust callers, in table terms. It reported a rewrite with
equal values as an update.

Lance tracks which rows a table version inserted or updated, but it keeps no
complete record of deleted rows, and cleanup can leave holes in a table's
history. The graph's lineage already named each commit, its parents and the
table versions it published.

## Decision

### One model of a change

- A change is said in graph terms: node or edge, type (a stable opaque id and
  its name), entity id, operation (`INSERT`, `UPDATE`, `DELETE`) and exact
  values. Tables, files, versions and row addresses never appear.
- An insert carries the new values, an update the old and the new, and a delete
  the old. An edge's endpoints belong to each set of values.
- The two states alone decide the operation: absent then present is an insert,
  present with different values an update, present then absent a delete, equal
  values nothing. Values compare by type, so null is not empty. Lance's row
  stamps and transactions only narrow down which rows to compare.
- Adding or removing an empty type emits no changes. Adding or removing a type
  that holds rows, or changing the user schema of a type present on both sides,
  stops the diff with a schema-boundary error. This check covers every changed
  type, even those outside the filter.
- Nothing new is stored: no change log, delete tombstone, cursor registry or
  retention mark. One advisory mark on a keyed update, saying it deleted
  nothing, lets a diff skip the full delete comparison.

### Three surfaces on one enumerator

- **Commit diff.** One commit against its first parent. The cause (commit,
  parents, branch, actor, `authored_at`) appears once per commit.
- **Change feed.** Those commits in first-parent order on one branch. A merge
  commit carries its changes against its first parent, and names the merged
  parent in its cause.
- **Graph diff.** The net changes between two read targets, or between a branch
  and its merge base, with no cause. History in between is never folded, so a
  reverted update shows nothing. This was added in October 2026, with
  `branch merge-base` and `branch merge … dry run`. The dry run reports the
  outcome or the conflicts, writes nothing, and needs only read access to both
  branches.
- These are GQ branch statements beside ADR 0055's. The CLI and HTTP routes
  wrap the same call. The table-shaped diff was removed.

### Paging and the cursor

- A page token continues one bounded answer. A cursor resumes the feed after a
  whole commit. They are separate, opaque and versioned, and each refuses the
  other's place.
- The caller keeps the cursor; the server stores nothing per consumer. Delivery
  is at least once, so a consumer applies each commit by its id.
- A feed starts now, after a named commit on the branch, or at the beginning.
- A baseline returns an exact snapshot of one commit and the cursor after it,
  taken together. It is the only reset after a gap.
- Filters choose kind, type by name and operation, and tokens are bound to them.
- A request limits commits examined, changes returned and bytes. A large commit
  is split in a fixed order. A change larger than the byte target travels alone
  on its page, never cut.

### History and time

- There is no single retention floor. A commit is readable when every table
  version it needs still opens. Otherwise the answer is a typed gap.
- There is no selection by time. A commit's stored time is when its author
  started it, so it is named `authored_at`. A derived publication time was a
  later, optional phase.
- Crossing a schema boundary was also deferred. Each side would use its own
  stored schema, starting with added properties and types. The format of its
  schema record, how a consumer opts in, renames, drops, enum and nullability
  changes, the baseline and retention were left undecided.

## Alternatives

- **Expose Lance's own changes.** Consumers would depend on the storage layout.
- **Delete tombstones or a change-log table.** They change every write path and
  the storage format, and become a second record.
- **Lance's deleted-row scan or transaction files as the record of deletes.**
  Compaction drops deleted rows, whole-fragment deletes do not show, and cleanup
  removes transaction files.
- **A cursor kept by the server, or push delivery.** Polling with a cursor the
  caller keeps needs no server state. A push transport can wrap it later.
- **One retention watermark.** Cleanup works per table and leaves holes.
- **`--at-time` by searching commit times.** The time is the author's, it is not
  in order, and reading every timestamp reads every manifest.
- **One token for pages and feed position.** A caller could save a cursor in the
  middle of a commit.
- **Both parents of a merge in the feed.** The feed follows first parents. The
  merged parent is named in the cause.
- **A graph diff built from feed commits.** It fails once history in between is
  cleaned up. Comparing the two ends is direct.

## Consequences

- A feed that reaches a schema boundary stops and requires a new baseline.
  Even an added property on a type outside the filter can stop it (#1048).
- A full comparison costs as much as the table is large. The fast path covered
  one write apart, until ADR Change discovery by fragment and row identity
  covered wider windows.
- Page tokens and cursors are checked for damage, not signed (#1009).
- A cursor does not hold history. Cleanup can force a new baseline.
- Detached-only tables later made each table write record the ids it deleted,
  and the feed reads deletes from there.

### Not built

- Entity history: an entity's changes newest first (#1472).
- A derived publication time. It was optional.
- Crossing a schema boundary. #1048 asks for the added-property case and for a
  boundary limited to the filtered types.

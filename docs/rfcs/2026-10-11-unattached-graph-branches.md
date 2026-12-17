# RFC: Unattached graph branches

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped.

## Problem

Some benchmarks need a series of writes in which each write builds on the result
of the one before, while the branch they started from stays unchanged.

An unpublished commit (`as commit`) could not be extended by another write. A
temporary named branch could hold the series, but then every write also publishes
to that branch. The benchmark wanted the cost of a write without that part.

## Decision

- `as unattached branch` stores the result of a write as a snapshot: a commit that
  is on no branch and can never be published. `as unattached branch on <id>`
  builds the next snapshot on an earlier one.
- There is no branch name and no stored tip. Each write returns a new id, and the
  caller keeps the latest. Two writes on the same base give two independent
  snapshots.
- A write that changes nothing creates no snapshot.
- The first snapshot starts from the head of a named branch. That branch governs
  the whole series: its policy decides who may read, write and drop, and its life
  limits the series. The snapshots are not private to the actor who made them.
- All snapshots of a series expire when that branch gets a new commit, or is
  deleted or created again. When the evidence about the branch is incomplete, the
  snapshot is kept and the operation is refused.
- Each snapshot stores the complete state, so a read never replays earlier writes.
- A snapshot is found only through a reserved Lance tag that carries its id and the
  id of the first snapshot. The write is acknowledged after the tag is confirmed
  and the branch is checked again.
- A snapshot gets a fresh id that is never used again for a published commit.
- `commit publish` refuses every snapshot before it changes anything, with an error
  code of its own.
- `commit drop` removes the snapshot and everything built on it, children before
  their parents. If it stops halfway, the same call finishes the work.
- Results and listings state the kind of a commit: published, unpublished or
  unattached. The existing "published" flag alone cannot tell the last two apart.
- The new kind needs a new storage format, so that an older binary refuses the
  graph before it writes or cleans up.

## Rejected

- **A temporary named branch.** It stays the right tool for ordinary work, and the
  baseline to compare with. It cannot show what a write costs without publishing.
- **A separate unpublished commit for each write.** No write can build on another.
- **Let unpublished commits be extended.** They can be published. A chain of them
  raises questions about partial publication, identity and lifetime that this
  need does not.
- **A hidden branch with a tip kept by the server.** It needs more discovery,
  policy and cleanup than a tip the caller keeps.
- **Keep only the table changes, with no snapshot.** The next write would have no
  complete state to read.
- **Use the same tag form as unpublished commits.** Every reader would have to open
  each tag to learn its kind. With the first snapshot's id in the tag, a drop finds
  everything built on it by name.
- **Work out the first snapshot by following parents.** One unreadable ancestor
  would block every later snapshot, so each one stores the id.
- **Drop only the named snapshot.** Later snapshots would be left with a missing
  ancestor.

## Left out

- Publishing or merging an unattached series, and a branch tip stored by the
  server. Either needs its own RFC.

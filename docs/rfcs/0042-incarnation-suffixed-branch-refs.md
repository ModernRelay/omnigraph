# RFC 0042: Incarnation-suffixed native branch refs

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. It closed issue #562. The naming rule stands.
Two other parts were replaced later: Detached-only tables stopped creating table
forks, and Branch existence in the catalog moved the record of which branches
exist out of the Lance ref.

## Problem

The storage path of a graph branch came from its name. Deleting a branch and
creating it again under the same name reused the same paths. Version numbers
start again in the new branch, so one path meant different bytes in each life.

A process that still held cached file metadata from the old branch applied it to
the new one. Reads then failed or silently returned old rows. A late delete of
the old branch could also remove files of the new one.

## Decision

- Each life of a branch has its own Lance ref, named `{logical}.{ULID}`: the name
  the user gave, then a unique id. A branch created again gets a new path, so
  nothing cached for, or left behind by, the old one can be mistaken for it.
- Users name a branch by its logical name only. The suffix cannot be used to
  address a branch.
- A branch name is refused everywhere, reads included, if any part of it ends in
  what looks like such a suffix. An internal name can therefore never be reached
  from outside, and access policy never sees one.
- A branch created before this change keeps its plain name and still works.
- If one logical name has two live refs, the operation is refused and the error
  names both. The engine does not guess.
- `branch delete` marks the ref as retired, archives its contents and then
  removes it. The stored history stays, because other branches and later merges
  may need it. Only an explicit `cleanup` reclaims it, after it proves that
  nothing does.
- An older binary refuses the graph. It would otherwise show retired branches as
  live.
- A table fork, the Lance branch that a table then got at a graph branch's first
  write, also has a unique name. Its owner is recorded in metadata and is never
  read from the name.

## Rejected

- **Clear the caches when a branch is created or deleted.** This cannot reach
  another process, another open handle, or a cache load that is already running.
- **A row for each branch in the main catalog** (PR #578). At the time this was a
  second record beside the ref that had to be kept in step, and it added a
  catalog commit to every create and delete. Branch existence in the catalog
  later took this route, with the row as the only authority.
- **Separate status rows, or a queue of branches to retire.** The ref can hold the
  state itself. A queue would make a branch's existence depend on when the queue
  was processed.
- **Keep every retired ref in place for good.** This was decided and then
  reversed. Listing branches would get slower with every branch ever deleted.

# ADR 0068: Graph commit record

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-15, as RFC 0068
- **Outcome:** the proposal was never built and is out of date. A later draft,
  Graph writes through one log, takes up the idea in another form. An amendment
  to this RFC did ship: the area that keeps old commits readable after a storage
  upgrade.

## Context

Every graph commit was a write to `__manifest`, a Lance table, and everyone who
needed the current state had to combine that table's rows. Both costs grew as
history grew. In production, small writes took many seconds because of it.

## Proposal

- A graph commit becomes one small file that never changes. Its name is the next
  number on its branch. Creating the file, only if it does not exist yet, is the
  publication. When two writers want the same number, one wins.
- The file holds the parent commit, the actor, the schema and the new version of
  every table the commit touched.
- The current state is the newest checkpoint, a file that lists every table
  version at one commit, plus the few commits after it. The cost of a read then
  does not depend on the length of history.
- Checkpoints can be rebuilt from the commits. They are never the authority.
- Each branch is its own series of commit files, and `__manifest` is removed.

## Decision

### Why it was replaced

- The growth was solved another way. `__manifest` stayed and now keeps only a
  branch's newest commits. Older ones move to files under `__history` that never
  change.
- The later draft goes further than this one. It proposes one log for the whole
  graph in place of one series per branch, so commits on different branches can
  share one storage write, and a small write can carry its rows in the log.

## Alternatives

- **Keep `__manifest` and compact it more often.** Compaction reduces the number
  of files, not the number of rows to read.
- **Keep one row per table for the current state inside `__manifest`** (RFC 0024).
  Finding those rows still scans a table as large as the history.
- **Keep the current state in an external database.** It adds a service for
  something the object store already does, which is to create a file only once.
- **Lance's own catalog of tables.** It has the same shape and the same cost. Lance
  stopped writing to it on every commit.
- **Wait for Lance to commit several tables at once.** That work had stalled, and
  its design went through the same catalog.
- **Store the whole graph in one Lance table.** The stronger end state, at the
  price of a full rewrite.
- **Record in each commit which rows it changed.** Noted as an idea only. It
  repeats what Lance data already shows, so it would need a check and a fallback.
  Change discovery by fragment and row identity later reached the goal without
  it.

## Consequences

### What shipped: the legacy commit area

The id of a newer commit contains the address of its record. The ids from before
the upgrade do not. So the offline upgrade writes the old commits once, as Lance
files, with small lookup files that lead from a commit id to its record. Nothing
writes there again.

#### Why this is not a deny-list shape

The architecture rules reject three things this could look like: storage machinery
that Lance already provides, a second copy of the truth, and rebuilding all of
history for one request.

- **The records are Lance files.** The code that writes and reads every other
  history file writes and reads these.
- **The lookup files are written once.** The Lance way would be a table with an
  index. That brings versions, transactions and index files for content that one
  offline process writes and nobody changes, and a lookup would read more. With no
  later writer there is nothing to coordinate.
- **They are not a second copy of the truth.** After the upgrade, `__manifest`
  holds only the head of each branch. These files hold the only record of the
  commits before it. The lookup files are derived from them, and neither is ever
  rewritten, so they cannot drift apart. The upgrade checks every file against a
  stored digest before it activates the graph.
- **No read rebuilds history.** Once the directory of the area has been read,
  finding a commit by id takes one lookup file and one read of its record.

The lookup has two levels because a single list of a million commits would be
larger than the cache that has to hold it.

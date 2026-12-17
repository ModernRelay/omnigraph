---
rfc: "2026-11-19-branch-row-in-the-catalog"
title: "Branch existence in the catalog"
track: maintainer
status: draft
implementation: in-progress
authors:
  - azimafroozeh
created: 2026-11-19
updated: 2026-12-17
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - "the stamp order with 2026-10-16-graph-access-serving-and-cross-process-writes and PR 963 (schema apply with live branches)"
---

# RFC: Branch existence in the catalog

The design is built, from storage format 18 up. One question in `blocked_on` was
never closed: the order of its storage format beside two other designs. How it
works today is in [recovery](../dev/recovery.md), [writes](../dev/writes.md) and
[versioning](../dev/versioning.md). The full text before this page was shortened
is in this file's Git history.

## Problem

Whether a branch exists was recorded in a Lance ref file, outside the catalog.
The catalog is `main`'s `__manifest`, where every change is one
compare-and-swap. A ref file has no such check: deleting a branch took two
unconditional writes and a conditional one, each with its own recovery rule, and
only a lock inside one process kept a create and a cleanup apart. Listing
branches or finding one by name read a directory for a fact the catalog could
hold.

## Decision

A branch exists when `main`'s catalog holds a row for it. The row is the only
authority. It records the branch's internal name, which is the logical name and a
unique suffix, its Lance identity, and the point it starts from. A name that is
created again is a new branch with a new identity and its own files.

An existing graph gets its rows through the offline `omnigraph upgrade`. An older
binary refuses the graph.

### Create

Creating a branch publishes the row first and writes the branch's files second.
Two creates of one name race on `main`'s version, and the loser is refused with
`branch_exists`. If a create stops between the two steps, the branch is listed as
not ready. It refuses reads and writes with `branch_not_ready`, and
`branch delete` removes it.

### Delete

Deleting a branch first publishes a tombstone on the branch itself, then retires
its row on `main`. The tombstone makes a write that was already under way fail
with `branch_deleted`. If a delete stops between the two steps, the next
`branch delete` finishes it.

Only the tombstone ignores the writer epoch, the check that stops a displaced
writer. Otherwise a process that exited could keep a branch from ever being
deleted.

### Readers

Every reader of a branch's existence or identity reads the rows of the `main` it
already holds. A row lives in the version file that every open reads, so a create
or a delete adds no data file and no read. A branch whose own files carry a
tombstone refuses reads and writes, even while its row is still live.

### The collector

`cleanup` reclaims the files of a branch that no row names. It needs no age
limit, because the row always comes before the files. It keeps files that a tag,
a retained version or another branch still needs, and it removes a retired row
once the branch's files are gone.

### Changed for Lance 15

The design first removed the ref file. Lance 15 cannot open a branch without
one, so the file stays as a copy of the row: it is written after the row, and
only if absent. The row still decides whether the branch exists. `cleanup`
removes the ref after it has reclaimed the files.

## Rejected

- **Keep the ref file as the authority.** Every lookup lists a directory, a
  delete needs three recovery rules, and the catalog holds a second truth.
- **A row and a ref file with equal authority.** Two records of one fact can
  disagree.
- **Write the files before the row.** Files with no row could then be a create in
  progress or garbage, and `cleanup` would need an age limit to tell them apart.
- **Retire the row with no tombstone.** A write already under way would succeed on
  a branch that no longer exists.
- **Store the row in the catalog's data file.** It costs one more write for each
  create and delete, for a few hundred bytes.
- **Let Lance rebase the row's commit.** A rebase does not check again that the
  name is free.
- **Keep every branch's head in `main`'s catalog.** Every write on every branch
  would then compete for one version.
- **A marker that allows rows without a format change.** One binary would carry
  two protocols for as long as the graph lives.

## Left for later

- Creating a branch without writing any files until its first change. A delete
  can race that first write, and the race has no answer yet.

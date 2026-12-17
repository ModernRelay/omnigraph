---
rfc: "2026-11-10-graph-shallow-clone"
title: "Graph shallow clone"
track: maintainer
status: draft
implementation: in-progress
authors:
  - azimafroozeh
created: 2026-11-10
updated: 2026-12-17
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - "Route agreement for every engine-target scenario of `benchmarks/benchmarks.yaml`: the three thresholds of Evidence and tests hold on every one of them, and the Route agreement table lists each with the date of its run."
  - "The route comparison of Evidence and tests repeated on Linux with XFS, where the harness's restore is a verified byte copy."
---

# RFC: Graph shallow clone

The design is built for local and S3 storage. Two benchmark comparisons are
open, listed in `blocked_on`. How to serve a clone is in
[Serve a graph shallow clone](../user/operations/shallow-clone-server.md). The
full text before this page was shortened is in this file's Git history.

## Problem

The benchmark harness needs a fresh copy of a graph for every repetition.
Copying it costs time that follows the size of the graph, and on some
filesystems every byte is copied and checked. The same need exists outside the
harness: private, repeatable work on a frozen graph without copying it.

## Decision

- A graph shallow clone starts with everything another graph, its base, holds:
  every branch, version, commit and index. It copies nothing and never writes
  the base.
- Everything the clone writes goes to its own root. Two clones of one base do not
  see each other, and dropping a clone is deleting its root.
- The clone works below Lance, in the object store. A read looks in the clone's
  root first and then in the base. A listing is the union of both.
- A delete of a base object is recorded as an empty marker object in the clone's
  root, written before the delete takes effect, so the object stays deleted when
  the clone is opened again.
- A conditional write keeps its meaning. Creating an object the base already
  holds is refused, so the clone commits versions the way an ordinary graph does.
- The markers live in a reserved directory, `__clone`. It is hidden from reads
  and refuses writes. A root that holds it cannot be the base of another clone.
- Two ways in exist. `--base` on the CLI opens one graph over its base, and
  `--base` on the server serves a whole cluster root over its base. A server on a
  clone refuses deployments.
- An ordinary graph does not change: there is no new storage format.

## What the caller must do

Nothing checks these:

- The base must not change while a clone of it exists. `cleanup` on the base
  removes objects that a clone still reads.
- Only one process may use a clone's root at a time.
- A clone must always be opened over the base it was created from. The clone does
  not record which one that was.

## Why read-through storage is not a deny-list shape

The [deny-list](../dev/invariants.md#deny-list) rejects a storage primitive that
Lance already owns. Lance owns the shallow clone of one dataset at one version.
A graph is many datasets, a `__manifest` that names exact versions of them, and
history files beside them, so cloning each dataset does not clone the graph.
Read-through storage sits under the object-store interface that Lance takes from
whoever embeds it. It has no logic for manifests, versions, refs, transactions
or indexes: Lance still owns every dataset in a clone.

## Rejected

- **Copy or restore the graph every time.** It stays the default for recorded
  benchmark runs, but its cost follows the size of the graph.
- **Filesystem clones.** They work on one filesystem at a time and not at all on
  object storage.
- **A scratch branch for each run.** It writes to the original graph, so damage is
  found afterwards and not prevented, and the branch shows up in listings.
- **Undo the writes after each run.** Undoing them correctly is a second
  implementation of every write.
- **Remember deletes in memory only.** They are forgotten at the next open, and
  the deleted objects come back.
- **A special address for clones.** A clone has two locations, and every function
  that reads an address would have to learn both.

## Still open

- The benchmark results must match an ordinary copy for every engine scenario in
  `benchmarks/benchmarks.yaml`. Only some are tested today.
- The same comparison has to run on Linux with XFS.
- `cleanup`, `optimize` and a storage upgrade on a clone are not refused, and
  their effects are not defined.

## Left for other designs

- A command that creates, lists and drops clones. It needs a clone that records
  its base and a rule that keeps the base unchanged.
- A form built on Lance's own shallow clone. It would be tested against this one.

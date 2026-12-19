# ADR: Graph shallow clone

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-11-10, as an RFC
- **Outcome:** accepted and shipped for local and S3 storage, in the benchmark
  harness, the CLI, the GQT runner and the server. The route comparison over
  every benchmark scenario and on Linux with XFS was not run.

## Context

The benchmark harness needs a fresh copy of a graph for every repetition.
Restoring a copy costs time that follows the size of the graph: on APFS it
follows the number of files, and on XFS every byte is copied and checked. The
same need exists outside the harness: private, repeatable work on a frozen
graph without copying it.

Lance has a shallow clone, but it clones one dataset at one version. A graph
is many datasets, a `__manifest` that names exact versions of them, and history
files beside them, so cloning each dataset does not clone the graph. The
deny-list rejects a storage primitive that Lance already owns, so a graph
clone needed an argued case.

## Decision

- A graph shallow clone starts with everything another graph, its base, holds:
  every branch, version, commit and index. It copies nothing and never writes
  the base.
- Everything the clone writes goes to its own root. Two clones of one base do
  not see each other, and dropping a clone is deleting its root.
- The clone works below Lance, in the object store. Read-through storage is
  built from two stores, the base and the clone root. A read looks in the
  clone root first and then in the base. A listing is the union of both. The
  base is listed once, when the storage is built.
- A delete of a base object is recorded as a whiteout, an empty marker object
  in the clone root, written before the delete takes effect. The object stays
  deleted when the clone is opened again.
- A conditional write keeps its meaning. Creating an object the base already
  holds is refused, so the clone commits versions the way an ordinary graph
  does.
- Whiteouts live in a reserved directory, `__clone`, beside a marker written
  when the clone root is first used. The directory is hidden from reads and
  refuses writes. A root that holds it cannot be the base of
  another clone, and cannot be opened without its base. A root that holds
  objects but no marker is refused as a clone root.
- A clone belongs to the storage a handle is opened with, not to its address.
  The contract names no backend; local directories and S3 prefixes are the two
  forms built. Both roots must be of one kind, and neither may contain the
  other.
- The ways in are the harness's clone route, `--base` on the CLI and the GQT
  runner, which open one graph over its base, and `--base` on the server,
  which serves a whole cluster root over a base cluster root, each graph as a
  clone. A server on a clone refuses deployments, the bootstrap handoff and
  identity trust.
- An ordinary graph does not change. There is no new storage format.

### What the caller must do

Nothing checks these:

- The base must not change while a clone of it exists. `cleanup` on the base
  removes objects that a clone still reads.
- Only one process may use a clone's root at a time.
- A clone must always be opened over the base it was created from. The clone
  does not record which one that was.

### Why this is not a deny-list shape

Read-through storage sits under the object-store interface that Lance takes
from whoever embeds it. It has no logic for manifests, versions, refs,
transactions or indexes. Lance still owns every dataset in a clone.

## Alternatives

- **Copy or restore the graph every time.** It stays the default for recorded
  benchmark runs, but its cost follows the size of the graph.
- **Filesystem clones.** They work on one filesystem at a time and not at all
  on object storage.
- **A scratch branch for each run.** It writes to the original graph, so
  damage is found afterwards and not prevented, and the branch shows up in
  listings.
- **Undo the writes after each run.** Undoing them correctly is a second
  implementation of every write.
- **Remember deletes in memory only.** They are forgotten at the next open, and
  the deleted objects come back.
- **A special address for clones.** A clone has two locations, and every
  function that reads an address would have to learn both.
- **Name the server's base in an environment variable or in the cluster's
  declaration.** A variable is missing from the command line an operator
  reads, and a field would make the clone part of the cluster's desired state.
- **Clone each dataset with Lance's own shallow clone.** Not rejected but left
  for its own design: the graph metadata around it was not designed.

## Consequences

- The caller's duties are not enforced. A clone opened over the wrong base is
  not detected, and `cleanup` on a base can break its clones.
- Building the storage lists the whole base, history included. A server on a
  clone pays this at start, once for the cluster and once for each graph.
- A clone root is not an ordinary root. Opened without its base it is
  incomplete. Clone roots are disposable, with no upgrade path and no way to
  turn one into an ordinary graph.
- The route agreement check ran on ten of the benchmark's engine scenarios,
  not all of them (#1762). The timing
  comparison ran on macOS with APFS only, not on Linux with XFS, where a
  restore is a full byte copy (#1762).
- `cleanup` and `optimize` on a clone are not refused, and what they do there
  is not defined (#1763).

### Left for other designs

- A command that creates, lists and drops clones. It needs a clone that records
  its base, a rule that keeps the base unchanged, and a bound on the cost of
  listing the base.
- A form built on Lance's own shallow clone. It would be tested against this
  one.

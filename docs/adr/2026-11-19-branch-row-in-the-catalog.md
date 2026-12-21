# ADR: Branch existence in the catalog

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-11-19, as an RFC
- **Outcome:** accepted and shipped in storage format 18.

## Context

A Lance ref file used to decide whether a graph branch existed. A create or
delete could race with another writer or with cleanup because the ref and
the catalog had separate publication points. Only a lock in one process
kept those operations apart.

## Decision

### The publication

A live registration in the `main` branch's `__manifest` determines whether a
branch exists. It records the logical name, a unique native name, the Lance
identity and the fork point. Reusing a logical name creates a new identity
with its own files. The registration lives in the manifest's configuration
map, so it shares the catalog's version check without a separate data file.

### Create

Create registers the branch on `main` before writing its files. Each attempt
checks the name again. A competing create that lost the race refuses with
`branch_exists`. The winner installs the native ref and shallow-clones the
registered fork point, then checks that deletion did not overtake it.

The first design omitted the ref. Lance 15 needs it to open the tree, so
the engine writes it only if absent and checks it against the registration.

### Delete

Deletion checks the writer epoch on `main`. For a ready branch it publishes
a tombstone on the branch's own chain and settles its history. The tombstone
ends the chain without requiring the departing writer's epoch. A writer that
lost the race can no longer publish. Deletion then retires the registration
on `main`. A retry can finish this step after a crash. A branch with no tree
needs only the retirement step.

### Readers

A reader resolves branch identity from the same version of `main` it already
holds. A registered branch without a tree appears as `not_ready`.
Reads and writes refuse with `branch_not_ready`. A tombstoned branch refuses
both with `branch_deleted` even if the registration is still live.

### The collector

Registration precedes the tree, so cleanup can reclaim an unregistered
graph tree without guessing its age. It preserves trees needed by tags,
retained snapshots, active readers and other branches, including the fork
point of a pending creation. Once a tree is reclaimed, cleanup can remove
its native ref and retired entry. Independent native table branches have
their own retention rules.

## Alternatives

- **Let the ref and the row both decide.** They can disagree after a crash.
- **Create the tree first.** Cleanup cannot distinguish abandoned files from
  a creation in progress.
- **Retire the row alone.** A concurrent writer can still publish to a ready
  branch after its deletion.
- **Keep every head on main.** Unrelated branch writes would contend for the
  same catalog version.

## Consequences

- Creates and retirements contend for a version on `main`. Ordinary writes
  to different branches keep independent publication points.
- A failed create can leave a visible registration that a delete must retire.
  Deferring tree creation until the first write would introduce a race
  between that write and deletion. The decision left that out.

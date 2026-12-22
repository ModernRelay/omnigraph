# ADR 0062: Manifest version as the table registration clock

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-07, as RFC 0062
- **Outcome:** accepted and shipped. It changed the storage format, and it
  amends the row key that ADR 0028 defined.

## Context

The catalog, `__manifest`, records which version of each table a branch uses.
Each such record is a registration. When a branch had several registrations of
one table, the one with the highest Lance version number was taken as current.

Lance numbers the versions of a branch on from the point where it was forked. So
`main` and a branch forked at version 2 both create versions 3, 4 and 5, for
different data. The numbers do not say which registration is newer:

- A merge that registered a lower number was ignored. It reported a fast forward,
  and rows were silently missing.
- A merge that registered an equal number was refused, although it was legal.
- A write that checked "the table is still at version 4" could pass against
  version 4 of another branch.

## Decision

- Each registration records the version of `__manifest` that its publication
  created. The registration with the highest such version is the current one.
- This needs no new counter. Every publication on a branch already goes through
  one compare-and-swap on its `__manifest`, so the number is unique and always
  rises on that branch. It is never compared between branches.
- The number is part of the row's key. A publication therefore never overwrites
  an earlier registration, and no column was added.
- The Lance version keeps its physical meaning: which data to open.
- One publication registers a table at most once. A dropped table is never
  registered again. A type that is added again is a new table.
- A write states the Lance branch it read as well as the version. If the current
  registration is on another Lance branch, the write is refused even when the
  numbers match.
- A merge into a named branch that did not change a table takes the source's exact
  registration, whatever its number. No rows are copied.
- The number in the key changes meaning, so this is a new storage format. An older
  binary refuses the new format, and the new binary refuses the old one until the
  graph is converted.

## Alternatives

- **Keep the old order and add a rule to merge** (PR #630). The merge copied rows
  so that the registered number always grew. It worked, but every later path that
  registers a table would have to follow the rule, and a change of one pointer
  cost a data write. Doing this for every merged table only raises that cost.
- **Order by Lance's "last updated" column on `__manifest`.** The logical order
  would depend on a physical column that Lance owns.
- **Order by Lance's row id.** An updated row keeps its id, so the id does not
  show the newest write.
- **Add the Lance branch to the key and keep ordering by table version.** This
  removes the collision, but a newer registration with a lower number still loses.
- **A counter for each table.** It is a second sequence to maintain, and it orders
  the same publications that `__manifest` already orders.
- **One counter for the whole graph.** It needs coordination between branches, and
  registrations of different branches are never compared.
- **Vector clocks.** They are for writers with no common order. Each branch has
  one already.

## Consequences

- GQ, the CLI and the HTTP API keep their shape. The manifest version stays
  internal; a per-table field for it waits until a reader needs to order two
  registrations of one table.
- The order holds only because no path copies a registration from one branch's
  `__manifest` into another; a merge always writes a fresh one. Later work must
  keep that true.
- Converting by export and load rebuilds one graph per branch, and loses branch
  topology, shared ancestry, commit history and old snapshots. ADR 0064 later
  added an offline converter that keeps them.
- Reverting the code costs nothing before any graph is written in the new
  format. After that, going back needs another rebuild, at the same cost as
  adopting.
- A merge that takes the source's registration can leave the target's old fork
  unused. Explicit cleanup reclaims it later, and the next write creates a
  fresh fork instead of reusing it.

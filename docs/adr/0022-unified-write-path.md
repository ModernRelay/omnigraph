# ADR 0022: Unified graph-write protocol

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-12, as RFC 0022
- **Outcome:** accepted and shipped. Later decisions replaced parts of it. ADR
  0067 removed the recovery files, the recovery step before each write and the
  rollback. Schema contract in the manifest removed the separate installation of
  schema files. ADR 0042 changed how a graph branch is stored.

## Context

A graph write can change several tables, and each table is a separate Lance
dataset. Mutation, load, merge, schema apply, index build and optimize use
different Lance operations, so each one moves its tables in a different way.
They still need the same safety rules:

- The write becomes visible in all of its tables at once, or in none.
- The write is checked against the state it is published on. Checking it often
  means reading tables that the write does not change. A unique value, the
  endpoints of an edge, a limit on the number of edges and the comparison in a
  merge all depend on such tables.

## Decision

- One protocol covers every operation that changes what a graph snapshot shows.
  Each kind of writer keeps its own Lance operations, behind an adapter that
  says what they do.
- A write prepares from one captured state, with no locks held. It records its
  read set: every value whose change would make the prepared result wrong,
  including tables that it only read.
- The write then takes locks in one fixed order (schema, branch, tables) and
  checks the whole read set again. These locks work inside one process. They
  save wasted work and are never the proof of safety between processes.
- If anything in the read set changed, the write discards its plan and prepares
  again, a limited number of times, or returns a conflict. It never puts new
  expected versions under an old plan, because the plan was checked against the
  old state.
- The shipped check compares three values: the identity of the branch, the head
  of the graph and the identity of the schema. Every graph commit moves the
  head, so the head stands for every table the write read.
- One publication of `__manifest` makes the whole change visible. It checks the
  read set again as part of the same atomic step.
- A merge merges the source commit that it captured. The source branch can move
  on in the meantime.
- Creating or deleting a graph branch is not a graph commit. Neither is
  maintenance that changes no table version the graph points to, such as
  compacting `__manifest` itself. Both follow smaller protocols of their own.
- The set of writers is closed. Raw storage handles are private to the engine,
  and a test lists every public write entry point and every call that stores
  something.

The original protocol also had to repair crashes, because a table could change
before the graph published it. Each write first stored a recovery file that
described its plan, and a later write had to settle the files it found or fail.
ADR 0067 made an unpublished change invisible and removed all of this.

## Alternatives

- **One generic storage method for all writers.** Lance has no staged form for
  every operation, and writers differ in how far they move a table and in what
  can be undone. One method would hide these differences or fill up with special
  cases.
- **Check only the tables the write changes.** Uniqueness, edge endpoints,
  limits on edges and merge comparison read other tables. Commits would pass
  that were never valid against any single state of the graph.
- **Repair in the background while new writes go ahead.** The repair logic
  relied on no writer passing an unsettled recovery file. Scheduling a repair
  does not make that true.
- **Treat locks inside one process as protection between processes.** Two
  servers or command-line programs do not share them.
- **Merge whatever the source branch holds when the target publishes.** This
  needs a lock on the source branch that is held until the target has published.
- **Record branch creation and file maintenance as graph commits too.** Lance
  makes those changes visible at a different moment. An added commit would cost
  coordination and would still not be atomic with them.
- **Keep a recovery file for creating or deleting a graph branch.** It would be
  a second authority beside the branch's own record.

## Consequences

### Left out

- Creating and deleting graph branches safely from several processes at once.
  Lance had no compare-and-swap for branch references.

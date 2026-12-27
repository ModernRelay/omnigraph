# ADR 0004: Cluster graph and schema apply

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-10, as RFC 0004
- **Outcome:** accepted and shipped. Two later decisions changed parts of it.
  Server runtime and online deployment replaced the recovery records, the
  approval step, the way a graph is deleted, and the `cluster import` and
  `cluster refresh` commands. Server state transitions and recovery replaced the
  rule that a graph's path comes from its ID. `cluster apply` stayed the way to
  create graphs and change their schemas.

## Context

`cluster apply` handled only stored queries and policies. Graphs were created and
schemas were changed by hand, with the commands for a single graph. The cluster's
ledger, which records what is applied, trailed behind. A new graph in
`cluster.yaml` blocked every query and policy that needed it until someone
created the graph at exactly the right path.

Moving this work into `cluster apply` has one danger. The graph changes before
the ledger records the change. A crash between the two must not be silent, must
not count as success, and must not be repaired by guessing.

## Decision

- `cluster apply` creates graphs, applies schemas and deletes graphs. Queries and
  policies that wait for one of them are applied in the same run.
- **The cluster never rolls a graph back.** The engine already makes a schema
  change all or nothing inside one graph. After a crash the cluster looks at the
  graph. It then moves its ledger forward to match what it finds, or it stops and
  reports the problem.
- Apply writes a recovery record before each call that can change a graph. It
  removes the record after the ledger holds the outcome. The next command that
  changes the cluster handles leftover records first. Commands that only read
  give a warning.
- Recovery never deletes a graph. If a graph was only partly created, recovery
  reports it and an operator removes it.
- Apply refuses to go on if the graph moved after the plan was made.
- Deleting a graph needs a recorded approval, written by a separate command and
  bound to the exact change. If the configuration changes later, the approval no
  longer matches.
- A schema change needs no approval. Dropping a type or property reclaims nothing
  at apply: older commits still read the data until `cleanup` removes them.
- The order is fixed: new graphs, then schemas, then queries and policies, then
  deletes. Graph changes run one at a time. A failure stops further graph changes
  and reports what was already done.
- Apply passes the actor to the engine, and the engine's policy check decides. The
  cluster adds no policy engine of its own.

## Alternatives

- **Roll back the graph from the cluster.** This would undo a commit the engine
  had already published. The cluster would need a second transaction log beside
  the engine's.
- **Delete a partly created graph automatically.** Data loss caused by a tool is
  the same kind of harm as data loss caused by a person.
- **An approval for a schema change that drops data.** It was part of the first
  design. It was removed when drops stopped reclaiming anything at apply.

## Consequences

### Left out

- One all-or-nothing change across several graphs. Each graph succeeds or fails on
  its own.
- Renaming a graph. A rename is a delete and a create, so it loses the old graph.
- A separate manifest for the cluster. It was put off unless the recovery records
  proved too weak.

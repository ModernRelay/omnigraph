# ADR 0025: Checkpoint-pinned retention

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-10, as RFC 0025
- **Outcome:** rejected. The design failed its own first gate and was never
  built, and the Lance cleanup it was built around is no longer used.

## Context

Long-lived graphs need named snapshots that survive cleanup, and cleanup needs
to know what to keep. At the time `cleanup` relied on Lance's
`cleanup_old_versions`. That function protects only Lance's own tags and
branches. It does not read Omnigraph's rows in `__manifest`. A snapshot recorded
only as a row would promise reads of versions that Lance was free to delete.

## Proposal

- A checkpoint is a named graph snapshot: a set of rows in `main`'s
  `__manifest` that name every manifest and table version needed to rebuild
  that state. The rows are the authority.
- A Lance tag with a fixed name on each of those versions is the physical pin.
- Creation writes the tags first and publishes the rows last. Deletion marks
  the rows deleted first and removes the tags last. A crash at any point keeps
  too much, never too little.
- One claim object, created only if absent, keeps checkpoint create and delete,
  branch delete and cleanup from overlapping across processes. It is never
  taken over while its owner might still run.
- Cleanup keeps live branch heads, live checkpoints and a time or count window.
  It first publishes a cutoff for each dataset, then calls Lance's cleanup and
  relies on the tags. Destructive cleanup runs with writers stopped. Cleanup
  beside live writers is a later design.
- `omnigraph checkpoint create`, `list`, `show` and `delete` in the CLI, with
  their own policy actions and no HTTP route.
- A new storage format. Existing graphs reach it by export, init and load.
- A first gate, before any production work: the tags behave as needed, a token
  detects a dataset deleted and created again, the claim admits one owner, and
  listing checkpoints and planning cleanup cost the same however long the
  history is.

## Decision

### Why it was rejected

- The gate failed on 2026-07-17. The Lance tags behaved as needed. But looking
  checkpoints up through a BTREE index in `__manifest` read more bytes as
  history grew on a compacted table, and needed one more scan operation at
  1,000 commits. One failing case was enough to block the format.
- The RFC rejected that access shape, not the split between rows and tags. It
  asked a successor for a lookup that does not grow with history, without a
  second dataset of authority.

### What replaced it

The premise went away. Omnigraph no longer calls Lance's
`cleanup_old_versions` on a graph table. Its own collector, from Detached-only
tables, decides what to delete across datasets from the roots the graph names:
retained snapshots, merge bases and tagged snapshots. Before `cleanup` deletes
history, it publishes a release on `main` with a floor for each branch (Server
state transitions and recovery). Which history an operator can keep, and the
typed answer for history that is gone, are open in #645.

## Alternatives

- **A separate dataset for checkpoints.** Its rows could not share the
  compare-and-swap of `main`'s `__manifest`.
- **Checkpoint rows without tags.** Lance cleanup would delete the versions the
  rows promise.
- **A lock inside one process instead of the claim.** Another process could
  capture an old version while cleanup deletes it.
- **Branch creation in Lance as the claim.** Its metadata step checks for the
  ref and then writes it with no condition.
- **Cleanup beside live writers.** Deferred to a later design, which needs a
  fence for every writer.

## Consequences

- No checkpoint rows, tags, commands, policy actions or format shipped.
- Named snapshots that survive cleanup were not built. A retention contract is
  #645.

# ADR: Block registry for merge base lookup

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-10-10, as an RFC
- **Outcome:** accepted and shipped.

## Context

A merge first finds the merge base, the newest commit that both branches descend
from. It walks the commit history back from both heads.

A branch's catalog, `__manifest`, keeps only its newest commits. Older commits are
in blocks under `__history`, one file for each block. A merge with nothing cached
read one block after another until it reached the base, so a long history made
every such merge slow.

Most of what it read was predictable. Inside a block each commit's first parent is
the commit before it. Only the merges inside the block add anything new.

## Decision

- `__manifest` gains a registry: a short description of each block the branch
  released or merged. A row holds the range of commits, the generation of the
  first one (its depth in the history) and its parent. Each merge commit inside
  the range has a row of its own.
- The walk crosses a described block in one step, without reading it. It reads
  records only for commits that no row covers, and to settle a tie between
  candidates.
- The registry is derived. `__history` stays the authority. A block with no row is
  read as before, and the chosen base is the same either way.
- Before a publication writes a row, it checks that the commits form the chain
  their ids claim. If they do not, it writes no row for them and logs a warning. If
  a row later disagrees with a record the walk has read, that is an error.
- A merge copies the source's registry rows into the target, so the target can
  cross the source's history too.
- A publication rewrites only a small, limited number of registry rows. The rest sit
  in separate files of the same table that later versions refer to and do not
  rewrite. Small files are joined in the way Git joins its commit-graph files, so
  a row is rewritten only a few times however long the history gets.
- Opening a graph does not read the separate files.
- The rows are published in the same compare-and-swap as the head.
- The rows need a new storage format, which an older binary refuses. Nothing is
  backfilled. An existing graph gains rows as new blocks close.

## Alternatives

- **No registry; read the history.** The cost grows with the history. It stays as
  the fallback.
- **One row per commit, as Git's commit-graph does.** The walk still visits every
  commit, and a distant base runs into the limit on visits.
- **All registry rows in the part that every publication rewrites.** Every write
  would copy a registry that keeps growing.
- **One registry file per block, in a directory of its own.** The walk is back to
  one read per block, and there is a second place to list and clean up.
- **Pages of JSON in a directory of their own.** Again a second place to maintain,
  and small pages can take more reads than the blocks they describe.
- **Store the merge base in the merge commit.** The same pair of heads never comes
  up again once they are merged, so the stored answer is never used.
- **Publish through an ordinary Lance update.** Lance may replay an update on top
  of another writer's commit. A publication made from outdated state would then
  land instead of being refused.

## Consequences

- A branch's first publish under the new binary stamps it with the new
  format. From then on an older binary refuses it, so every binary must be
  upgraded before the graph.
- The catalog publisher owns the layout of the registry files. A generic
  `optimize` must leave them as they are.
- Removing the registry later takes another format change that drops the two
  row kinds. Merges would then read blocks, as they already do for a block
  with no row.
- `__manifest` versions are kept as before. Removing old versions, and the
  cold files that only they name, was left out of this change.
- The two limits of 64, on hot rows and on cached cold files, were set from
  the row size. Whether they suit a history of thousands of blocks was left
  open.

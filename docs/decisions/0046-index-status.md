# Read-only index status

**Decides:** index state is a read, derived from published state alone, that classifies every declared index into one of six states and never builds anything.
**Contract:** keeps E6, E7, maintain:1, maintain:4
**Code:** `crates/omnigraph/src/db/omnigraph/table_ops.rs`, `crates/omnigraph-api-types/src/lib.rs`, `crates/omnigraph-server/src/index_coverage.rs`, `crates/omnigraph-cli/src/commands/maintenance/mod.rs`, `crates/omnigraph-cli/src/upgrade.rs`
**Held by:** `crates/omnigraph/tests/integration/scalar_indexes.rs`
**Cited as:** RFC 0046

## Context

The only structured index readout was the pending list in `optimize --json`.
`optimize` compacts, builds indexes and publishes, so asking about an index
could build that index. Such a readout cannot be polled freely and cannot run
under a read-only credential. A query warning reports one query, not
readiness across the graph. A load builds no index, so a freshly loaded type
scans on every lookup with nothing saying so.

## Decision

- `Omnigraph::index_status` reads one pinned snapshot and classifies each
  declared index. `omnigraph index status` and
  `GET /graphs/{graph_id}/index-status` return the same envelope: the branch,
  the manifest version and one row per index. The route is gated by the read
  action on the branch.
- The state set is `current`, `missing`, `lagging`, `incompatible`,
  `unbuildable` and `unsupported`. Lag and incompatibility are separate
  states because their remedies differ: a lagging index costs time, and an
  incompatible full-text index refuses searches.
- `incompatible` is decided by the verifier the search gate uses, before any
  emptiness or coverage rule
  ([full-text index compatibility](0043-full-text-index-compatibility.md)).
  A status row is `incompatible` exactly when a search would be refused.
- `unsupported` is a declaration no index is built for. Only a schema change
  clears it, so it is counted apart and is not an alarm.
- The status and `index build` read one enumeration of declared indexes. A
  test ties what a build builds to what the status calls `missing`.
- A row names its type, its logical property (`@id`, `@src` and `@dst` for
  the identity and endpoint indexes) and its kind. It carries a `reason`
  token from an open set, a `remedy` token from a closed set, and a `message`
  for people that is never contract.
- Counts are entities, with deletions excluded. They are absent when coverage
  is unknown: absent evidence never reads as coverage.
- An empty type is `current`. It has nothing to cover.
- The report reads committed state only. A running build is invisible until
  it publishes, and there is no in-progress state.
- Three views derive from the same read. A load receipt lists the indexes of
  the types it touched whose state asks for action. `GET /readyz` carries
  counts by state and no names
  ([control-plane seams](0049-control-plane-seams.md)). `upgrade --check`
  reports the states per branch.
- No report starts maintenance or is a precondition of any operation. The
  user guide is [index status](../user/operations/index-status.md).

## Rejected

- **Polling `optimize --json`:** every check mutates, so observing and
  reconciling are one act.
- **Extending `snapshot`:** its output is version topology. Per-index health
  has a different row shape and cadence.
- **Exposing Lance `index_statistics` raw:** `missing` and `unbuildable`
  live in schema intent, which Lance cannot see.
- **A stored work list or progress sidecar:** it is the maintained parallel
  truth the [deny-list](../dev/invariants.md#deny-list) rejects. It can lie
  after a crash and needs its own concurrency control.
- **One `degraded` state for lag and incompatibility:** the two need
  different commands, and only one of them refuses a search.

## Not built

- `omnigraph index await`: block until no declared index is `missing`,
  `lagging` or `incompatible`, with a timeout that exits nonzero. Unbuildable
  and unsupported rows never gate it.
- Rows for physical indexes that the schema does not declare.
- The `kind_unknown` reason, for a physical index whose kind cannot be read.
- Addressing a report by snapshot. Only `--branch` exists.
- The physical index name and its last build time on a row.
- A repair in `optimize` for a BTREE or vector index with no coverage record.
  Until then such a row stays `lagging` with reason `coverage_unknown` and no
  command clears it. A full-text index in that state is cleared by
  `index rebuild --kind full-text`.

# Index status

**Audience:** operators and agents that load data
**Authority:** what Omnigraph reports about the state of declared indexes

A load builds no index, and nothing builds one in the background
([invariant 7](../../dev/invariants.md)), so a type loaded into an empty graph
has no index on its `@key` or `@index` properties until `index build` runs;
every lookup on it scans. Omnigraph says so in four places, all derived from
one read of each type's published state, by the same planner `index build` uses.

## The states

| State | Meaning | Cost to a read | Remedy |
|---|---|---|---|
| `current` | Built, and covers every entity | none | none |
| `missing` | Declared, never built | a scan | `index build` (a served cluster: the `optimize` operation) |
| `lagging` | Built, but entities written since are not covered, or the index records no coverage | a scan of the uncovered entities | `index build` or `optimize` for a BTREE or vector index; `index rebuild --kind full-text` for a full-text index |
| `incompatible` | Built, and must be rebuilt before it serves: a full-text index whose analyzer does not match this binary | a full-text search is refused | `index rebuild --kind full-text` |
| `unbuildable` | Declared, and cannot be built as things stand (a vector property with no vectors yet, a multi-property `@index`, a type with no index kind) | a scan | load data, or amend the schema |

Answers are the same in every state; only cost differs, except that an
`incompatible` full-text index refuses the search. Each row carries a `reason`
token (an open set: `not_built`, `uncovered_entities`, `coverage_unknown`,
`multiple_segments`, `full_text_index_rebuild_required`, `no_trainable_vectors`,
`composite_unsupported`, `type_unindexable`), a `message` for people, and
`entities_indexed` and `entities_unindexed` (absent when coverage is unknown).
An empty type is `current`: it has nothing to cover.

## Where it is reported

- `omnigraph index status [--branch <b>] [--json]` reports every declared
  index of a branch from one pinned snapshot, direct or through a server. It is
  a read: it builds nothing, and exits 0 whenever it produces a report.
- `GET /graphs/{graph_id}/index-status?branch=<b>` is the same report, gated
  by the `read` action on the branch like every graph read.
- A load receipt lists `indexes_not_current`: the declared indexes of the types
  the load touched that are not `current`. The human CLI output prints them
  after the load line. The field is absent when the check could not run; the
  load had published regardless.
- `GET /readyz` carries `index_counts`, the declared indexes of each ready
  graph's `main` counted by state. It is unauthenticated and so carries counts
  only, never a graph, type or property name. The server probes in the
  background and answers with the last figure, so a figure is at most about a
  minute old, and absent until the first probe finishes or when a graph could not
  be probed.
- `omnigraph upgrade --check` adds an `indexes` section: the states as this
  binary reads them, and any `incompatible` index it will refuse to serve, so a
  rebuild can be planned before the upgrade. A graph this binary cannot yet open
  reports `checked: false`.

## What it does not do

Status never builds or rebuilds. [`index build`](maintenance.md#build-indexes)
and the served `optimize` operation ([recorded operations](recorded-operations.md))
build missing and lagging indexes; `index rebuild --kind full-text` refreshes
or replaces a full-text index. Nothing runs them for you, and no state means
"building" or "failed": a build is one atomic commit, so a read sees the old
state or the new one.

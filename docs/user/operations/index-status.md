# Index status

**Audience:** operators and agents that load data
**Authority:** what Omnigraph reports about the state of declared indexes

A load builds no index, and nothing builds one in the background
([invariant 7](../../dev/invariants.md)), so a type loaded into an empty graph
has no index on its `@key` or `@index` properties until `index build` runs;
every lookup on it scans. Omnigraph says so in five places, all derived from
one read of each type's published state. `index status` and `index build` take
their list of declared indexes from the same enumeration, so what a build
builds on a freshly loaded graph is what the status calls `missing`.

## The states

| State | Meaning | Cost to a read | Remedy |
|---|---|---|---|
| `current` | Built, and covers every entity | no scan of uncovered rows | check [vector layout](#vector-layout) if search is slow |
| `missing` | Declared, never built | a scan | `index build` (a served cluster: the `optimize` operation) |
| `lagging` | Built, but entities written since are not covered, a vector index is split into segments, or the index records no coverage | a scan of the uncovered entities | `index build` or `optimize` for a BTREE or vector index; `index rebuild --kind full-text` for a full-text index. Unknown coverage (`coverage_unknown`, legacy metadata) is cleared only by `index rebuild --kind full-text`: `index build` skips it, and no command repairs a BTREE or vector index yet |
| `incompatible` | Built or declared, and must be rebuilt before it serves: a full-text index whose analyzer does not match this binary. Decided by the verifier a search uses, before any coverage or emptiness rule, so an empty type or an untrained declaration segment is `incompatible` too | a full-text search is refused | `index rebuild --kind full-text` |
| `unbuildable` | Declared, and cannot be built yet because of the data: a vector property with no vectors | a scan | load vectors, then `index build` |
| `unsupported` | Declared, and Omnigraph builds no such index: a multi-property `@index`, an `@index` on an edge property, or a property whose type has no index kind (a list, through a type-level `@index`). The composite entry a multi-property `@key` implies is not a declaration and has no row | a scan | none: change the schema declaration |

`unsupported` is a fact about the schema, not a condition to alarm on: no
command clears it, so it stands until the declaration changes. It is therefore
counted apart. A load receipt does not list it, and `/readyz` reports it in its
own count, which an alert should leave out. Every other non-`current` state is
one a command or the data clears.

Coverage determines how much data a read must scan. An `incompatible`
full-text index refuses the search. Each row names the index by its
declared property, or by `@id`, `@src` and `@dst` for the identity and
endpoint indexes every table has. Each row carries a `reason`
token (an open set: `not_built`, `uncovered_entities`, `coverage_unknown`,
`multiple_segments`, `full_text_index_rebuild_required`, `no_trainable_vectors`,
`composite_unsupported`, `type_unindexable`, `edge_index_unsupported`), a
`remedy` token (`index_build`, `full_text_rebuild`, `load_vectors`,
`schema_change` or `none`) a script can act on, a `message` for people, and
`entities_indexed` and `entities_unindexed` (absent when coverage is unknown).
An empty type is `current`: it has nothing to cover.

A `String` key carries a full-text index. An ordinary build never folds a
full-text index, so after the first build every later load leaves it
`lagging` with remedy `full_text_rebuild`, until `index rebuild --kind full-text`
runs. That is its steady state, not a fault, and answers are unchanged.

## Vector layout

If vector search is slow, run `omnigraph index status --target ./graph.omni --json`
or request `GET /graphs/{graph_id}/index-status`. For a vector index with
one segment covering entities, `vector_partitions` gives its partition
count and `single_partition` says whether that count is one. These fields
appear only in explicit status reports.

A `current` index with `"single_partition": true` covers every entity but
cannot skip any partition. A new index with fewer than 8,192 non-null
vectors has this layout. For a larger collection, run
[`optimize` on `main` or `index build` on any branch](maintenance.md#build-indexes)
to resize an undersized index. Check
[the ranking report](../search/index.md#what-a-ranked-read-reports)
to see whether a particular search was exhaustive.

In Rust, set `vector_partitions` on `IndexStatus` and `IndexStatusOutput`
and `single_partition` on `IndexStatusOutput`. Use `None` for unavailable
layout information and `..` when matching only the other fields.

## Where it is reported

- `omnigraph index status [--branch <b>] [--json]` reports every declared
  index of a branch from one pinned snapshot, direct or through a server. It is
  a read: it builds nothing, and exits 0 whenever it produces a report.
- `GET /graphs/{graph_id}/index-status?branch=<b>` is the same report, gated
  by the `read` action on the branch like every graph read.
- A load receipt lists `indexes_not_current`: the declared indexes of the types
  the load touched whose state asks for action (not `current`, not
  `unsupported`). An empty list means coverage needs no action. The check
  reads the load's own commit, not whatever head a later commit left, and is a
  metadata read: it does not ask the data whether a vector property can be
  trained, so an absent vector index reads `missing` there and `unbuildable` only
  in an explicit `index status`. The human CLI
  output prints them after the load line. When the check itself fails, the load
  has published regardless; the receipt then carries `index_check_error` and no
  `indexes_not_current`, so a failed check is not read as "nothing to build".
- `GET /readyz` carries `index_counts`, the declared indexes of each ready
  graph's `main` counted by state. It is unauthenticated and so carries counts
  only, never a graph, type or property name. The server probes in the
  background and answers with the last figure. A figure older than three
  minutes is dropped rather than served, and a refresh that runs over 30 seconds
  counts as failed, so a hung read cannot keep an old figure on the endpoint. It
  is absent until the first probe finishes or when a graph could not
  be probed. A probe never starts less than a minute after the previous one, whether
  it succeeded or failed, so an unreadable graph cannot make the endpoint drive
  repeated reads. The `unsupported` count is a standing figure; alert on the others.
- `omnigraph upgrade --check` adds an `indexes` section with one entry per
  branch (`main` first): the same state counts `/readyz` carries, and any
  `incompatible` index this binary will refuse to serve on that branch, so a
  rebuild can be planned before the upgrade. A graph this binary cannot yet open
  reports `checked: false`; a branch that cannot be read reports it on its own
  entry.

## What it does not do

Status never builds or rebuilds. [`index build`](maintenance.md#build-indexes)
and the served `optimize` operation ([recorded operations](recorded-operations.md))
build missing and lagging indexes; `index rebuild --kind full-text` refreshes
or replaces a full-text index. Nothing runs them for you, and no state means
"building" or "failed": a build is one atomic commit, so a read sees the old
state or the new one.

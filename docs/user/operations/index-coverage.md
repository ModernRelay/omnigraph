# Index coverage

**Audience:** operators and agents that load data
**Authority:** what Omnigraph reports about declared indexes that are not built

A load builds no index, and nothing builds one in the background, so a table
loaded into an empty graph has no index on its `@key` or `@index` properties
until `index build` runs; every lookup on it scans. Two reports say so:

- A load's receipt lists `unindexed_indexes`: for each table the load touched,
  every declared index with no index built, with its `type_key`, `property`,
  `kind` and the `entities_uncovered` it leaves (all of the type's entities, since a
  type with no index on a property has none covered). The human output prints
  the same list after the load line. The field is absent when the check could
  not run; the load had published regardless. It lists missing indexes only: an
  index built before later rows landed lags, and the next `index build` or
  `optimize` folds those rows in.
- `GET /readyz` carries `unindexed_index_count` and `unindexed_graph_count`:
  the declared indexes of each ready graph's `main` that have none built, and
  the graphs holding any. The server probes in the background and answers with
  the last figure, so a figure is at most about a minute old and absent until
  the first probe finishes (or when a graph could not be probed). `/readyz` is
  unauthenticated and carries counts only, never a graph, type or property
  name; a load's receipt names them.

Reads stay correct while indexes are missing; only their cost changes. On a
direct target run `index build`. A served cluster cannot run `index build`, but
its `optimize` operation ([recorded operations](recorded-operations.md)) builds
every missing declared index that is ready to build along with its compaction.

See [maintenance](maintenance.md#build-indexes) for `index build`.

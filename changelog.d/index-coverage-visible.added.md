- A load now says which declared indexes of the tables it touched have no
  index built. A load builds none, so every `@key` lookup and traversal on a
  freshly loaded table scans until `index build`. The load receipt (`load
  --json`, `POST /load`, `POST /load/ndjson` and a `load csv` statement's
  output) carries `unindexed_indexes`, each with its `type_key`, `property`,
  `kind` and the `rows` it leaves uncovered, and the CLI prints the list. `GET
  /readyz` carries `unindexed_index_count` and `unindexed_graph_count`, counts
  only, from a background probe of each ready graph's `main`. Nothing builds an
  index automatically; a served cluster's `optimize` operation builds the
  missing declared indexes.

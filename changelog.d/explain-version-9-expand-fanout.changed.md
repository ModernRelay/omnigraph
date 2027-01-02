- In `explain_version` 9, an `Expand` [row estimate][explain-version-9-row-estimates]
  counts both ends of undirected edges in `fanout` and scales the `ceiling`
  with the number of input rows per source.

[explain-version-9-row-estimates]: ../docs/user/queries/cost-decisions.md#row-estimates

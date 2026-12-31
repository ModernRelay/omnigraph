- Scripts reading [`queries list`][query-list-graph-scope] at a cluster root should use `--json` and identify queries by `graph_id` and `name` together. Text entries now start with the graph ID, same-named queries on different graphs appear separately, and an unknown `--graph` fails.

[query-list-graph-scope]: ../docs/user/cli/index.md#list-stored-queries

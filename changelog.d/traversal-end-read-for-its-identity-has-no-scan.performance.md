- A traversal whose far node the query reads only for its identity, such as `count($m)` or `$m.@id`, no longer reads rows of that node's table. Results are unchanged. See [explain][end-scan-guide].

[end-scan-guide]: ../docs/user/queries/explain.md

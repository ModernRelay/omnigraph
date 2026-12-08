- GQ 3 replaces the query language. A read is `match { … }`, a comma-separated list of elements run in written order, tests among them, then `return`, `order` and `limit`; a write group is a `match` and its statements. A `where` is refused (`Q025`). Stored queries in the old syntax fail to compile, and most refusals print their fix; a keyed `insert` still compiles but no longer replaces. See the [query guide][gq-3-match-guide].

[gq-3-match-guide]: ../docs/user/queries/index.md#match-patterns

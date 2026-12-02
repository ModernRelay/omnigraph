- An `exists` block over a table scan of its binding declares `fallback: id_lookup`: when its pattern reaches few rows it fetches them by id instead of reading the table. See [explain][exists-lookup-explain].

[exists-lookup-explain]: ../docs/user/queries/explain.md

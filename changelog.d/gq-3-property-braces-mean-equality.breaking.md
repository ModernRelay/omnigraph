- A binding's property braces mean equality only: `$d: Doc { tags: "y" }` over a list property, which matched membership, is refused (`T7`) with `"y" in $d.tags` as the fix. Over a scalar property they run unchanged. See [match patterns][gq-3-braces-guide].

[gq-3-braces-guide]: ../docs/user/queries/index.md#match-patterns

- The query language settles four grammar details: whitespace may follow a minus sign (`[- 1]` is `[-1]`); a keyword or reserved word names no call (`and(a, b)` is `Q019`) and no edge, so `$d in $x` is membership and a schema declaring `edge In` is refused, fixed by a rename under `@rename_from`; and an annotation without arguments takes no parentheses (`@name()` is `Q012`, fixed to `@name`). See the [query guide][gq-3-grammar-details-guide].

[gq-3-grammar-details-guide]: ../docs/user/queries/index.md#declarations-and-parameters

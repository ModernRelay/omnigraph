- A name a query binds is written `$n` where it is declared and where it is read, a return alias included: `return { $p.name as $n } order { $n }` returns the column `n`. A bare alias is `Q026`, a bare name read as a value `Q024`, and an alias naming another binding or parameter in scope `T68`. See the [query guide][gq-3-aliases-guide].

[gq-3-aliases-guide]: ../docs/user/queries/index.md#return-order-and-limit

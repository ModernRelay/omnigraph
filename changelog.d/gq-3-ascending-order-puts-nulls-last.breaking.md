- An `order` key with no `nulls` puts nulls last ascending and first descending, as Cypher and PostgreSQL do; earlier releases put them first ascending, and the tie rule follows the same order. `omnigraph lint` reports implicit placement on nullable keys as `L221` without editing the source. A read that depends on the old placement writes `nulls first` ascending or `nulls last` descending. See [order and limit][gq-3-null-order-guide].

[gq-3-null-order-guide]: ../docs/user/queries/index.md#return-order-and-limit

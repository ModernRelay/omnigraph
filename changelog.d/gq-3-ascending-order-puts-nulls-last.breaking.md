- An `order` key with no `nulls` puts nulls last ascending and first descending, reversing the old placement. Ties follow the same order. `omnigraph lint` warns about implicit placement on nullable keys (`L221`) without editing the source. A read that depends on the old placement writes `nulls first` ascending or `nulls last` descending. See [order and limit][gq-3-null-order-guide].

[gq-3-null-order-guide]: ../docs/user/queries/index.md#return-order-and-limit

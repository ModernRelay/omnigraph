- Float aggregates no longer depend on the order rows are read in: `sum` is the exact sum rounded once to `F64`, `avg` that sum divided once by the count, and `min` and `max` take the least and greatest value in the value order, `-0.0` below `0.0`. `sum` and `avg` change where adding in `F64` lost small values beside large ones: `1e100`, twenty `1.0` and `-1e100` summed to `0`, now `20`. See [aggregates][float-sum-guide].

[float-sum-guide]: ../docs/user/queries/index.md#return-order-and-limit

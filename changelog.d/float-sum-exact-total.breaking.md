- Float aggregates no longer depend on the order rows are read in: `sum` is the exact sum rounded once to `F64`, `avg` that sum divided once by the count, and `min` and `max` take the least and greatest value in the value order, `-0.0` below `0.0`. `sum` and `avg` change in their last bits where adding in row order lost precision. See [aggregates][float-sum-guide].

[float-sum-guide]: ../docs/user/queries/index.md#return-order-and-limit

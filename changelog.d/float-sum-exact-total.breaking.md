- A float `sum` is the exact sum of its values rounded once to `F64`, and a float `avg` that sum divided once by the count, so neither changes with the order rows are read in; values change in their last bits where adding in row order lost precision. See [aggregates][float-sum-guide].

[float-sum-guide]: ../docs/user/queries/index.md#return-order-and-limit

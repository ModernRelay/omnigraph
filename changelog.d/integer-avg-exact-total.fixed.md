- Integer `avg` divides an exact total by the count and rounds once to `F64`. Values that cancel above 2^53 no longer average to `0`, and row order no longer changes the mean. See the [query guide][integer-avg-guide].

[integer-avg-guide]: ../docs/user/queries/index.md#correlated-blocks

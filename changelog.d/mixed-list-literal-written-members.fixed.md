- An integer property matches a list literal exactly when every member is exact in its type: `in [9007199254740993, 2.0]` no longer matches 2^53 on an `I64`; see [list literals][list-literal-members].

[list-literal-members]: ../docs/user/queries/index.md#boolean-expressions-and-nulls

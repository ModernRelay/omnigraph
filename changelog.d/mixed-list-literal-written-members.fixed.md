- A list literal that mixes a float with an integer beyond 2^53 (`$p.n in [9007199254740993, 2.0]`) matches that integer exactly, not its `F64` rounding; see [Boolean expressions][list-literal-members].

[list-literal-members]: ../docs/user/queries/index.md#boolean-expressions-and-nulls

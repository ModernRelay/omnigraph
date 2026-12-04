- A query compiles to a term linear in its text: a `let` is computed once and read as a column, and a nested `optional` stores its pattern once, not once per level. See [optional][nested-optional-budget].

[nested-optional-budget]: ../docs/user/queries/traversal.md

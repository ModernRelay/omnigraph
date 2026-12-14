- A `match`'s elements run in written order and a test's conjuncts left to right, so `$n != 0, $t / $n > 1` never divides by zero and a failing test is not skipped for a later one. See the [traversal guide][guard-guide].

[guard-guide]: ../docs/user/queries/traversal.md

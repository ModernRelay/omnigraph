- A `let`, `from` or `optional` whose value can fail runs on exactly the rows the tests written before it keep, as GQ 3 states; write the guarding test first or guard it with `if`. See [traversal][let-fail-guide].

[let-fail-guide]: ../docs/user/queries/traversal.md#values-and-inline-reads

- Every group of a write selects on the graph the write started from. A group
  whose `match` reads a type an earlier group of the write changes is refused
  (`T91`). Use a second write to read the new values. Statements sharing one
  `match` apply in order, but their expressions all read the original row.
  Two assignments of `n: $c.n + 1` increment the counter once. See
  [mutations][gq-3-write-groups-guide].

[gq-3-write-groups-guide]: ../docs/user/mutations/index.md

- Every write group selects on the starting snapshot. A group cannot read
  a type an earlier group changed (`T91`). A second write can read the new
  values but commits separately. If it fails, the first stays committed.
  Statements sharing a `match` apply in order and read the original row.
  See [mutations][gq-3-write-groups-guide].

[gq-3-write-groups-guide]: ../docs/user/mutations/index.md

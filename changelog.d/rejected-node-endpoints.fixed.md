- [Loads with `--on-error skip`][rejected-node-endpoints] also skip edges to a rejected replacement when a malformed record still identifies the node by id or key. Previously an edge could attach to the older stored node.

[rejected-node-endpoints]: ../docs/user/mutations/load-check-and-report.md#set-bad-records-aside-bounded

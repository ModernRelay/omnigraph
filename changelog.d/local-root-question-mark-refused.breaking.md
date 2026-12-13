- A local graph or cluster root whose path holds `?`, or is not UTF-8, is now refused before any write; Lance wrote such a graph's branches outside its root. A cluster's local root is now recorded as its percent-encoded `file://` URI (`file:///data/my%20cluster`), and a root holding `#` or `%` is accepted. Move a directory holding `?` to another path. See [storage][local-root-question-mark-refused].

[local-root-question-mark-refused]: ../docs/user/concepts/storage.md#supported-graph-uris

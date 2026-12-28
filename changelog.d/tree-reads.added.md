- Embedded Rust callers can read lists of lists in one request, one flat read per level, with `Session::query_tree_with_head`. See the [contract][tree-reads].

[tree-reads]: ../docs/dev/contract.md#read

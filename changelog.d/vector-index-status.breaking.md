- Rust callers constructing [index status][vector-layout-rust] values must
  set `vector_partitions` on `IndexStatus` and `IndexStatusOutput`, and
  `single_partition` on `IndexStatusOutput`. Use `None` when unknown and
  `..` in patterns that ignore the new fields.

[vector-layout-rust]: ../docs/user/operations/index-status.md#vector-layout

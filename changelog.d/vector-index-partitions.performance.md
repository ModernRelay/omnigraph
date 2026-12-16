- After `index build` or `optimize`, `nearest` and `rrf` can skip vector
  partitions and return different [approximate matches][vector-layout-recall].
  [Index status][vector-layout-status] reports the partition count.

[vector-layout-recall]: ../docs/user/search/index.md#vector-search
[vector-layout-status]: ../docs/user/operations/index-status.md#vector-layout

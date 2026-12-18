- Upgrade clients and servers together to HTTP contract `0.15` and specify a mode on every load and check. Keyed `insert` now refuses existing keys, so for old `merge` loads and keyed inserts, [choose `replace` for complete rows or `upsert` to preserve omitted properties][keyed-write-migration]. A mutation also refuses incompatible list elements that previously became null.

[keyed-write-migration]: ../docs/user/mutations/index.md#insert-and-update-identity

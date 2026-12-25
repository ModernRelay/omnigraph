- Custom Rust [storage adapters][shared-storage-adapter] now implement the shared `StorageAdapter` trait. Return `StorageResult<T>` and implement `read_text_versioned_if_exists_bounded` to read an object and its version together under a byte limit.

[shared-storage-adapter]: ../docs/user/operations/upgrade.md#rust-storage-api

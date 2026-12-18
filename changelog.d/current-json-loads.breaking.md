- All [JSON loads][current-json-loads] reject duplicate members, unknown fields, wrong types and noncanonical keyed ids. Update edge endpoints when preparing old exports. Rust users should replace `ingest*` with [`load_as` or `load_file_as`][current-loader-api] and pass an explicit base to create a branch.

[current-json-loads]: ../docs/user/mutations/index.md#bulk-loading
[current-loader-api]: ../docs/user/operations/upgrade.md#rust-loader-api

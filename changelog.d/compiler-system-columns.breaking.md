- Rust callers of `omnigraph-compiler` should replace `NanoError` with `CompilerError` and use the [current column names][compiler-column-api] in place of `SYSTEM_COLUMNS_LEGACY` and `SchemaIR::system_columns()`. Read the complete key with `node.key.as_deref()` in place of `key_property()`.

[compiler-column-api]: ../docs/user/operations/upgrade.md#rust-compiler-api

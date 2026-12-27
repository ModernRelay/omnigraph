- For [GQT format 2][gqt-format-2], remove each `--- expect same as v1` line, keep the expected rows and types, and run `omnigraph-gqt --check <path>`. Rust callers of the retired reference engine should keep typed `QueryIR` instead of calling `erase()`, drop the `omnigraph-engine/test-util` feature and use `Session::query` directly.

[gqt-format-2]: ../crates/omnigraph-gqt/README.md#updating-cases-to-format-2

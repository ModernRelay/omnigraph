- `omnigraph-bench run NAME` always selects a catalog scenario or suite, even when a local file shares its name. Replace `run CASE.yaml` and its `--dataset` and `--queries` overrides with [`run --config FILE`][benchmark-run-config] or use `suite run` for an explicit GQT pair. Rust callers should use `PreparedFixtureTree` in place of `PreparedClone`.

[benchmark-run-config]: ../benchmarks/README.md#configuration

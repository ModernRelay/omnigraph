- Scripts reading `cleanup --json` and Rust callers using `DatasetCleanupStats` must replace `old_versions_removed` with `manifests_removed`. The [cleanup count][cleanup-manifest-count] is unchanged.

[cleanup-manifest-count]: ../docs/user/operations/upgrade.md#rust-storage-api

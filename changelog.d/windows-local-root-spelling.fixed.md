- On Windows, a local cluster or graph root no longer carries the `\\?\` prefix, so `cluster plan`, `cluster apply`, `omnigraph-server --cluster` and `branch create` work on local storage, and a root on a share reads back. See [storage][windows-local-root-spelling].

[windows-local-root-spelling]: ../docs/user/concepts/storage.md#supported-graph-uris

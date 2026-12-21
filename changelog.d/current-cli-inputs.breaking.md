- Update CLI scripts to use [`omnigraph index rebuild --kind full-text`][index-rebuild-upgrade] in place of `rebuild-full-text-indexes`. In [embedding manifests][seed-source-upgrade], move `seed.data` to `sources.raw_seed`.

[index-rebuild-upgrade]: ../docs/user/operations/maintenance.md#rebuild-full-text-indexes
[seed-source-upgrade]: ../docs/user/search/embeddings.md#offline-file-pipeline

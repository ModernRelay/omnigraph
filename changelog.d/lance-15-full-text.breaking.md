- English full-text search now indexes negation such as `not`, and newly appended rows can change BM25 scores of indexed matches. [Rebuild the full-text index][lance15-fts-rebuild] on each live branch that uses the earlier analyzer (historical snapshots retain their original indexes).

[lance15-fts-rebuild]: ../docs/user/operations/upgrade.md#full-text-index-upgrade

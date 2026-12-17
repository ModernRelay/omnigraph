- Omnigraph opens only graph format 20 with compiled schema IR 5 and cluster ledger 5. It removes `upgrade`, `cluster upgrade-ledger` and `schema upgrade-system-columns`. Regenerate saved plans from their queries. Finish pending operations with the original release. Preserve the old root and [rebuild from an export][current-formats-rebuild] before switching. A rebuild does not transfer branch history.

[current-formats-rebuild]: ../docs/user/operations/upgrade.md

- Only graphs created fresh at v20 with schema IR 5 open. Omnigraph 0.18.1’s `upgrade` wrote v19. [Export and rebuild][current-formats-rebuild] each branch separately. Imports lose commit history and shared ancestry. Clusters require ledger 5. This release removes `upgrade`, `cluster upgrade-ledger` and `schema upgrade-system-columns`. Regenerate saved plans.

[current-formats-rebuild]: ../docs/user/operations/upgrade.md

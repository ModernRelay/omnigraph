- English full-text search now indexes negation, including `not`. Existing full-text indexes built with the earlier analyzer require an explicit rebuild on each live branch that uses search. Historical snapshots retain their original indexes. See [full-text index upgrade][lance15-fts-rebuild].

[lance15-fts-rebuild]: ../docs/user/operations/upgrade.md#full-text-index-upgrade

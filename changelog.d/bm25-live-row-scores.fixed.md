- `bm25` scores count live entities only, so a deleted or replaced text no longer
  affects them, and rebuilding an index changes no score. See the
  [search guide][bm25-live-row-scores].

[bm25-live-row-scores]: ../docs/user/search/index.md

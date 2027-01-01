- [`rrf()`][rrf-ranked-variable] now rejects rankings of two disconnected
  variables with `T21`. Rank the same variable in both arms or run separate
  queries for independent rankings, then reapply changed stored queries and
  regenerate affected saved plans.

[rrf-ranked-variable]: ../docs/user/search/index.md#hybrid-ranking

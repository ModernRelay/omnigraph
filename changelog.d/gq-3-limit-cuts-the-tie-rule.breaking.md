- A bare `limit` keeps the prefix of an ordered input. A join loses its inputs’ order.
  On unordered input, `limit` reads all matches and sorts by the tie rule, using
  reference identities first, then values. Group rows use their keys. See
  [order and limit][gq-3-tie-rule-guide].

[gq-3-tie-rule-guide]: ../docs/user/queries/index.md#return-order-and-limit

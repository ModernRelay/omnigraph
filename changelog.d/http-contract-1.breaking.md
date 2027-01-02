- Send `Omnigraph-Http-Api: 1` on protected requests and read `http_contract`
  as the string `"1"` in `omnigraph version --json`.
  The [server][http-contract-1] rejects `0.14`, the previous edge value
  `0.15` and alternate spellings such as `1.0` before execution.

[http-contract-1]: ../docs/user/operations/server.md#http-contract

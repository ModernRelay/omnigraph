- Upgrade the CLI, server and HTTP integrations together. Send
  `Omnigraph-Http-Api: 1` on protected requests. The server rejects
  `0.14`, the previous edge value `0.15` and alternate spellings such as `1.0`
  before execution. `omnigraph version --json` reports `"http_contract": "1"`
  as a string. See the [HTTP contract][http-contract-1].

[http-contract-1]: ../docs/user/operations/server.md#http-contract

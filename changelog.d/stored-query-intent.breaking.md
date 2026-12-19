- [Stored query calls][stored-query-intent] over HTTP now require a JSON body with `expect_mutation` even for parameterless calls. Send `false` for reads or `true` for mutations, including conditional writes, to avoid a `400` refusal before execution.

[stored-query-intent]: ../docs/user/operations/server.md#invoke-a-stored-query

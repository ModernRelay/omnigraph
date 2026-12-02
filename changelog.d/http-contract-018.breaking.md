- The CLI and server now require exactly `Omnigraph-Http-Api: 0.18`, declaring the breaking changes of 0.15 to 0.17.1 that still read `0.14`. Upgrade the CLI, server, Studio, `omnigraph-ts` and `omnigraph-python` together. See the [0.18 contract][http-contract-018].
<!-- compat: surface=http,cli,pg contract=reset capabilities=+cli.direct_write.requires_actor_under_policy,+http.if_actor_header,+schema.unique.scalars_only -->

[http-contract-018]: ../docs/user/operations/http-contract.md#contract-018

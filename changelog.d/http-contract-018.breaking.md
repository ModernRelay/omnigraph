- The HTTP contract header is now `Omnigraph-Api: 1`, an integer envelope version independent of the release, replacing `Omnigraph-Http-Api: 0.x`. The server accepts a range, stamps every response with its version, build and capability digest, and describes itself in `/healthz`. The old header is refused with `api_contract_mismatch`; upgrade the CLI, server, Studio and SDKs together. See [API versions][api-versions].
<!-- compat: surface=http,cli,pg api=reset capabilities=+cli.direct_write.requires_actor_under_policy,+http.if_actor_header,+schema.unique.scalars_only -->

[api-versions]: ../docs/user/operations/http-contract.md

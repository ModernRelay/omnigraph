- HTTP clients now send `Omnigraph-Api: 1`, an integer envelope version, and a request names what it relies on (`Omnigraph-Gq`, `Omnigraph-Require`); the server answers in the version asked or refuses before any effect. The old `Omnigraph-Http-Api: 0.14` header is envelope 0, still served and deprecated. See [the request carries what it relies on][api-versions].
<!-- compat: surface=http,cli,pg api=add requirements=+schema.unique.scalars_only,+writes.card_minimum_on_every_write -->

[api-versions]: ../docs/user/operations/http-contract.md#the-request-carries-what-it-relies-on

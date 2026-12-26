- A declared read named after a registry function, aggregate or element keyword (`count`, `nearest`, `lower`, `length`, `round`, `cast`, `stddev`, `exists`, …) is refused with `T74`. Rename such stored queries and their callers before you upgrade; `omnigraph queries validate` lists them. See [upgrading queries][gq-3-function-names-guide].

[gq-3-function-names-guide]: ../docs/user/queries/upgrading-queries.md#other-changes-a-reader-sees

- `case … end` now compiles, so it no longer returns `Q012`; `lint` reports it as `L212`. `||`, `<>`, single quotes and keywords or function names in another letter case stay refused (`Q014`), each with the GQ form as its fix, which `omnigraph lint --fix` applies. See [lint][gq-3-admitted-spellings-lint].

[gq-3-admitted-spellings-lint]: ../docs/user/queries/lint.md#canonical-forms

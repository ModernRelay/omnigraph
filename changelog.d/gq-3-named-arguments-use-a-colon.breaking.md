- A named argument is `name: value` everywhere: `@budget(plan = 100)` is `Q023`, and a schema writes `analyzer: english_v1`, `distance: cosine`, `@embed(text)` and `@rename_from(Old)`. A schema applied with the old spellings is refused, naming the new one; a schema already accepted with them still opens. See [schemas][gq-3-named-arguments-guide].

[gq-3-named-arguments-guide]: ../docs/user/schema/index.md

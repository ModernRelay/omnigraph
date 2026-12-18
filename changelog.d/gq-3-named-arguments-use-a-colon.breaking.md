- A named argument is `name: value` everywhere: `@budget(plan = 100)` is `Q023`, and a schema writes `@embed(text, model: "m")` and `@rename_from(Old)`, as the new `analyzer:` and `distance:` arguments are. A schema applied with `model = "m"` or a quoted name is refused, naming the new spelling; a schema already accepted with them still opens. See [schemas][gq-3-named-arguments-guide].

[gq-3-named-arguments-guide]: ../docs/user/schema/index.md

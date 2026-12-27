# Upgrading queries

Omnigraph 0.19.0 parses only the current GQ grammar. Sources have no language version. Removed forms fail to compile. Most print a fix, with byte ranges
when one set of edits suffices ([Diagnostics](diagnostics.md)). Use
[lint](lint.md#fix) to check one file against its schema.

```bash
omnigraph lint --query queries.gq --schema schema.pg --json
```

Lint leaves the file unchanged. Edit and lint again. Compare ordered IDs on a fixed snapshot,
including inner limits. For `L221`, preserve GQ 2 order with `nulls first` ascending or
`nulls last` descending. Order a bare `limit` if membership matters. Test writes on disposable copies.

Review literal changes against the intended range. For example, comparing
an `I64` property with `9223372036854775808` gives `T3`. Its suggested edit
uses `9223372036854775807`, which can match a stored value. If the original
intent was to exclude all rows, accepting that edit changes the result.

## Stored queries at upgrade

A server before Omnigraph 0.19.0 cannot load sources in the current
language, and this release cannot load sources that use a removed form, so a deployment's stored queries change in the same step as the
binary:

1. **Validate with the new binary first.** Before stopping anything, run the
   new CLI against the applied cluster: `omnigraph queries validate --target
   <cluster-root>` (add `--json` for the structured form). It reads the
   applied registry and schemas and reports every stored query that fails,
   parse and type refusals together, each with its code, position, fix and
   byte-range edits; byte offsets count into the stored query's own source.
2. **Review every query in the configuration bundle.** Lint each file
   against its graph's schema, edit failing queries and check the cases
   above even if registry validation succeeded. Review any changes to the rows selected by
   writes and validate the whole bundle with the new binary
   (`omnigraph cluster validate --config <bundle>`).
3. **Apply the rewritten registry with the binary switch.** Stop the old
   server, apply the bundle directly with the new CLI (`omnigraph cluster
   apply --target <cluster-root> --config <bundle>`; direct apply requires
   stopped serving), then start the new server. The old server never reads
   a rewritten source. The new CLI and server report `gq_language` `3.0`
   (`omnigraph version`, `GET /healthz`); an old one reports none
   ([Verify](../install.md#verify)).

A stored query that still fails to compile does not stop its graph. Each
declaration of a stored file compiles on its own: one the new binary refuses
is unavailable with its own diagnostic, placed in its file; one that calls an
unavailable declaration of its file is unavailable naming it; the others in
the file serve. The new server serves the graph with those queries alone
unavailable: `GET
/graphs/{graph_id}/queries`, `omnigraph queries list` and the MCP `queries`
tool list it under `unavailable` with its diagnostic, `GET /graphs` reports
it per graph and `GET /readyz` counts it, and invoking it answers HTTP 409
`stored_query_unavailable` carrying the same diagnostic. The boot log names
it as well:

```text
stored query unavailable: error[CODE] at line L, column C: MESSAGE; fix: FIX; edits: bytes S..E -> "TEXT"
```

Fix the source and apply it through the running server. An operator who
wants the whole graph refused instead sets `OMNIGRAPH_STRICT_STORED_QUERIES=1`:
the graph is then blocked with `invalid_stored_queries` when any declaration
of a stored file fails, as before this release, and with
`--require-all-graphs` the server refuses to start.

## The respelling map

Each row is an older form, the current form, and the refusal that prints
the fix.

| Older form | Current form | Code |
|---|---|---|
| a filter clause in `match` or a block, `match { $p: Person  $p.age > 30 }` | the same clause in its place, a test of the list, with commas: `match { $p: Person, $p.age > 30 }` | `Q016` |
| `$x: T { p: v }` over a list property, which earlier releases matched by membership | `$x: T, "v" in $x.p`: the braces stay, meaning `$x: T, $x.p = v`, equality only, so a list compared with an element is refused and the fix writes the binding and its tests out | `T7` |
| elements, `return` items, order keys, arguments or assignments separated by whitespace | commas | `Q016` |
| `not { P }` | `not exists { P }`, a test where it stands | `Q012` |
| `not { φ }`, a block holding only filters, `not { $p.age > 30 }` | `not coalesce(φ, false)`, which keeps the rows a null `φ` kept | `Q012` |
| a block whose only element re-mentions an outer binding to filter it, `not { $p: Person  $p.name = "bob" }` | that filter, `not ($p.name = "bob")`, or `not coalesce($p.age > 30, false)` where the predicate can be null; under `count` or an aggregate, the scalar the block folds to over the one row it tests, `if(φ, 1, 0)` for `count` | `Q016` and `Q012`, then `T68` |
| a block holding only filters under `exists`, `count` or an aggregate, `count { $p.age > 30 } > 0` | the same block: a block of tests alone tests the row it is written on, and answers as before | none |
| a block among the elements naming a variable that only a later element binds, `$p: Person  exists { $p worksAt $c }  $c: Company` | the block kept where it was written, a test: a test correlates only on the names bound before it, as the block did, and its new name is bound inside it; the later binding, which the older release joined as a product, is then the row two below | `Q016`, then `T84`, then `T81` |
| a block, `optional` or inline read naming a new variable only in a triple, `count { $p worksAt $c }` | the binding inserted with the edge's end type, `count { $c: Company, $p worksAt $c }` | `T84` |
| a triple written against its edge's declared direction, `$c worksAt $p` | the ends swapped, `$p worksAt $c` | `T82` |
| two pattern components that share no variable, neither key-pinned | a triple joining them, or the product as a named relation drawn with `from` | `T81` |
| `$x.title contains "g"` | `contains($x.title, "g")` | `T7` |
| `$x.tags contains "rust"` (a list) | `"rust" in $x.tags` | `T7` |
| `$x.title starts_with "O"` | `starts_with($x.title, "O")` | `T7` |
| `search($x.t, $q)`, `match_text($x.t, $q)` | `match_terms($x.t, terms($q, mode: any))` | `T6` |
| `fuzzy($x.t, $q)`, `fuzzy($x.t, $q, n)` | `match_terms($x.t, terms($q, mode: any, max_edits: 2))`, or `max_edits: n` for the third argument (none for `0`); every removed lexical call's fix is a machine edit | `T6` |
| `delete T where φ` | `match { $x: T, φ′ }  delete $x`: each bare property is written `$x.p`, and an edge's `from` and `to` are `$x.@src` and `$x.@dst` | `Q008` |
| A [shared type name](../mutations/shared-type-names.md) in a write | Keep `node:` or `edge:` on a named target. For `update` or `delete`, bind the intended node or edge in the match. Lint withholds the edit if a target is qualified or the schema cannot resolve it uniquely. A shared `$x: T` binds a node, so bind an edge in the traversal position. | `T62` for a bare shared name, `Q008` for the old statement with `where` |
| `update T set { … } where φ` | `match { $x: T, φ′ }  update $x set { … }`, a bare property in an assignment written `$x.p` | `Q008` |
| a body of several statements | one group per `update … where` and `delete … where`, in order, each opening with its `match`; a statement that selects nothing of its own (an `insert`) stays in the group it was written in, ahead of the groups the fix opens, so it runs once rather than once per selected row. A later group that selects a type an earlier statement changes is refused (`T91`, below), and so is the fix's own move where the moved statement changes the type the group selects: `update Doc … where …` then `insert Doc { … }` writes the `insert` first, and the `update`'s group then selects `Doc`, which it changed. Review the selection and atomicity rules below | `Q008` |
| `insert T { … }` over a type with `@key` | Keep `insert` for creation. If the old binary replaced rows on conflict, use `replace` for a complete row or `upsert` for a patch. Some GQ 2 builds already reject conflicts. | none: it compiles, and on an existing key, or on a key an earlier statement of the same write inserted (where the older release kept the last row), fails at run time with `key_conflict`, naming `upsert` and `replace`, changing no data |
| `from:` and `to:` in an edge insert | `@src:` and `@dst:` | `T11` |
| an `order` key with no `nulls` over a value that can be null, where the read depends on the older placement | the key with that placement written: `nulls first` ascending, `nulls last` descending | `L221` warning |
| `omnigraph load --mode append`, `load csv … mode append` | `insert` | the CLI's and HTTP's mode refusal, `Q004` |
| `--mode merge`, `mode merge` | `replace` | the same |
| a quoted edge name, `$d "knows" $x` | the bare name, `$d knows $x` | `Q012` |
| a bare return alias, `return { $p.name as n } order { n }` | the alias written as the name it binds, `as $n`, and read as `$n` in `order`; the result column is still `n` | `Q026`; `Q024` for the `order` key |
| a return alias that collides with a binding, as in `count($n.name) as n` | Rename the binding everywhere to keep the result column, as in `count($node.name) as $n`. Changing the alias changes the output name. | `Q026`, then `T68` |
| `[] as empty` without an element type | Declare `$empty: [String]`, pass `[]` and return `$empty` to preserve the old list type. | `T7` |
| `order { $p.@id }` after `return { count($p.@id) }` | Remove the order for a single row. For multiple groups, order by a returned key when the order matters. | `T42` |
| an edge declared `In`, `And`, `Or`, `Not`, `Is` or `Null`, read as `$d in $x` | the edge renamed in the schema under `@rename_from`, its identity and data kept; until then, an edge binding `$k: In` reaches it, and `$d in $x` is membership | refused when the schema is admitted; `T7` for the triple |
| a read named after a registry function or an element keyword, `query count()`; a read named `search`, `match_text` or `fuzzy` whose body makes that call | the read renamed to the first `<name>_<n>` from 2 no declaration uses, `count_2`, printed for review since a caller invokes a read by its name; renamed, the call is the older function again and prints its own fix | `T74`; `T69` for the call |

The fix for `$x` picks a name the declaration does not use. A rewrite reads
the schema: `contains` over a list and over a `String` are different tests.

### Rankings

A ranking is a relation drawn with `from`, never a call in `order` or
`return` (`T65`); see [Search](../search/index.md). The population is named
first, the score is named where it is drawn, and the filters move into the
population's `match`. This older read:

```text
query near($v: Vector(3)) {
  match { $d: Doc  $d.year > 2000 }
  return { $d.title, nearest($d.embedding, $v) }
  order { nearest($d.embedding, $v) }
  limit 3
}
```

becomes, as `T65`'s edit writes it:

```gq
query near($v: Vector(3)) {
  match {
    let $pop = { match { $d: Doc, $d.year > 2000 } return { $d } },
    from nearest($pop, $d.embedding, $v, k: 3) as $distance,
  }
  return { $d.title, $distance as $_distance }
  order { $distance }
  limit 3
}
```

| Older form | Current form |
|---|---|
| `order { nearest($d.e, $q) }  limit n` | `from nearest($pop, $d.e, $q, k: n) as $distance` and `order { $distance }`; the window `k` and the `limit` are separate values |
| `order { bm25($d.t, $q) }`, a bare rank key sorting descending | `from bm25($pop, $d.t, $q) as $score` and `order { $score desc }` |
| `order { rrf(nearest($d.e, $q), bm25($d.t, $s), 60) }  limit n` | `let $all = { match { $d: T } return { $d } }, from rrf(nearest($all, $d.e, $q, k: n), bm25($all, $d.t, $s)) as $score`, with `order { $score desc }` for a bare binding; `k: 100` in each arm when the read has no `limit` |
| an unaliased ranking in `return` | `$distance as $_distance` or `$score as $_score` |
| `asc` on a rank key | refused, as before |
| a ranking under an aggregate or `return distinct` | the ranking drawn with `from`, its `k` the old `limit`, and `limit` the cut of the groups; the refusal prints the form without an edit |

The third argument in `rrf(a, b, 40)` becomes `rank_constant: 40`.
The page limit supplies the vector window `k`.

**Review filtered fusion queries.** For one ranked binding, `T65` keeps
its tests inside the population. For traversals or additional bindings it
ranks the whole type and keeps the pattern after fusion. Both suggestions
carry `needs_review`. Check [which documents should compete](../search/fusion.md#populations)
and compare the winners with GQ 2.

## Moved error codes

A code keeps its meaning, so a refusal that changed meaning took another
code. Scripts and agents that match codes need these changes.

| Before | Situation | Now |
|---|---|---|
| `T2` | a property the type does not declare, in a binding's braces (`$p: Person { idd: "x" }`) | `T6` |
| `T11` | a property or meta-field the type does not have, in a write's filter | `T6`; an assignment of one stays `T11` |
| `T3` | list equality written in property braces | `T7`, at the brace item |
| `T7` | an aggregate call in a filter, `count($m) > 2` | `T8`, whose fix is a block |
| `T40` | a block aggregate compared with a value of another type | `T7` |
| `T40` | a block compared with a property of the outer row | accepted |
| `T44` | an aggregate in a write's filter or an assignment | `T8` |
| `T44` | a full-text predicate (`match_terms`) in a write's filter | accepted |
| `T45` | a bare property name in an assignment | `Q024` |
| `T7` | a bare property name in a read's filter (`age > 3`) | `Q024` |
| `T36` | an alias projected again in `return` | `Q024` |
| `T23` | an edge binding returned whole, `return { $k }` | runs: its edge object (`@id`, `@src`, `@dst`, `@type` over several types, its properties) |
| `T23` | an edge binding inside a block, `optional` or inline read reusing an outer name | `T68` |
| `T32`, `T33`, `T54` | a ranking under an aggregate, a projected rank, `asc` on a rank key | `T65` |
| `T35` | a full-text call projected in `return` | runs under an alias: the row's Boolean |
| `T38` | a full-text predicate under `or` or `not` | accepted |
| `T58` | an aggregate compared with an ungrouped property in `return` | `T9` |
| `T59` | `rrf` arms ranking two bindings one traversal connects | `T75` |
| `Q000` | a parse refusal in `lint` | the refusal's own code, `Q001` and up |
| `T14` | a write's variable that is not a declared parameter | `T6` |
| `T16` | an `update` of an edge type | runs: `update $k set { … }` over a bound edge |
| `T21` | `rrf` in `order` without a `limit` | `T65`: a ranking is drawn with `from`, and any ranking is an arm |
| `T46` | `true` or `false` on a type declaring a property of that name, in a write's filter | no longer arises: a property is always read as `$x.p` |

`T23` still refuses an edge binding over a multi-hop traversal, one reusing
a name bound in `match`, and one named like its own endpoint. `T40` still
refuses a `sum`, `avg`, `min`, `max` or `collect` block without its argument.

## Other changes a reader sees

- A read may not be named after a registry function or an element keyword
  (`T74`): `distance`, `nearest`, `bm25`, `rrf`, `union`, every scalar
  function and aggregate on [Functions and operators](functions.md)
  (`contains`, `starts_with`, `match_terms`, `terms`, `now`, `lower`,
  `length`, `left`, `round`, `size`, `cast`, …), `let`, `from`, `optional`,
  `exists` and `not`. A write's name is not checked. The list is fixed: a
  function a later release adds never refuses a read named after it. In that
  read's file the name stays the read's, and lint warns that it hides the
  function (`L219`).
- `case … end` is accepted as nested `if`, and an `is null` order key followed
  by the same key as that key with `nulls first` or `nulls last`
  ([Functions and operators](functions.md#other-accepted-spellings)); lint
  names each with its canonical form.
  `||`, `<>`, single-quoted strings and keywords or function names in another
  letter case stay refused, now as `Q014` with the GQ form printed as the
  fix where the older release gave a parse error.
- A named argument is `name: value` everywhere: `@budget(plan: 100)` in a
  query (`=` is `Q023`), and in a schema `@embed(text, model: "m")` and
  `@rename_from(Old)`, an enumerated value or a name written bare, as the new
  `@index(fulltext, analyzer: english_v1)` and `Vector(3, distance: cosine)`
  are. A schema written the older way, `model = "m"` or a quoted name, is
  refused when it is applied; one already accepted still opens. `rrf`'s constant is `rank_constant:` (`k:` on `rrf` is `T71`),
  and `terms` always names its `mode:`.
- Over grouped rows (an aggregate or `return distinct`), every order key must
  be a `return` item or its alias (`T42`); before, a key such as `$e.@type`
  was accepted there.
- Null follows every value in the fixed order, as in Cypher and PostgreSQL: an
  `order` key with no `nulls` puts nulls last ascending and first descending,
  where the older release put them first ascending, and the tie rule compares
  a null after every value too. Write `nulls first` on an ascending key to keep
  the older rows ([order and limit](index.md#return-order-and-limit)).
- A `bm25` score is `F64`; it was `F32`. The `nearest` distance stays `F32`.
- An unaliased ranking in `return` gave `d._distance` or `d._score`; the
  rewrite names the column `_distance` or `_score`.
- `lint --json` reports every refusal of a refused query in that result's
  `diagnostics`, each with its own code, position and suggestion; a parse
  refusal is no longer `Q000` ([Lint](lint.md)). A result field of a query's
  descriptor (`lint --json`, `queries list`) is named by its column, `p.name`,
  where the older release named it `name`.
- Writes name their intent: `insert` creates and fails on an existing key,
  `upsert` (new) sets only the named properties, `replace` writes the whole
  row, and `update` now takes an edge variable as well as a node one; an
  `update` assigning a key or an endpoint is `T93`, and `upsert` or `replace`
  on a type with no `@key` is `T92`. The load modes are `insert`, `upsert`,
  `replace` and `overwrite` ([Mutations and loads](../mutations/index.md#statements)).
- An assignment may copy a Blob read from its group's row (`content:
  $f.content`, or under `if` and `coalesce`) in every write statement
  ([Blobs](../blobs.md#copying-a-blob-from-a-row)). Everywhere else a Blob
  property is no value: a `let` binding one, `is null` on one, and one under a
  function outside an assignment are `T24`.
- Regenerate [saved bound plans](explain.md) from the migrated queries.
  GQ 3 also changes the rules and semantics used to validate replay evidence.
  Even when the replay envelope version matches, the planner refuses evidence
  with an older rules or semantics version. Resubmit the query to plan it
  again. [`omnigraph formats`](../cli/reference.md#internal-formats) lists the
  versions the installed binary accepts for each operation.
- Every group of a write selects on the snapshot the write started from, where
  the older release ran its statements in order. A write whose `update … where`
  or `delete … where` reads a type an earlier statement of the same write
  changes is refused (`T91`). The compiler cannot infer which selection you intended.
  A `Q008` edit can cause this by moving an insert ahead of a match on the same type.
  Prefer a single statement when it preserves key and conflict rules. Check affected counts.
  Share a `match` only for the same rows. Combining independent selections can skip both
  operations when one side is empty or multiply them when several rows match.
  A second write can read the first result but exposes it to other readers.
  If the second write fails, the first stays committed.
- A `where`, in any scope, is refused (`Q025`); its fix moves the expression
  into the `match` list as the last element. An
  `optional` of tests alone, `optional { $p.age > 3 }`, binds nothing and keeps
  every row whether its test holds or not: move the test out of it if it
  should filter, or delete the `optional`.
- `fuzzy(f, q, n)` with `n` above 2 is refused: its `T6` edit writes
  `max_edits: n`, which is then `T71` (`max_edits` is 0 to 2) with no edit. The older release searched with any budget, and no current form
  matches more than two edits; choose a budget of 2 or less by hand, which
  can match fewer rows.
- Two texts the older release refused now run: a whole-number float literal
  assigned to an integer property, `n: 100.0`, stored as `100` (it failed at
  run time; a fractional one is still refused), and a float literal with an
  exponent, `4.6e+18` (a parse error).
- Numeric predicates treat `-0.0` and `0.0` as equal, including membership
  tests. Check which rows a write selects if it relies on the sign of zero.
  Ordering, grouping, `distinct`, `min` and `max` distinguish both signs.
- Rows can change for the same text: a `limit` with no `order` returns the
  first rows under the tie rule, not a scan's first rows; a float `sum` or
  `avg` is the exact total rounded once, where the older release added in
  `F64` and could lose small values beside large ones (`1e100`, twenty `1.0`
  and `-1e100` summed to `0`, now `20`); a whole-number float literal beside an integer property is `F64`,
  so a comparison above 2^53 converts the property; and a hop range above one
  hop never returns its start node through a self-loop.
- A source that declares one query name twice is refused (`T83`), naming both
  declarations; rename or delete the later one. A ranked `from` names its
  score with `as` (`T85` otherwise). `where(…)` and `and(a, b)` are `Q019`,
  and `@name()` is `Q012`, fixed to `@name`. A selection, `(a | b)` or `*`, is
  `T82` only when no member points along the written order.
- The session setting `engine` and `OMNIGRAPH_ENGINE` are removed and refused
  as unknown; delete them. A write with a `match` needs `read` on its branch
  as well as `change` ([Policy](../operations/policy.md)).

## Schemas

- A plain `@index` on a free-text String builds an NGRAM and a BTREE, a `@key`
  String a BTREE, and only `@index(fulltext, ...)` a full-text index
  ([What `@index` builds](../schema/index.md#what-index-builds)). No row
  changes: `match_terms` and `bm25` read the rows either way. A full-text index
  an earlier release built for a plain `@index` or a `@key` stays in place and
  no read uses it ([Full-text analyzers](../search/analyzers.md)); declare
  `@index(fulltext)` to keep one built.
- In `.pg`, `@index(fulltext)` after a property declares a full-text index on
  that property. In a type that also declares a property named `fulltext` it
  is refused as ambiguous; write `@index` on the property the index is for.
  Before, it declared an index on the property `fulltext`.
- Older binaries parse the whole stored schema on every open. These constructs
  block all operations, including export, until a later apply removes them
  or you restore a pre-upgrade backup.

  | Stored syntax | `construct` |
  |---|---|
  | An explicit `distance` on a Vector, including `l2` | `vector_distance` |
  | `@index` on a List property | `list_index` |
  | `@index(fulltext)`, with or without options | `full_text_index` |
  | An `analyzer` in `@index(fulltext, …)` | `full_text_analyzer` |
  | A `scorer` in `@index(fulltext, …)` | `full_text_scorer` |
  | A named argument with `:` in another property annotation, such as `@embed(title, model: "m")` | `property_named_argument` |
  | A named argument with `:` in an annotation on a type | `declaration_named_argument` |

  `schema plan`, `schema apply` and `cluster plan` list `one_way_constructs`
  with each construct's description, `first_release`, type, property (if any)
  and source position. The warning does not block the apply. Check
  `omnigraph version --json` on every reader. A build without `gq_language`
  cannot reopen the graph, even if its package version matches.

  **Check the whole schema, even when adding an unrelated field.** Changing
  `@embed("title", model="m")` to `@embed(title, model: "m")` alone leaves
  the stored source untouched. Adding a nullable property in the same apply
  stores the entire new source. The earlier parser then refuses the graph
  at `model:` even though the model and stored vectors are unchanged.
  Keep a whole-root backup for rollback. A colon inside a quoted description
  is ordinary text.

  To restore compatibility, change `@index(fulltext, …)` to `@index` or
  drop the property. Removing only its analyzer or scorer leaves a full-text
  declaration. A List index requires dropping its property. Omitting a
  non-default distance switches it to `l2` and the next build replaces its
  index. Omitting explicit `l2` alone stores nothing. Earlier binaries need
  their own `index rebuild --kind full-text` to read newer full-text indexes.
  Upgrade every binary that opens the graph before applying such a schema
  ([analyzers](../search/analyzers.md)). A body-level `@index(tags)` over a
  list, a plain `@index` on a String and an added property or type are not
  one-way.
- A schema apply whose plan has no step publishes nothing: the stored text
  and the graph head stay as they were, so an explicit `distance: l2` over
  an omitted one, or an edited comment, is never stored. A cluster applies
  such a text-only change of a graph's schema file with no graph commit:
  `cluster plan` reports it as `text_only`, and the graph keeps the source
  `omnigraph schema show` shows
  ([deployment boundaries](../clusters/index.md#deployment-boundaries)).

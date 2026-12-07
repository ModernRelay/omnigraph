---
name: omnigraph
description: Operate Omnigraph graphs and deployments. Use for first-time setup and onboarding, `.pg` schemas, `.gq` queries, Omnigraph CLI commands, `file://`/`s3://`/`az://`/`gs://` graph URIs, `cluster.yaml`, operator config, bearer-authenticated servers, graph-backed knowledge or memory, Blob values, embeddings, branches, commits, and change feeds. Apply especially before schema changes, bulk loads, and retries after uncertain remote outcomes.
license: MIT (see LICENSE at repo root)
compatibility: Covers the current Omnigraph CLI and server, using HTTP contract 0.14. Upgrade the CLI, server and HTTP integrations together; the storage formats `omnigraph version` reports are served, and a standalone v8, v9 or v13 graph is converted by the offline `omnigraph upgrade`, never on open.
metadata:
  author: ModernRelay
  version: "0.18.1"
  repository: https://github.com/ModernRelay/omnigraph
---

# Operating Omnigraph

This skill captures the operational rules for working with a locally or remotely deployed Omnigraph. Follow them when authoring schema, writing queries, loading data, evolving schema, or automating graph operations.

Check `omnigraph version` and the command's `--help` before using these
instructions. This skill tracks the current CLI/server contract, including
`Omnigraph-Http-Api: 0.14`; older HTTP contracts are unsupported, and a
request across contracts is refused with `api_contract_mismatch` before any
effect. The engine
reports `internal-schema 20 (serves v14 to v20)`: the storage format of a
graph it creates, then the range it serves. A v14 or v15 branch is served as
it is and stamped v16 by its first publication; no publication stamps a
branch v17, v18 or v19. Offline storage upgrade targets v19. A fresh graph starts at v20, with durable cleanup releases. New graphs use `__id`/`__src`/`__dst` system columns; a graph
that already spells them `id`/`src`/`dst` keeps its physical columns. A
standalone v8, v9 or v13 graph is converted in place by the offline
`omnigraph upgrade`; any other format is rebuilt by export and load. See
[converting a graph](references/migrations.md#convert-a-v8-v9-or-v13-graph).
Read [migration guidance](references/migrations.md) before replacing a
deployed binary.

An `omnigraph` binary that has the `skill` command carries the copy of this
skill written for it: `omnigraph skill export <dir> --force` writes it where
your agent loads skills, and `omnigraph skill show [<path>]` prints one file.
Prefer that copy when the installed CLI differs from the one this copy was
written for (see
[version-matched skill](references/commands.md#version-matched-skill)).

## Edge selections in traversal

`$a (knows | likes) $b` selects named edge types; `$a * $b` selects compatible
types from the captured schema and requires declared endpoint node types.
Omitted bounds always mean `{1,1}`; recursive traversal needs finite bounds
such as `{1,3}`, and a bound above one (like undirected traversal) needs the
same node type at both ends: `$p worksAt{1,2} $c` over `Person -> Company` is
refused with `T5`. `$a $e:(knows | likes) $b` binds one-hop concrete edges, exposing
`$e.@type` and `$e.@id`. Common properties must exist with compatible base types
on every member; nullability and enum domains widen.

`set traversal_work_limit = 1000000;` controls shared traversal row work in
statements using selections. Full selected-table sizes count before scans, even
for selective neighborhoods. A result limit cannot replace this cap. Exhaustion
terminates the query with an error; received rows do not become partial success.
On a server a request cannot raise it past the server's ceiling (the larger of
its process default and 1000000); ask the operator to raise
`OMNIGRAPH_TRAVERSAL_WORK_LIMIT` instead.
Historical wildcard targets are refused. Stored-query validation can refuse a
schema addition that would invalidate a wildcard common-property reference.
See [traversal](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/queries/traversal.md) and
[session settings](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/queries/settings.md).

## The Seven Rules

1. **Lint before commit** — `omnigraph lint --schema schema.pg --query queries/foo.gq` validates both sides against each other. No running repo required.
2. **Plan before apply** — never run `schema apply` without a successful `schema plan` first. Apply is destructive; plan is free. (Cluster mode has the same rule with different verbs: `cluster plan` before `cluster apply` — the plan embeds the engine's real migration steps.)
3. **Branches are for data; apply is for schema** — review bulk data loads on a feature branch then merge. Schema changes go straight to `main`: in cluster mode edit the `.pg` and run `cluster apply` (a server target deploys without restart; a direct root target requires stopped serving; a direct `schema apply` **refuses** a cluster-managed graph); for the managed service commit, `cluster push --target managed`, `cluster plan --target managed --rev <rev>`, then `cluster apply --target managed --plan <preview-id>`; `schema plan`/`apply` is for a non-cluster store.
4. **Pick the right write command** — `mutate` for edits (typechecked, parameterized); `load` for bulk JSONL, local **or** remote, with a **required** `--mode` (`insert` strict · `upsert` patch · `replace` whole row · `overwrite` replaces only the node/edge types represented in the batch). `load --from <base>` forks a review branch in one shot; bare `load` needs an existing target branch.
5. **Parameterize everything** — never string-interpolate values into `.gq` bodies or `--params`. Declare `$var: Type` and pass via `--params`.
6. **Expose agent reads as aliases** — aliases decouple a read operation name
   from its stored-query implementation. Aliases are read-only; invoke a served
   stored mutation with `omnigraph mutate <name> --target ...`.
7. **Treat a lost remote response as unknown** — an effectful data mutation or load returns its exact commit, but a proxy can return 504 after publication. Branch statements have different outcome/receipt semantics. On timeout, reconcile the intended effect and relevant history before replay. See `references/remote-ops.md`.

## Essentials: Queries, Mutations, Loads

The patterns below cover the daily 80% — enough to write correct `.gq` and JSONL without leaving this file. The long tail (multi-hop, negation, aggregations, hybrid search, every decorator) is in [`references/queries.md`](references/queries.md) and [`references/schema.md`](references/schema.md).

**Comments in `.pg` and `.gq` are `//`, never `#`** (the #1 parse error).

### Read query (`.gq`)

```gq
query get_signal($slug: String) {
    match { $s: Signal, $s formsPattern $p }
    where $s.slug = $slug
    return { $s.slug, $s.name, $p.slug }
}
```

- **Parameterize, never interpolate.** Declare `$var: Type` in the signature; pass via `--params '{"slug":"sig-foo"}'`. An empty signature still needs parens: `query foo() { ... }`.
- **Edge traversal is lowerCamelCase** even though the schema declares edges PascalCase (`FormsPattern` → `formsPattern`).
- **System identity uses `@`.** Read `$s.@id` and `$e.@src`/`$e.@dst`;
  bare `id`, `src`, and `dst` name declared user properties. `return { $s }`
  returns an object containing `@id` and its non-Blob/non-Vector properties.
  `schema show --json` reports the graph's physical `system_columns`; do not
  substitute physical `__id` names into GQ.
- **List/sort** by appending `order { $s.stagingTimestamp desc } limit 50` after `return`. Without `order`, `limit n` returns the first `n` rows under the tie rule (each entity id in the order the pattern binds it), after reading every match; order for the rows you mean.
- **A ranking is a relation drawn with `from`**, never a call in `order` or `return` (`T65`, whose fix is printed), and the `from` names its score with `as` (`T85` without it, or with `as` on a `from` whose relation carries no unnamed score). The rule reads the relation's type: a ranking function and a `let` name bound to one (`let $r = nearest(…)`, then `from $r as $d`) need `as`; an inline read that returns a named score takes none. The canonical ranked read names its population with `let` first: `match { let $pop = { match { $d: Doc } where $d.year > 2020 return { $d } }, from nearest($pop, $d.embedding, $q, k: 10) as $distance } return { $d.slug, $distance } order { $distance } limit 10`. The `let` is the population (scope it with traversals and its `where` there; its `return` lists the bindings the query reads on), `k` is the window (required, `T17`): the `k` nearest targets with every row of each, a separate value from `limit`. The score is the column `as` names (`as $distance` for `nearest`, `as $score` for `bm25` and `rrf` by convention; any fresh name works), an ordinary column for `order` (`order { $distance }`, `order { $score desc }`, or after another key); inside an `rrf` arm a score has no name. Scope the population inside its read: elements and a `where` written after the `from` filter the selected rows and nothing refills them. Rankings restrict rows (`bm25` keeps only text matches; `nearest` skips null vectors). `distance($pop, $d.embedding, $q)` is for an exact answer or a radius, and it scans the population: every row with its exact distance, null vectors dropped; `nearest` is the answer to an unqualified request for the most similar. Both read the field's declared distance, `Vector(N, distance = "l2" | "cosine" | "dot")` (`l2` when omitted; values ascending, `dot` can be negative); a `cosine` field refuses a zero vector, stored or queried. A ranked read's JSON result carries a `ranking` object (`by`, `order`, `exhaustive`, `score_columns`); `exhaustive: false` means the `ann_nprobes` cap left vector partitions unsearched, so a nearer row may exist.

### Mutation (`.gq`)

There is **no `mutation` keyword** (`Q009`) — every block is a named `query`; a body that ends in statements is a write. A write body is groups: a group selects with the same `match { … } where …` a read writes, `match { $x: Signal } where $x.slug = $slug`, then its statements run over the bound variable, `update $x set { … }` or `delete $x`; `insert`, `upsert` or `replace T { … }` with no `match` runs once, and a later group opens with its own `match`. Properties in a `where` are always `$x.prop`, endpoints `$x.@src`/`$x.@dst`. A statement takes no `where`: `update T set { … } where …` and `delete T where …` are refused (`Q008`) with the group form printed as the fix. Dispatch with `omnigraph mutate` (not `query`). (A source may instead hold exactly one statement: `branch create|delete|merge` and `commit publish|drop` run through `mutate`; `branch list|diff|merge-base`, `branch merge … dry run` and `explain` (after any declarations its read calls) through `query`; `load csv` through `mutate`; see [`references/queries.md`](references/queries.md#branch-statements).)

```gq
query add_signal($slug: String, $name: String, $brief: String, $createdAt: DateTime) {
    replace Signal { slug: $slug, name: $name, brief: $brief,
                    stagingTimestamp: $createdAt, createdAt: $createdAt, updatedAt: $createdAt }
}
query link($from: String, $to: String) { insert FormsPattern { @src: $from, @dst: $to } }
query retitle($slug: String, $t: String) { match { $x: Signal } where $x.slug = $slug  update $x set { name: $t } }
query remove($slug: String)              { match { $x: Signal } where $x.slug = $slug  delete $x }
```

- **Every non-nullable property must be supplied.** `insert` or `replace`
  missing one is `T12`, a non-null `@embed` vector included: no write embeds,
  so assigning its source does not provide it. Supply the vector, or prepare
  it with the offline `omnigraph embed` pipeline.
- **Five write statements, one per intent.** `insert T { … }` creates and fails with `key_conflict` on an existing key; `upsert T { … }` creates or sets only the named properties (the others, Blob and vector included, keep their values); `replace T { … }` creates or writes the whole row (an omitted nullable property becomes null); `update $x set { … }` sets named properties of selected nodes or edges; `delete $x` removes them. `null` clears in every statement. A job that retries after an uncertain outcome uses `upsert` or `replace`, which are idempotent; a retried `insert` whose first attempt landed fails. `upsert`/`replace` on a type with no `@key` is `T92` (use `insert`).
- A single mutation is insert/upsert/replace/update-only **or** delete-only — never both (`T76`, which `lint` reports); split them.
- A write group's `match … where` is a read's: traversals, edge bindings (`delete $k`; `$k: Knows` alone binds every edge of the type, in a read too), blocks, `let`, `from` and `optional`; assignments may read the row (`city: $c.city`, `@dst: $c`). A `Blob` read from a row copies that cell (`data: $f.data`, also under `if`/`coalesce`); every group selects on the graph the write started from, so a selection reading a type an earlier group of the write changes is `T91` (use a second write, or several statements after one `match`); one statement giving an entity two values is `E4`.
- Edge inserts assign their endpoints as `@src` and `@dst` (`from:` and `to:` are refused with that fix); a propertyless edge needs only those, and there is no nested `data` block in GQ. An unkeyed edge insert is strict (inserting twice creates two edges). An edge type may declare `@key(@src, @dst[, prop…])` in its body when created; its writes then key on the derived id, and identical writes on two branches converge on merge. `update $k set { … }` changes an edge's properties, never its endpoints or key (T93).

### Bulk load (JSONL)

```jsonl
{"type":"Signal","data":{"slug":"sig-foo","name":"Foo","brief":"…","stagingTimestamp":"2026-04-14T00:00:00Z","createdAt":"2026-04-14T00:00:00Z","updatedAt":"2026-04-14T00:00:00Z"}}
{"edge":"FormsPattern","from":"sig-foo","to":"pat-bar","data":{}}
```

```bash
omnigraph load --data seed.jsonl --mode replace --target $GRAPH                                  # --mode is REQUIRED (no default)
omnigraph load --data delta.jsonl --from main --branch review --mode replace --target $GRAPH     # fork a review branch in one shot
```

- `--mode`, the write statement of its name: `insert` (fails on ID collision, `key_conflict`) · `upsert` (sets the properties a record names; an absent key keeps its value, `null` clears) · `replace` (writes a matched row whole — an omitted property becomes null) · `overwrite` (destructive, staged). Keyed node and edge IDs derive from their `@key` tuple; re-running a file duplicates unkeyed edges. `append` and `merge` are refused with `insert` and `replace` as fixes; a retried load uses `upsert` or `replace`. `--from <base>` forks a missing `--branch`; bare `load` needs an existing branch. Works local **and** remote.
- **Date values**: use a calendar-day string (`YYYY-MM-DD`) for `Date` and an ISO timestamp to the millisecond for `DateTime` (`.123` or `.123000`; `.123456` is refused), in both `mutate --params` and JSONL. `load` also accepts integer epoch days for `Date`.
- **CSV** is a GQ statement, not an `omnigraph load` format (`load` reads JSONL only): `omnigraph mutate --target $GRAPH -e 'load csv "s3://imports/person.csv" into node:Person mode insert header'`, with `mode` required, optional `delimiter "|"`, and `columns (a, b)` when there is no `header`. The source must lie under the graph's external Blob policy base (a direct run admits its own `file://` directory; a served run refuses `file://`) and within `load_source_max_bytes` (32 MiB default). See [CSV loading](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/mutations/index.md#csv-loading).

### Blob values

A `Blob` property is written like any other property in `insert`/`update`
params and JSONL `data`: `"base64:<payload>"` stores managed bytes, another
string stores an external URI (denied unless the graph's `external_blobs`
policy admits its base), and `null` clears an optional cell. Blobs are never
returned by `return { $n }`; read and write one cell directly:

```bash
omnigraph blob stat  node Document manual content --target $GRAPH --json        # kind, size, ETag
omnigraph blob get   node Document manual content --target $GRAPH --out manual.pdf
omnigraph blob put   node Document manual content --file manual.pdf --if-match '"<etag>"' --target $GRAPH --json
omnigraph blob clear node Document manual content --target $GRAPH --json
```

`put`/`clear` replace one cell of an existing entity as one commit (`change`),
with an optional ETag precondition; HTTP is `GET`/`HEAD`/`PUT`/`DELETE
/graphs/{graph_id}/blob`. Blob properties cannot be keys, unique, indexed or
lists. See [`references/blobs.md`](references/blobs.md).

### Dispatching

```bash
omnigraph alias  signal --params '{"slug":"sig-foo"}'                  # operator alias → its bound stored read query
omnigraph query  get_signal --params '{"slug":"sig-foo"}'   # served stored query by name (verb asserts read vs write)
omnigraph query  -e 'query q() { match { $s: Signal } return { $s.slug } limit 5 }'   # ad-hoc/inline (or: --query f.gq <name>)
omnigraph mutate add_signal --query mutations.gq --params '{"slug":"sig-foo","name":"Foo","brief":"Example","createdAt":"2026-04-14T00:00:00Z"}'   # name positional; ad-hoc file source
omnigraph lint   --schema schema.pg --query queries/foo.gq    # after EVERY .gq/.pg edit (no server needed)
```

### `.gq` grammar

The non-obvious facts that bite, then the full grammar:

- **Scalar param types**: `String Bool I32 I64 U32 U64 F32 F64 DateTime Date Blob`. Modifiers: `T?` (optional), `[T]` (list), `Vector(N)`; `$min: I32 = 18` declares a default (a literal of the type, else `T3`) that an omitted parameter takes, while a supplied value or explicit `null` replaces it; a defaulted parameter is followed only by defaulted ones (`T88`), since a call's arguments bind by position. There is **no `Int`** — use `I64`. An integer parameter takes its type's whole range (`U64` up to `18446744073709551615`); send a 64-bit value above 2^53 in `--params` as a decimal string so no client rounds it through a double.
- **A read is `match { … }`, an optional `where`, then `return`** (`order`/`limit` optional); a write ends in `insert`/`upsert`/`replace`/`update`/`delete` statements instead of `return`.
- **`match` holds elements, `where` the predicate.** Elements are bindings `$x: Type` (no property braces), triples, `optional { … }` (every row of the elements before it, once per match or once with the names it introduces null; those names are nullable after it; each adds compile work in proportion to its pattern and the names around it; a read's compile work is bounded by its plan budget, 32768 units unless it declares `@budget(plan = n)`, and a read past it is `T70`; a declared budget above the `plan_budget_limit` setting, 65536 by default and the operator's on a server, is `T89`, never clamped), `let` and `from`, separated by commas (trailing comma allowed; a newline is not a separator). `where`, after the braces, is one Boolean expression over every element, evaluated after all of them, so arithmetic in a `let`, a `from` or an `optional` runs on rows `where` removes and can fail there (`E1` overflow, `E2` zero divisor): guard it with `if(cond, value, 0)` or compute it in `return`; inside `where`, `and`/`or` guard left to right (`$n != 0 and $t / $n > 1` is safe, the reverse order is not): `match { $p: Person, $p worksAt $c } where $p.handle = $h and $c.name != "x"`. A filter or `where` inside the braces (`Q017`), a property map `$p: Person { handle: $h }` (`Q010`) and a missing comma (`Q016`) are parse errors that print the fix. Every list takes commas: return items, order keys, arguments, assignments.
- **A bare name is not a value** (`Q018`): a property is `$x.name`, a parameter `$name`, a string `"name"`. A read may not be named after a function or an element keyword (`nearest`, `contains`, `lower`, `round`, `count`, `exists`, …: `T74`), and a keyword or reserved word is never a call (`where(…)`, `and(a, b)`: `Q019`). An annotation without arguments takes no parentheses (`@name`, not `@name()`: `Q012`).
- **A block, an `optional` or an inline read binds every name new to it** (`T84`): `not exists { $q: Person, $p knows $q }`, `optional { $c: Company, $p worksAt $c }`, `from { match { $p: Person, $c: Company, $p worksAt $c } return { … } }`; a name read from the enclosing scope correlates. A triple naming a name neither in scope nor bound there is `T84`, and the diagnostic inserts the binding with the edge's end type. Binding an outer name inside a block or an `optional` is `T68`: read it unbound to correlate; `not exists { $p: Person where $p.name = "bob" }` is written `not ($p.name = "bob")`, or `not coalesce($p.age > 30, false)` when the test can be null (a bare `not` drops the rows whose test is null, which the block kept), and a negated text search `not match_terms($d.title, terms($q, mode: any))`. `$_`, an edge binding `$k:e` and the read's own `match` need no binding; the names an `optional` binds enter the enclosing scope, nullable, and a triple outside it reading one is `T90` (it would drop the rows where the name is null), whose fix moves the triple inside.
- **`limit` takes an integer literal or parameter** — `limit 50` or `limit $n`, the parameter bound to a non-negative count (a negative or null one is refused).
- **Elements that share no variable are a product, refused (`T81`)** unless every component but one is a single node binding pinned by its `@key` or `@id` in `where`: `match { $p: Person, $c: Company } where $c.slug = $s` runs, without the conjunct it is refused. Join the components with a triple (`$p worksAt $c`; the fix names it when one edge type fits) or write the intended product as a named relation, `let $cs = { match { $c: Company } return { $c } }, from $cs` (the diagnostic's suggestion, which needs review). A `where` comparison such as `$p.name = $c.name` does not join them.
- **A triple is written in its edge's declared order, source first** (`T82`): over `WorksAt: Person -> Company` write `$p worksAt $c` even when `$c` is the bound end; `$c worksAt $p` is refused whatever the end types, and the diagnostic swaps the ends. Between ends of one type (`Knows: Person -> Person`) the written order is the direction; `<knows>` reads both. A selection, `(a | b)` or `*`, reads each member in the direction its end types fix and is `T82` only when no member points along the written order.
- **Variable-hop traversal**: `$p knows{1,3} $f` — bounds are **required to be finite** (`{1,}` is rejected: "unbounded traversal is disabled"), and an edge whose endpoint types differ allows only one hop (`T5`). Hops are shortest-path distances; each `$_` is a distinct anonymous node; variables beginning `__` are reserved.
- **Undirected traversal**: `$p <knows> $f` matches the edge in either direction, deduplicated (a pair connected both ways appears once). Same-endpoint-type edges only (e.g. `Related: Issue -> Issue`) — asymmetric edges are rejected (T22). Composes with bounds (`$p <knows>{1,3} $f`) and correlated blocks (`not exists { }`, `exists { }`, `count { } > 2`).
- **Edge bindings**: an optional `$var:` prefix on the edge word — `$src $w:knows $dst`, undirected `$a $w:<related> $b` — binds the matched edge row, so edge properties work in filters (`$w.confidence = "asserted"`), projections (`return { $w.role }`), aggregates, and ordering. A bound traversal returns one row per edge (parallel edges stay distinct); binding a `{min,max}` multi-hop or rebinding a taken name is `T23` (`T68` inside a block, an `optional` or an inline read), and returning bare `$w` gives its edge object (`@id`, `@src`, `@dst`, `@type` over several types, its properties).
- **Literals & calls**: numbers (`-1` and `-0.5` are unary minus over a literal; an integer from `-9223372036854775808` to `18446744073709551615`, `T3` beyond), `now()`, `date("2026-04-29")`, `datetime("…T00:00:00Z")`, list `[…]` of literals (`[-1, 2]`) and non-null scalar parameters of one declared type (`[$a, $b, 3]`, also a `nearest` vector); no element is cast (`T53`), and a list or nullable parameter, a binding or a `let` name as an element is `T7`. Scalar functions: `if`, `coalesce`, `concat`, `lower`, `upper`, `trim`/`ltrim`/`rtrim`, `length`, `left`, `right`, `substring(s, start, len)` (1-based), `abs`, `floor`, `ceil`, `round(x, digits: n)`, `sqrt`, `power`, `exp`, `ln`, `log10`, `size(list)`, `cast(x, T)`; each is null on a null argument (`if`, `coalesce` aside), and one outside its domain or a failed `cast` refuses the read (`E5`, `E6`). A predicate over a function of a column (`lower($p.email) = $q`) uses no index: compare the bare column where an index should answer. See [functions](references/queries.md#filter-operators).
- **Filter operators**, the complete set: `starts_with($x.f, "A")`, `contains($x.f, "g")`, `in`, `>=`, `<=`, `!=`, `>`, `<`, `=`, `is null`, `is not null` (`$m.number in $numbers` tests membership in a list parameter or literal, `"rust" in $m.tags` in a list property; infix `contains`/`starts_with` is `T7`); conditions compose with `and`, `or`, `not`, parentheses and `is null` / `is not null`, and a filter keeps only rows whose expression is true (a comparison with a null operand is null). A literal compared with a property (or listed in an `in` against one), in any `where` or `let`, must fit the property's type: an enum value outside the set, a number against a non-numeric property, an integer out of an integer property's range or a malformed date is `T3`, whose fix names the nearest allowed value (a float against an integer property is fine: it compares through a cast). String predicates are exact and case-sensitive.
- **Aggregates** are `count/sum/avg/min/max/collect/stddev/percentile` (`count($f) as n`, `count(distinct $f.city) as cities`, `collect($r.key) as keys`, a `[T]` list in value order; `stddev($d.amount)` the sample deviation, `percentile($d.amount, 0.5)` exact with linear interpolation, `p` a literal from 0 to 1 or a parameter); `min`/`max` also accept String, Bool, Date, and DateTime. Alias aggregates and order by the alias; `nulls first` or `nulls last` after an order key places its nulls (`order { $d.closed desc nulls last }`). `return distinct { … }` keeps one row per distinct projected tuple.
- **Result column names must be distinct** (`T25`): alias projections that would collide.
- **Stored-query metadata**: `@description("…")` / `@instruction("…")` may follow the param list.
- **Casing**: type names uppercase-initial (`Signal`); idents/edges lowercase-initial (`formsPattern`); variables `$`-prefixed. `//` and `/* */` comments only.
- **Write the canonical spelling**: lowercase keywords and function names, double-quoted strings, `!=`, `concat(a, b)`, `if(c, a, b)`. `WHERE`, `'x'`, `<>`, `a || b` and `case when … end` also parse, as the same query; `lint` names each (`L212`–`L216`), and `omnigraph lint --fix` rewrites them, and GQ 2 text, from the printed fixes. `==`, `&&` and `!` are refused with the fix.

The compiler grammar in `crates/omnigraph-compiler/src/query/syntax/grammar.pest` is the
single source of truth.

## CLI Reference (condensed)

Select one complete destination with `--target NAME|ADDRESS` or the operator
file's `defaults.target`. Every backend invocation prints the resolved target to
stderr; machine results remain on stdout. An unknown or unsupported target
refuses without fallback. Source files and current directories never select a
backend. `--config DIR` is source input only.

- Direct graph: `--target ./graph.omni` or a registered `kind: direct, scope: graph` entry.
- Direct cluster root: `--target ./cluster --graph knowledge`; registered root targets can set `default_graph`.
- Server: `--target production --graph knowledge`; the registered target owns endpoint and one auth provider.
- Managed: `--profile work` for account operations; a managed target references that profile and pins cluster ID/incarnation. Graph operations need its endpoint and `--graph` or `default_graph`.
- Direct targets support local files, plus an inline `s3://` cluster root for `cluster plan/apply/status/force-unlock/upgrade-ledger` and `optimize`/`index build`/`index rebuild`/`cleanup --graph` while the server is stopped. Each direct writer on the root takes the admission lock. A converged local or S3 `cluster apply` releases it after its writes settle. Maintenance and an unconverged writable apply retain admission. If release is unconfirmed, compare the apply's admission ID with the current `lock_id` in `cluster status --json`. Only force-unlock a matching lock after its writer has stopped and its I/O has settled. An inline `s3://` graph (no `--graph`) also serves the direct reads (`query`, `export`, `snapshot`, `diff`, `schema show`, `branch list|diff|merge-base`, `commit list|show|changes`, `blob get|stat`) and the writes that create and fill a graph nobody serves (`init`, `schema apply`, `load`); `mutate`, `branch create|delete|merge`, `commit publish|drop`, `blob put|clear` and `changes` on cloud storage go through a server. Other cloud-direct, catalogue and Unix socket targets are unsupported. Remote inline URLs must be registered.

Bare target names resolve from the operator file; use `./` for relative inline
paths. `init --schema schema.pg ./graph.omni` is the sole positional backend
address convenience. `--as ACTOR` attributes supported direct operations, is
the actor a cluster graph's applied policy judges them by, and
names the actor `access` reports for direct storage;
served targets derive their actor from credentials and send `--as` as the
`Omnigraph-If-Actor` assertion, refusing a mismatch with `actor_mismatch` and
exit 4; managed targets refuse it. `--yes` supplies explicit
consent for destructive nonlocal operations. There is no quiet switch for the
destination line.

| Family | Operations and applicability |
|---|---|
| Engine inventory | `catalogue -e '<gq>'` or `catalogue --query file.gq`, optionally `--json`; local, without operator configuration, credentials or storage |
| Data | `query`, `mutate`, `load --mode insert\|upsert\|replace\|overwrite`, `branch`, `commit`, `snapshot`, `export`, `blob`, `diff`, `changes`; direct or served targets |
| Managed data | `graphs list` and common served graph commands, subject to endpoint capabilities and policy; no direct maintenance fallback |
| Direct schema | `schema plan`; `schema apply` and `schema upgrade-system-columns` require standalone graph targets |
| Maintenance | `optimize` on a direct target, or on a cluster server as a recorded operation; `index build`, `index rebuild --kind full-text`, `cleanup` direct only; `upgrade --target ADDRESS` is standalone and offline |
| Source-only | `lint --schema FILE --query FILE`, `cluster validate --config DIR`; no backend target |
| Root control | `queries list/validate`, `policy validate/test/explain`, `cluster observe/force-unlock/upgrade-ledger`; direct root targets; `queries list` also reads one served graph |
| Deployment | `cluster plan/apply --config DIR` on a direct root or server; `cluster status` uses only the target |
| Managed account | `cluster create/list`, `organization list`, `organization members/invitations/m2m-applications`; `--profile NAME` |
| Managed cluster | `cluster members/pull/push/plan/apply/status/operation/history/cancel/token/delete/undo-delete`; complete cluster target |
| Local configuration | `config validate/rename-profile/rename-target/recover-rename/recover-operations`, `target list/inspect/add/refresh/remove`, `skill export/show`, `version`, `embed`; `alias NAME` owns its target and graph |
| Authentication | `login --create-profile NAME`, `login --profile NAME`, or `logout --profile NAME` for platform sessions; `credentials set/status/remove/export` requires explicit profile or standalone target |
| Access | `access [--branch B [--target-branch T]]`; the actor and the actions the graph's policy grants it, from a server or managed target's access route or, for a direct graph or root target, the installed policy; catalogue targets refuse |
| Agent MCP | `mcp --target NAME [--graph G] [--write]` relays an agent's stdio MCP to an existing server or managed target's `/mcp` with that target's credential, bound to one graph, read-only tools unless `--write` (the server's policy still decides every call); a cancelled write gets no answer and may still have landed; direct targets refuse |
| Studio | `studio --target NAME [--graph G] [--json]` opens Omnigraph Studio on an existing server target through an `omnigraph-studio://open` link and prints it, sending no request; direct and managed targets refuse; without Studio it refuses `studio_unavailable` |

`query` and `mutate` invoke stored queries by positional name, or accept
`--query FILE` / `-e SOURCE`. Use `--params` or `--params-file`, never interpolate
values into query source. Reads support `--format table|json|jsonl|csv|kv|toon`;
`--format toon` encodes the same document as `--format json` in TOON;
`query --format arrow` writes an Arrow IPC stream from a direct target to a
redirected stdout ([`commands.md`](references/commands.md#output-formats-and-positions));
`--json` preserves exact receipt/error structure. Inspect `commit` and
`graph_commit_id` after uncertain writes; do not infer safe retry from a timeout.

Managed source changes use `cluster push --config DIR --expected-revision REV
--message MSG`, then `cluster plan --rev REV`, then `cluster apply --plan
PREVIEW_ID`, all with the same cluster target. Managed plan/apply reject local
`--config`, wait until `--timeout` (default 300 seconds), and return on acceptance
with `--no-wait`. A timeout cancels nothing and submits nothing new: resume
by repeating `plan` with the same `--rev` and the printed `--idempotency-key`. Creation
returns identity; it does not select a new target or bind a folder. Providers never
fall back to each other. Preserve unresolved folder lifecycle evidence and
reconcile it through explicit `config recover-operations --source DIR --profile NAME`.

For direct recovery, `cluster apply --target ROOT --deployment-id ID
--writers-stopped` has no `--config`: it reconciles an existing attempt. A fresh
apply with a caller ID requires explicit `--config`, and reusing an existing ID
only observes that attempt. Full command shapes and bounds live in
[commands](references/commands.md) and [cluster operations](references/cluster.md).

## Schema Design

Omnigraph schemas are ontologies, and when many agents share one graph the
schema is their coordinate system: it decides where a fact goes, what a stored
value means, and which paths agents reason along. Design for **convergence**:
two agents given the same input should write the same graph and read the same
meaning back. Decide conservatively what to model; once modeled, constrain
precisely, because changing a commitment later is a rebuild (adding
`@key`/`@range`/`@check`, an edge `@unique` or a required edge to an existing
type, raising an edge's `@card` minimum or lowering its maximum, removing a
constraint from a property that stays, and `T` → `T?` are refused; `@index`
additions, full-text analyzer changes, nullable additions, enum widening,
widening a `@card` range, renames, drops, `T?` → `T` and a node `@unique` apply
in place, the last two only when the stored rows already satisfy them).

In short: Gruber's five criteria (clarity · coherence · extendibility · minimal
encoding bias · minimal commitment) · neither too loose (one meaning, many
encodings) nor too tight (a meaning with no encoding): tight where agents must
converge, open at declared extension points · write the questions as `.gq`
first ·
design identity first (`@key`, keyed edges, find before create) · kinds are
types, roles are edges · put a fact on what determines it · keep attribution,
justification, confidence and time on separate axes · provenance is structural
(`Claim` → fact, `Actor`, `Source`), never a free-text `source` field · layer
extracted and synthesized knowledge over raw spans, with lineage back to them,
keyed per fact (span + extractor + statement digest) · store decisions, compute
derived facts · narrow types and closed vocabularies · constraints in the
schema; rules it cannot express as `GraphPolicy` nodes agents lint the graph
against, including an orphan check per required link (`@card` counts a node
only when a write touches it) · compose around shared identities (modules add
facets, never modify the core) from general primitives that combine · optimize
retrieval: links for recall, specific edges, filters and answer-sized units for
precision · write names, `@description` and `@instruction` for a reader without
context · never repurpose a field · measure convergence with two independent
encoders. Full text with Omnigraph
mappings: [`references/schema-design.md`](references/schema-design.md).

## Storage & Credentials

A graph's bytes live in one of four URI families, two of them previews:

- **Local filesystem** — a path or `file://` URI. The target selects the graph or cluster root explicitly; a source directory does not select storage. Local development needs no object store.
- **S3-compatible object storage** — AWS, Railway, Tigris, etc. (`s3://bucket/prefix`). Authenticate with the standard `AWS_*` environment contract.
- **Azure Blob storage preview** — `az://container/prefix`. Reads and Azurite qualification are available, but Azure is not production-supported; every write or maintenance process must be launched through the root-scoped `omnigraph-azure-admission` wrapper.
- **Google Cloud Storage preview** — `gs://bucket/prefix`, through the embedded Rust API only: cluster roots, CLI targets and servers refuse it. Configure with `GOOGLE_*` variables only; an unprefixed Google option name such as `BEARER_TOKEN` or `SERVICE_ACCOUNT` is refused.

Direct CLI targets are local, with two exceptions: a stopped S3 cluster accepts
an inline `s3://` cluster root for `cluster plan/apply/status/force-unlock/upgrade-ledger`
and the maintenance commands with `--graph`, and a graph nobody serves accepts
an inline `s3://` graph for the direct reads and for `init`, `schema apply` and
`load` (see [S3 cluster roots](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/s3-cluster-roots.md)); the CLI
then reads `AWS_REGION` (or `AWS_DEFAULT_REGION`) and endpoint variables from its environment. Otherwise,
for cloud-backed graphs, use a registered server or managed target; the server
owns storage credentials. Keep development credentials in a git-ignored
`.env.omni` and source it before starting the process that needs them:

```bash
set -a && source .env.omni && set +a
```

Direct `init`/`schema apply`/`load` write local storage or an inline `s3://` graph, and direct **`cluster apply`** writes a local or inline `s3://` cluster root, without an HTTP server. A served `load` or `cluster apply` sends the request to `omnigraph-server`, which performs the writes with its storage credentials. A managed `cluster apply --target NAME --plan PREVIEW_ID` is submitted through the profile’s control plane. A serving process needs read-write storage access for served data-plane writes. Validate with `curl http://127.0.0.1:8080/readyz` (HTTP 200, `ready: true`; `/healthz` only proves the process is alive), then `omnigraph snapshot --target <name> --graph <id> --json`.

## Project Layout

### Deployment & access

- **Cluster deployment — the only way to serve.** A `cluster.yaml` declares the
  whole deployment (graphs, schemas, stored queries, policies, optional S3/Azure
  `storage:` root); `omnigraph cluster apply` converges it and
  `omnigraph-server --cluster .` (or `--cluster s3://bucket/prefix`,
  config-free) serves it. A successful, converged local or S3 direct apply
  releases admission. For a retained lock or an unconfirmed release, follow the
  exact-ID recovery steps in `references/cluster.md` before starting the server. Send later
  changes with `cluster apply --target NAME --config DIR` using a registered server target.
  See `references/cluster.md`.
- **Direct / embedded access — no server.** Address a graph's storage directly
  with a local path or `--target file:///absolute/path/graph.omni`; `init` also accepts its creation URI positionally.
  There is **no single-graph server mode** — the server is cluster-only.
- **Agents — one path per place.** In a terminal, an agent runs CLI commands
  with `--target`, or connects its MCP client to an existing server target with
  `omnigraph mcp --target NAME` (see `references/commands.md`, MCP for agents);
  in Studio's agent panel it uses Studio's gateway. No path starts a server.

### The two config surfaces

The team owns `cluster.yaml` and referenced schemas, queries and policies.
The operator owns the `version: 1` document at `~/.omnigraph/config.yaml`.
`OMNIGRAPH_HOME` changes the operator directory; `--operator-config FILE`
selects one replacement file without merging. `--config DIR` is deployment source.
The primary [operator reference](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md) owns the complete
schema, providers, transport, defaults and upgrade procedure.

Profiles pin API/organization and own one auth provider for one identity. Managed targets
reference a profile and pin cluster ID/incarnation; standalone server targets
own endpoint/auth. Direct graph/root targets use absolute local `file://` URIs.
Every standalone target owns a single auth provider; use separate targets for
different identities at the same endpoint. Managed
targets use their pinned profile; default/global profiles cannot override it. `defaults.profile` and `defaults.target` apply only to their command
classes. A graph selector overrides target `default_graph`; direct graphs reject
it. Read output defaults to `table`. Whole-document validation is offline.

```bash
omnigraph config validate
omnigraph login --create-profile work
omnigraph cluster list --profile work --json
omnigraph target add production --profile work --cluster CLUSTER_ID
omnigraph target inspect production --resolved --json
omnigraph credentials status --profile work --json
```

Never put secrets in configuration. Providers are `omnigraph` (managed device
login), `token` (exactly one `store`, `env` or `file` source), `exec` (absolute
argv, bounded JSON protocol), managed-only `oauth_client_credentials` (explicit
HTTPS token endpoint, client ID and env/file client secret; `organization
m2m-applications create --create-profile` writes one), and standalone-only
`anonymous`. No fallback is allowed. Static installation uses
`credentials set --stdin`, not login; existing
entries require `--replace`. Managed credentials require `--profile NAME`; standalone
credentials require `--target NAME`. Status never uses network/helpers or prompts; secure-store availability
and identity remain unknown without reading secrets. Export is raw bearer-plus-newline to a pipe
only, never terminal/file output; managed-target export releases data access; `--profile` exports control access.
Neither exports refresh tokens. Read the reference before using credential commands.

Use `config rename-profile FROM TO` or `config rename-target FROM TO` to preserve custody and update
references/defaults. An interrupted rename needs `config recover-rename` against
the same operator file; conflicting edits refuse. These commands have no `--json`.
Changing a profile's principal requires `login --profile NAME
--replace-principal NEW_PRINCIPAL_ID`, matching the verified new identity and
invalidating old derived credentials. See the primary operator reference.

`login --create-profile NAME` explicitly creates a new profile, defaulting its API
to `https://platform.omnigraph.dev`. Pass `--organization ID` when the person
belongs to several organizations. An interactive login offers a choice.
With `--json` or nonterminal input, it returns `organization_required` and
the available organizations. `organization list --profile
NAME` shows the IDs. Bare login uses `defaults.profile`; it never
creates a missing profile. Neither form changes routing defaults. Operator YAML
may be read-only; credential metadata stays in writable `OMNIGRAPH_HOME`.
Credentials retain their expiry through discovery and are checked before dispatch.
Transport defaults to verified system TLS and direct routing, ignoring proxy
variables unless opted in. Custom CA plus HTTPS proxy is refused. This model
qualifies neither BYOC private routing nor workload federation. Direct aliases
cannot execute the server-owned stored-query registry. Credentials and
discovery never supply a missing destination.

### What to commit

**Commit:** `schema.pg`, `queries/*.gq`, `cluster.yaml`, `seed.md`, `seed.jsonl`, and the project's `README.md`, `AGENTS.md` and `CLAUDE.md`.

**Ignore:** `.env.omni` (credentials), `.claude/` (local agent state), `*.omni/` (local graph artifacts), `__cluster/` and `graphs/` (cluster state and per-creation graph roots).

### Give agents an `AGENTS.md`

A per-project `AGENTS.md` tells coding agents where files live, which graph target holds what, and what conventions matter; for Claude Code, add a `CLAUDE.md` whose only line is `@AGENTS.md`. Without it, agents re-discover the same things every session. [Onboarding step 8](references/onboarding.md#8-leave-the-project-ready-for-the-next-session) has the sections to write.

## Common Gotchas

These are the traps most likely to bite. Scan this table before debugging any parse or runtime error.

**Read the whole refusal, then repair in passes.** A compile reports every independent refusal of its earliest refusing stage (parsing, then typing) in one pass, in source order: one `error[CODE]` block each, with its `-->` position and `fix`; in JSON the error's `diagnostic` is the first and its `further` list the rest, each with `position`, `end` and a `suggestion` of byte edits. Apply every `machine_applicable` edit of the pass at once (they never overlap; apply from the highest offset down), compile again, and repeat; three passes reach a source with no such edit left. `omnigraph lint --fix` runs these passes on files, a directory or a cluster's stored queries (`--dry-run` previews). A `needs_review` edit is a guess (a rename, the nearest enum value) to check first. Parse refusals hide the type refusals, so fixing them can reveal more; what depends on a refused construct is not reported until it is fixed. An unknown type, property, edge, variable, alias, option or parameter type lists `nearest:` names of its kind with their types: pick from that list rather than guessing.

| Trap | Symptom | Fix |
|------|---------|-----|
| `#` comments in `.pg` | `parse error: expected schema_file` | Use `//` |
| Standalone `enum Foo { ... }` block | `parse error: expected EOI or schema_decl` | Inline: `kind: enum(a, b)` |
| `[Category]` (list of enum) | compile error | Use `[String]`; lists must contain scalars |
| Assuming `@embed` must quote its source | unnecessary schema churn | `@embed(text)` and `@embed("text")` are both valid; quoted form is canonical |
| Bare `src`/`dst` in an edge constraint on a new graph | offline `lint` passes; `init`/`schema plan` fail `unknown property reference 'Knows.src'; the system field is '@src'` | Put `@unique(@src)` inside the edge body; `src` means a declared user property |
| `_`-prefixed property on a new graph | `property name '_x' is reserved for system columns (names starting with '_')` | Rename it; `from`/`to` are also reserved on edges (`is reserved on edge types`) |
| Expecting `@embed` to populate vectors during load | missing/stale vectors | `@embed` is metadata; run the offline `omnigraph embed ... --reembed-all` file pipeline, then load its output |
| `schema apply` with feature branches open | `schema apply requires a graph with only main` | Delete them (`merge --delete-branch` or `branch delete`); a merge alone leaves the branch live |
| A read that calls itself, a `collect` of a node or edge | `T86` at type check, naming the form and saying this release does not support it yet; it prints no fix, since none keeps the rows and the result columns | Write a form the planner lowers |
| `not exists { $p knows $q }` with `$q` bound nowhere; `exists { $p: Person, … }` inside a read that binds `$p` | `T84`; `T68` | Bind the new name in the block, `not exists { $q: Person, $p knows $q }` (the diagnostic inserts it); drop the outer binding, or write a lone re-mention's filter as `not ($p.name = "bob")` (`not coalesce(…, false)` when the test can be null) |
| `$c: Company, $c worksAt $p` over `WorksAt: Person -> Company` | `T82` at the triple | Write the source first, `$p worksAt $c` (the diagnostic swaps the ends) |
| `match { $p: Person, $c: Company }` with no triple between them | `T81` at the second component | Join them through a triple (`$p worksAt $c`), pin all but one by its `@key` or `@id` in `where`, or write the product as `let $cs = { match { $c: Company } return { $c } }, from $cs` |
| `order { nearest(...) }`, `bm25(...)`/`rrf(...)` in `order` or `return` | `T65` | Name the population and draw the ranking, `let $pop = { match { … } return { $d } }, from nearest($pop, $d.embedding, $q, k: N) as $distance`, and order by `$distance` (or `$score desc`); the diagnostic prints the fix |
| `bm25` over a field whose index declares `scorer = "none"`, alone or as an `rrf` arm | `T87` | Match it in `where` (`match_terms`), or declare `scorer = "bm25_v1"` |
| `@index(fulltext, analyzer = "english")`, `scorer = "bm25"`, an unknown option | schema error listing the admitted names | Profiles are `standard_v1`, `standard_folded_v1`, `english_v1`; scorers `bm25_v1`, `none`; options `analyzer`, `scorer` |
| `from nearest($pop, …)` with no `as`; `from $docs as $s` | `T85` | Name a ranking's score, `from nearest(…) as $distance` (`as $score` for `bm25`, `rrf`); drop `as` on a `from` whose relation carries no unnamed score (the diagnostic writes either) |
| `nearest(…)` without `k:` | `T17` | Add the window, `nearest($pop, $d.embedding, $q, k: N)`; `limit` is a separate cut of the rows and may differ from `k` (a `bm25` or `rrf` read needs neither) |
| Adding non-nullable property without backfill | unsupported migration | Add it optional → backfill → promote `T?` → `T`; the promotion is refused, changing nothing, while a stored row holds a null (OG-MF-104) |
| `load csv "file://…"` with the file inside the graph's directory or, for a cluster graph, anywhere in the cluster's storage root | `external Blob base '…' overlaps an Omnigraph storage root`, code `bad_request`, `effects: none`, exit 1; nothing was written | Move the source outside the cluster's storage root (a standalone graph: outside its own root) |
| `omnigraph init --json` | `unexpected argument '--json' found` | `init` doesn't support `--json`; drop the flag |
| `omnigraph init` on an already-initialized URI | `graph already initialized or initialization metadata exists at '<uri>'` | Never overwrite it. `--force` only replaces orphan schema artifacts after proving there is no graph manifest |
| `--target` names a path with no graph (a typo, or before `init`) | `no graph at '<root>': it holds no __manifest`, code `not_found`, `effects: none`, exit 1; nothing was written. Under `--base` with a new clone root, `effects: unknown` and exit 2: the root keeps its `__clone/created` marker | Fix the path, or run `omnigraph init` first |
| `schema apply` dropping a property/type | nothing is reclaimed at apply; older commits still read the dropped data, and a dropped property's values stay in the current data files | a type: `cleanup` with a retention that excludes the pre-drop commits. A property: `optimize` first, delete branches and tags from before it, then that `cleanup`; the data is then unrecoverable |
| Committing `.env.omni` | credential leak | Add `.env*` to `.gitignore` |
| Non-parameterized query values | typecheck surprise, injection risk | Declare `$param: Type` and pass via `--params` |
| Missing required field in `insert` | ``T12: insert for `X` must provide non-nullable property `Y` `` | Accept the param in the mutation signature |
| Mixing `delete` with `insert`/`upsert`/`replace`/`update` in one query | `T76` | Split into two mutations |
| `insert` of a key that exists | `key_conflict`; nothing published | `upsert` to set the named properties, `replace` to write the whole row |
| Two `query` declarations of one name in one source (file, `-e` text or stored-query file) | `T83`, naming the line and column of both | Rename or delete the later one; names compare case-sensitively |
| `update T set { … } where …`, `delete T where …` | `Q008` | `match { $x: T } where $x.prop = $v  update $x set { … }` / `delete $x`; the diagnostic prints it |
| `$p.id`, `id: $v` for identity | ``T6`` (read): ``type `Person` has no property `id`; the system identity is `$p.@id` ``; ``T11`` (write): ``…; the engine assigns system identity`` (a failing stored-query registry quarantines its graph) | Use `$p.@id`, `$e.@src`/`@dst`, `$x.@id = $v`; `id` means a declared user property |
| Long-lived feature branches | merge conflicts, schema apply blocked | Merge promptly; delete when done |
| Merging a branch whose delta since the merge base holds over 32 MiB of keys (ids, `@key`/`@unique` values, checked edge endpoints) | `resource limit exceeded for branch-merge retained validation key bytes`; nothing published | No setting raises it, and other property values do not count. Merge in stages: `omnigraph branch create <stage> --from-commit <id>` partway along the source, merge `<stage>`, then the source |
| `mutation` keyword or wrapper in `.gq` | `Q009` (`mutation` is not a declaration keyword), or a parse error at its `{` | Use `query <name>(...) { insert T { ... } }` |
| Clause-list habits: a filter inside `match { }`, `$p: Person { name: $n }`, `not { … }`, elements without commas, a write's bindings written without `match { }` | `Q017`, `Q010`, `Q012`, `Q016`, `Q013` | `match { $p: Person, $p knows $q } where $p.name = $n and not exists { … }`; each diagnostic prints the fix |
| `--config` on a data/schema command | `unexpected argument '--config' found` | Use it only for source-taking cluster commands; select destinations with `--target` |
| `--as` names another actor than the served write's token | `actor_mismatch` (exit 4) | Use the token of that actor, or drop `--as`; the bearer token selects the actor |
| Reading a large schema via stdout-capped tool | Truncated, garbled, or duplicated output | `omnigraph schema show --target <name> --graph <id> > /tmp/schema.pg`, then read the file in chunks |
| `omnigraph load` without `--mode` | `the following required arguments were not provided: --mode <MODE>` | Pass `--mode insert\|upsert\|replace\|overwrite` — there is no default (overwrite is destructive, so it is never implicit). Address direct storage or a served graph |
| Blind retry after 504 | duplicate unkeyed nodes/edges or a repeated effect | compare the intended branch/entity state first; retry only after proving the attempt did not land |
| Review branch left after a timed-out `load --from` | uncertain load result | Inspect its content and history; matching `main`'s head alone is not proof of abandonment or authorization to delete it |
| `omnigraph schema apply` / `init` on a cluster-managed graph | refused — bypasses the cluster ledger | Evolve cluster graphs via `omnigraph cluster apply --target ROOT --config .`; `schema apply`/`init` are for a non-cluster store |
| Assuming Blob-bearing data cannot compact | unnecessary skipped maintenance | Lance 15 Blob compaction is supported; `optimize` preserves null/empty/non-empty values |
| `@unique`/`@index` on a Blob column, `@unique` on a list or vector | schema parse/validation rejection | Blob properties cannot be keys, unique, or indexed; list and vector properties cannot be keys or unique |
| An earlier binary refuses full-text search with `FullTextIndexRebuildRequired` after this one built or rebuilt an index | the earlier binary cannot verify the index's analyzer certificate | Roll back by restoring the pre-upgrade backup, or rebuild the indexes with the earlier binary; this binary answers every `match_terms` and `bm25` by the exact scan and never refuses one for an index's state |
| Opening a graph at a format below v14 | refused: `this omnigraph reads only v14 to v20` | A standalone v8, v9 or v13 graph is converted by `upgrade` (next row); any other format is rebuilt by export with the binary that wrote it, then `init` and `load --mode overwrite` |
| Opening a v8, v9 or v13 graph | refused: normal open serves v14 to v20 only and names `omnigraph upgrade` | Stop every process using the graph, back up the whole root, then run `upgrade --target ./graph.omni --check --json` and `upgrade --target ./graph.omni --json` on a standalone graph; a cluster-managed graph below v14 is exported with the build that wrote it and rebuilt. The message's positional `<graph>` examples predate `--target`. See [converting a graph](references/migrations.md#convert-a-v8-v9-or-v13-graph) |
| `as commit`, `commit publish` or `as unattached branch` on a branch still at format v14 or v15 | refused at v14 (unattached also at v15) | Make one ordinary write on that branch, or run the offline `upgrade` stamp-only route on a standalone graph |
| Using `data.id` for identity on a new graph | `unknown input field 'id': move data.id to the top-level 'id' field` | Put identity in top-level JSONL `id`; `data` contains user properties |
| Re-running a `--mode replace` load with unkeyed edges | duplicate edges | Supply stable top-level edge `id`s, or declare `@key(@src, @dst)` when creating the edge type |
| Assuming every JSON result cell has a key | absent keys for null values | Query/export JSON omits null cells; change images retain explicit nulls |
| `defaults.output: arrow` | configuration refusal | Use `table`, `json`, `jsonl`, `csv`, `kv`, or `toon`; pass `query --format arrow` per invocation on a direct target |
| `..` or a symlink in a `cluster.yaml` relative path | `config_path_escape` / `config_path_symlink` | Keep referenced files inside the config directory with plain relative paths |
| A 0.13 operator file | configuration refusal | Rewrite it as `version: 1` (see [migrations](references/migrations.md#operator-configuration-rewrite)); keep the old operator home until unresolved work is reconciled |

## Deep Dives

For anything beyond the basics, load the relevant reference file. Each is self-contained — load only what you need.

| Reference | When to load |
|-----------|--------------|
| [`references/onboarding.md`](references/onboarding.md) | Setting Omnigraph up for a new user: install, version-matched skill, finding the use case (or trying a cookbook), a first schema, local graph, load, query and branch, a completion check, then next steps |
| [`references/schema.md`](references/schema.md) | Editing `.pg` files, running `schema plan`/`apply`, renaming types, backfilling required fields |
| [`references/schema-design.md`](references/schema-design.md) | Designing or reviewing a schema: Gruber's criteria, design flow, identity, provenance, `GraphPolicy` rules, composition, and measuring convergence across agents |
| [`references/queries.md`](references/queries.md) | Writing or linting `.gq` files, search functions, aggregations, multi-hop patterns, rewriting a pre-GQ 3 source (respelling map, moved error codes) |
| [`references/data.md`](references/data.md) | Choosing between `mutate` and `load` (required `--mode`, `--from` to fork a review branch); branch review workflow; exact overwrite scope |
| [`references/blobs.md`](references/blobs.md) | Writing and reading managed/external Blob values, selectors/ranges, security and lifecycle boundaries |
| [`references/changes.md`](references/changes.md) | Exact read/write positions, conditional mutations, commit diffs, feed cursors, baselines, and retention gaps |
| [`references/remote-ops.md`](references/remote-ops.md) | Operating through `--target`: exact receipts, unknown 504 outcomes, conflict handling, and safe retry decisions |
| [`references/cluster.md`](references/cluster.md) | Cluster configuration, plan/apply, drift, and serving |
| [`references/search.md`](references/search.md) | Embeddings, `@embed`, vector/text ranking, scope-then-rank pattern |
| [`references/aliases.md`](references/aliases.md) | Defining aliases for agents, structured output, JSON args |
| [`references/stored-queries.md`](references/stored-queries.md) | Cluster stored-query registry: declaration, `queries validate/list --target`, served invocation, and `invoke_query` Cedar gating |
| [`references/server-policy.md`](references/server-policy.md) | Starting the HTTP server, routes, bearer auth, Cedar policy gating, multi-graph mode |
| [`references/one-machine.md`](references/one-machine.md) | One host: memory, threads, scratch, indexes after a load, one server for many graphs, local S3, bulk-load recipe, local embeddings |
| [`references/commands.md`](references/commands.md) | Current command shapes, addressing, output, and maintenance |
| [`references/migrations.md`](references/migrations.md) | Upgrading from 0.13: the 0.14 HTTP API, operator configuration and v14/v15 graphs; converting a v8, v9 or v13 graph offline |

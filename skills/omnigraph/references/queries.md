# Query Authoring & Linting

## Contents
- File organization
- Linting
- Parameterization
- Query structure
- System fields and result values
- Search functions
- Aggregations
- Filter operators
- Mutations
- Branch statements
- Upgrading from the older syntax
- Naming convention
- Aliases over raw queries
- Grammar facts
- Edge selections and traversal work

Writing `.gq` query files in Omnigraph.

## File Organization

- One `.gq` file per primary node type (`signals.gq`, `patterns.gq`, `elements.gq`)
- One `mutations.gq` file for all mutation queries
- Put query files in `queries/`, then declare `graphs.<id>.queries: queries/` in
  `cluster.yaml`; cluster mode does not scan an undeclared directory.

## Linting

```bash
omnigraph lint --schema schema.pg --query queries/signals.gq --json
```

Or lint against a local graph’s accepted schema:

```bash
omnigraph lint --query queries/signals.gq --target ./graph.omni --json
```

With `--json`, lint returns:
- `"status": "ok"` — all queries passed
- `"errors": N` — count of type errors (exit 1 when nonzero)
- `"warnings": N` — count of per-query warnings in `results[].warnings` (such as a mutation that declares no params) plus warning findings, including `L201` (a nullable property that no update query sets) and `L221` (implicit null placement on a nullable order key). For GQ 2 placement use `nulls first` ascending or `nulls last` descending. Compare ordered IDs under each limit.
- `"infos": N` — count of informational findings.
- Canonical forms carry a `fix`: `L203` (`count { } > 0` → `exists`), `L206` (nested `union` → flat), `L207` (`<e>` ends and alternation members in name order), `L208` (drop `asc`), `L209` (drop an alias equal to its column), `L210` (options in registry order, defaults dropped), `L211` (`bm25` over `terms(q, mode: any)` → the String), `L212` (`case … end` → nested `if`), `L217` (`$x is null desc, $x` → `$x nulls first`), `L218` (`knows{1,1}` → `knows`); warnings `L219` (a read shadows a registry row added later) and `L220` (two triples over one edge type that may match one edge: add `$b != $c`); `L204`/`L205` (`count { } >= 1` / `= 0`: same rows as `exists` / `not exists`, your choice). Write the canonical form

Lint reads one file and leaves it unchanged. In `--json`, check both
`findings[]` and `results[].diagnostics[]` for `fix` and `suggestion.edits`. Byte ranges
refer to the checked source. Check `needs_review` edits against the intended
rows before using them.

Run lint after every `.gq` or `.pg` edit. Wire into precommit.

## Parameterization

### Always declare typed parameters

```gq
query get_signal($slug: String) {
    match { $s: Signal, $s.slug = $slug }
    return { $s.slug, $s.name }
}
```

Never string-interpolate values into query bodies. Pass them via `--params`:

```bash
omnigraph query get_signal --query signals.gq --params '{"slug":"sig-foo"}'
```

The compiler typechecks parameter values against declared types.

> For one-off/ad-hoc execution, pass the query inline instead of a file with `-e/--query-string`: `omnigraph query -e 'query q($slug: String){ match { $s: Signal, $s.slug = $slug } return { $s.name } }' --params '{"slug":"sig-foo"}'` (and `omnigraph mutate -e '...'`). `-e` is mutually exclusive with `--query <file>`; ad-hoc execution uses one of them, and omitting both invokes the served stored query named by the positional `<name>`. (Operator aliases are invoked via the separate `omnigraph alias <name>` subcommand.)

## Query Structure

### Match → Return → Order → Limit

A scalar-only `match` starts with one empty row. For a Boolean parameter,
`match { $enabled }` keeps that row when true. When false, a read returns
no matching rows and an insert in that group does nothing.

`match { … }` holds the elements: bindings
`$x: Type`, triples `$a edge $b`, `optional { … }` (every row
of the elements before it, with its matches or once with the names it
introduces null; an inner scope like a block, so it binds a name new to it,
`optional { $c: Company, $p worksAt $c }` (`T84`), and reads an outer one
unbound (`T68`); those names, and its `let`s, are nullable after it, null on
a row with no match, a triple outside it reading one is `T90`, whose fix
moves the triple inside, and one of its nodes returned whole is a null object
on such a row, left out of the JSON row), `let`
and `from`, which produce rows, and tests, any Boolean expression, which
remove the rows on which they are not true. They are separated by commas and
joined by `and` (a trailing comma is allowed; a newline is not a separator),
and run in written order, each seeing only the elements before it; a test
that cannot fail plans the same wherever it is written. There is no
`where`: one, in any scope, is `Q025`, whose fix moves its expression into
the list as the last element. A binding's property braces,
`$s: Signal { slug: $slug, rank: 2 }`, mean exactly the binding and one
equality test per item, `$s: Signal, $s.slug = $slug, $s.rank = 2`, in any
element list, each value any expression; braces holding a comparison
(`{ rank > 2 }`) are `Q027` and a missing comma is `Q016`; each prints the
corrected text. Every list takes commas:
return items, order keys, call arguments and assignments.

Elements that share no variable multiply their rows. A binding, triple,
`optional` or `from` joins the variables it binds or reads; a test joins
nothing. Such a product is refused (`T81`, at the second component) unless
every component but one is a single node binding whose `@key`, or `@id`, a
test's top-level equality equates with a literal or parameter, as in a write that links two
nodes (`match { $p: Person, $c: Company, $p.handle = $h, $c.slug = $s }`).
Otherwise join the components with a triple, which the fix names when
exactly one edge type connects them, or write the intended product as a
named relation: `let $cs = { match { $c: Company } return { $c } }, from $cs`
(the suggestion writes this one, for review).

`let $v = expr` names a value for later elements, `return` and `order`; a
value that can fail (arithmetic, a function such as `sqrt` or `cast`) runs on
exactly the rows the tests written before it keep, as does a `from` or an
`optional` over one, so it fails (`E1`, `E2`, `E3`, `E5`, `E6`) on rows only a
later test removes: write that test first, guard it with `if(cond, value, 0)`
or write it in `return`, which runs after every element.
Numeric predicates treat `-0.0` and `0.0` as equal. Sorting, grouping and
`distinct` distinguish them. With an integer property, `$p.n in [9007199254740993, 2.0]`
compares the integer exactly and the float as `F64`, just like two scalar
equalities. A list parameter uses its declared element type.

Arithmetic (`+ - * / %`, unary `-`), `if` and `coalesce` widen two numeric
types to their common one: the wider integer, `I64` for `U32` with a signed
integer, `F64` for an integer or `F32` with a float. An integer literal,
`-3` included, takes the other operand's integer type when it fits
(`$p.age - -3` over an `I32` is `I32`, overflowing at `I32` with `E1`);
`U64` with a signed integer and `-` over an unsigned value are `T72`.
An integer literal reads the whole range from `-9223372036854775808` to
`18446744073709551615`: one above the `I64` range is a `U64`, written as a
parameter's value is (`$a.size = 18446744073709551615`, `replace Account
{ size: 18446744073709551615, balance: -5 }`); outside it is `T3`.
`from { match … return { … } }` joins an inline read's rows; its own
aggregate, `distinct`, `order` and `limit` run per outer row when it reads
an outer name (once otherwise), so an outer test or `limit` never widens
or replaces its cut, and `count` with no key is 0 where nothing matches; a
ranking may stand inside such a read, beside other elements, in an
`optional` or a `union` arm, or correlated on an outer name, its window its
own (per outer row); an `rrf` whose arms read an outer name fuses per outer
row.
`from union({ … }, { … })`
joins the bag of its arms' rows, columns matched by name in the first arm's
order (`return { $q as $p }` in a later one; a missing or extra name is
`T73`); an arm may return values and
group, order or cut its own rows, return edges, and read an outer name (the
union then runs per outer row). `from name(args)` runs a read
declared in the same source as an inline read, each parameter bound to its
argument in the caller's scope (`from colleagues($p.handle)` reads the
caller's `$p`, never one the called read binds); its returned columns enter
the caller's scope.

```gq
query recent_signals() {
    match { $s: Signal }
    return { $s.slug, $s.name, $s.stagingTimestamp }
    order { $s.stagingTimestamp desc }
    limit 50
}
```

An order key's nulls come last ascending and first descending (null follows
every value, as in Cypher and PostgreSQL; releases before 0.19.0 put them first ascending); write
`nulls first` or `nulls last` after the key to place them
(`order { $s.score desc nulls last }`). Only that key's nulls move: rows
whose key is null fall to the later keys.

### Edge traversal (lowerCamelCase)

Schema edges are PascalCase; traversal uses lowerCamelCase:

```gq fragment
match {
    $s: Signal,
    $s formsPattern $p,
    $s.slug = $slug,        // edge FormsPattern: Signal -> Pattern
}
```

A triple is written in the edge's declared order, source first, whichever end
is bound: `$p formsPattern $s` with `$p: Pattern` is `T82`, and the fix swaps
the ends to `$s formsPattern $p`. `<e>` reads either direction. A selection,
`(a | b)` or `*`, matches each member in the direction its end types fix and
is `T82` only when no member points along the written order.

A reserved word (`and or not is null in`) never names an edge, so `$d in $c`
is membership and `$a and $b` a conjunction; an edge an accepted schema
declares as `In` is reached through `$k: In` until the schema renames it, and
a triple over it is `T7`. An edge is written exactly as its triple spelling:
a quoted name (`$a "knows" $b`) is `Q012` and another letter case
(`$a Knows $b`) `T4`, each with the bare name as the fix. A keyword or reserved
word is never a call name: `where(…)` and `and(a, b)` are `Q019`, with the
form printed as the fix.

### Multi-hop

Chain triples:

```gq
query friends_of_friends($name: String) {
    match { $p: Person, $p knows $mid, $mid knows $fof, $p.name = $name }
    return { $fof.name }
}
```

For variable length, put finite bounds on the edge: `$p knows{1,3} $f`.
Bounds must be finite (`{1,}` is `T15`), and a bound above one needs an edge
with the same node type at both ends (`$p worksAt{1,2} $c` over
`Person -> Company` is `T5`). `$a (knows | likes) $b` follows either edge type,
and `$a *{1,3} $b` any compatible type (declare both endpoint types); both
share the `traversal_work_limit` setting.

Hop counts are shortest-path distances from the start node (`{2,2}` returns
nodes exactly two hops away); a node is not re-reached through a cycle, and
only a single hop returns the start node, through its own self-loop; a range
such as `{1,3}` never returns it. Each `$_` is a distinct
anonymous node. Binding `$p` again adds constraints on the same rows rather
than introducing a second `$p`. Variable names beginning `__` are reserved.

Without an outer `order`, `limit n` keeps the first `n` rows of an ordered
input. Filtering a single ordered `from` preserves its order. Joining it to
another source loses that order. For unordered input, `limit` uses the tie rule:
each entity id in the order the pattern binds it (an `optional`'s and a
union's names where they are written), then a `from`'s value
columns (group rows: their keys, bare nodes first). It reads every match to
find them. Add `order { … }` when the rows you mean are not the smallest ids.
`limit $n` reads the count from a parameter, which must be bound to a
non-negative integer.

### Reverse traversal

Flip the subject/object:

```gq
query employees_of($company: String) {
    match { $c: Company, $p worksAt $c, $c.name = $company }
    return { $p.name }
}
```

### Undirected traversal

For symmetric relations (same-endpoint-type edges like `IssueRelated: Issue -> Issue`),
angle brackets match the edge in **either direction**, deduplicated — one
pattern replaces querying both directions and merging:

```gq
query related_to($slug: String) {
    match { $i: Issue, $i <issueRelated> $r, $i.slug = $slug }
    return { $r.slug }
}
```

### Edge bindings — filtering and projecting edge properties

An optional `$var:` prefix on the edge word binds the matched edge *row*, so
declared edge properties (confidence, role, provenance, …) become usable
anywhere a node field is:

```gq
query asserted_links($slug: String) {
    match { $i: Issue, $i $w:issueRelated $r, $i.slug = $slug and $w.confidence = "asserted" }
    return { $r.slug, $w.confidence }
}
```

Rules: composes with the undirected form (`$a $w:<related> $b`) and inside
`not exists { }`. A bound traversal returns **one row per matching edge**, so
parallel edges between the same endpoints appear individually (unbound
traversals keep set-of-pairs semantics). Two triples of one pattern can match
the same edge: in `$a worksAt $c, $b worksAt $c`, `$b` can be `$a`, so add
`$a != $b` when two different people are meant. Rejected with `T23`: binding a
`{min,max}` multi-hop, or rebinding a taken variable name (inside a block, an
`optional` or an inline read that is `T68`). Returning bare `$w` gives its
edge object (below).

Composes with hop bounds (`$a <knows>{1,3} $b`) and `not exists { }` ("no edge in
either direction"). Asymmetric edges (e.g. `Comment -> Issue`) are rejected at
typecheck (T22) — use the directional form there.

### Correlated blocks

A block is an operand of a test: it matches its pattern once per outer row
and keeps the row by a comparison on the aggregate of its matches:
`not exists { ... }` (no match), `exists { ... }` (at least one),
`count { ... } > 2`, and `sum($d.size) { ... } > 100` (also `min`, `max`,
`avg`). As a value, `collect($d.title) { ... } as $titles` is each row's list
of the block's values, `[]` when it has none. A block holds the same element list, tests included,
`count { $p: Pattern, $s formsPattern $p, $p.kind = "x" }`, and
correlates on the elements written before it; it must read at least one
outer variable, and a block of tests alone, `exists { $p.age > 3 }`, tests
the row it is written on.
A block and an inline read bind every name new to them with a binding
element (`T84` names the triple and inserts `$p: Pattern`, the edge's end
type), read an outer name unbound to correlate on it, and refuse a binding of
an outer name (`T68`): `not exists { $p: Person, $p.name = "bob" }` is
`not ($p.name = "bob")`. An anonymous end `$_` needs no binding.
The right side is any scalar of the outer row (`count { … } >= $p.quota`)
or another block's value, and under `or` or `not` a block is a Boolean
operand like any other. A block is also a value, one per outer row:
`let $n = count { … }`, or `count { … } as $n` in `return`; with no match a
`count` is 0, a `collect` `[]` and the other aggregates null. `not { ... }` is refused
with `not exists { ... }` as the fix (`Q012`).

```gq
query orphan_signals() {
    match { $s: Signal, not exists { $s formsPattern $_ } }
    return { $s.slug }
}

query busy_signals($least: I64) {
    match { $s: Signal, count { $p: Pattern, $s formsPattern $p } >= $least }
    return { $s.slug }
}
```

### The engine catalogue (`@` types)

Five built-in node types describe the running binary, read like any type and
never written: `@Operator` (`name`, `inputs`: the physical operators),
`@Pass` (`name`, `position`: the planner passes in order), `@Setting`
(`name`, `kind`, `default`, `scope`), `@Engine` (`version`,
`current_internal_schema_version`, `min_supported_internal_schema_version`)
and `@LogicalKind` (`name`, `coverage`). No `@` type can be declared, written
or searched.

```gq
query operators() {
  match { $o: @Operator }
  return { $o.name, $o.inputs }
  order { $o.name }
}
```

Run it on any graph (`omnigraph query --target <uri> -e '…'`), on the local
binary with no store (`omnigraph catalogue -e '…' --json`), or served under the
reserved graph `og_catalog`.

## System Fields and Result Values

Use `$p.@id` for a node's identity and `$w.@id`, `$w.@src`, `$w.@dst` for a
bound edge's identity and endpoints. These meta-fields work in filters,
projections, and ordering. `$p.id` always
means a declared user property named `id`; it is not an identity shorthand.
`$w.@type` is a bound edge's schema type name (read-only). On a node binding,
which matches the one type it names, `@type` is `T6`, as `@type_id` is on any
binding; there is no `@src_type` or `@dst_type`: bind the endpoint instead.

`return { $p }` returns one column named `p` containing the node object:
`{"@id":"alice","name":"Alice"}`. It includes declared properties except
Blob and Vector properties. Project `$p.@id` for just the identity or
`$p.embedding` for a vector; Blob values require the Blob API. `return { $k }`
over an edge binding returns its edge object:
`{"@id":"e1","@src":"alice","@dst":"bob","since":2020}`, with `@type` after
`@dst` when the binding selects several edge types (`$k:(knows | likes)`), then
the properties every selected type declares, Blob and Vector left out. A node
or edge an `optional` introduces is left out of a row it did not match.

Each projection needs a distinct result column name (`T25`): use aliases when
expressions would collide. An alias is written `$n` where it is declared and
read as `$n` in `order`, including after a leading score key
(`return { $d.title as $title } order { $distance, $title }`); the result
column is `title`. A bare alias (`as n`) is `Q026` and a bare `order` key
`Q024`; an alias naming another binding or parameter in scope is `T68`. An
alias cannot be projected again in `return`. On ungrouped rows any expression may be an order key, returned
or not; a node or edge reference sorts by its identity (`order { $p }` by
`$p.@id`, an edge over several types by its type, then `@id`; the type by its
stable type id, which a rename keeps, not by its name, which
`order { $e.@type }` orders as a `String`; tie order can change after export
and load or a change of identity scheme, so order explicitly when that
matters). Over grouped rows (an aggregate or `return distinct`) an order key must
be a `return` item or its alias, such as `order { count($f) desc }` after
`count($f)` in `return` (`T42`).

In JSON results, null fields are omitted from rows and node objects; null
elements within lists remain `null`. Dates are `"2026-04-29"`; DateTime values
are UTC strings such as `"2026-04-29T10:00:00"`, without a trailing `Z` and
with a fractional part only when nonzero. Read the `columns` in the JSON
envelope to retain fields that are null in every row. Integers remain JSON
numbers, so JavaScript consumers must account for values beyond 2^53. `F32`
and vector values print at 32-bit width (`0.99`); integral floats carry `.0`;
magnitudes from 1e10 up or below 1e-5 use exponent form (`1.0e20`); a
non-finite computed float is `null`. A stored date count outside the writer's
range fails the read instead of printing.

## Search Functions

### Text search

```gq fragment
match { $d: Doc, match_terms($d.title, terms($q, mode: any)) }     // any analyzed term; needs @index or @key on the String (T27)
```

```gq fragment
match { $d: Doc, match_terms($d.title, terms($q, mode: any, max_edits: 2)) }     // within 2 edits
```

`search`, `match_text` and `fuzzy` are refused (`T6`) with the `match_terms`
call as the fix (`max_edits: 2` for a `fuzzy` without a budget).

### Vector/ranking

```gq
query vector_search($q: Vector(3072)) {
    match { let $pop = { match { $d: Doc } return { $d } }, from nearest($pop, $d.embedding, $q, k: 10) as $distance }
    return { $d.slug, $d.title }
    order { $distance }
    limit 10
}
```

`nearest`, `bm25`, and `rrf` are relations drawn into `match` with `from`: the
first argument is the population (named with `let` before the ranking, its
`return` listing the bindings the query reads on), the second the ranked
property, and `from` adds the score column under the name its `as` writes,
for example `as $distance` for `nearest` and `as $score` for `bm25` and
`rrf`; no score column has a fixed name. A `from` whose relation carries an
unnamed score (a ranking function, or a `let` name bound to one) without `as`
is `T85`, and so is an `as` on any other `from`, an inline read returning a
named score included.
Order by it (`order { $distance }`, `order { $score desc }`), at any position
of `order`; elements and tests after the `from` run over the selected rows,
which nothing refills; a ranking written as a call in `order` or `return` is `T65`, with the `from`
form printed as the fix. Rankings restrict rows: `bm25` returns only text
matches, `nearest` skips rows whose vector is null, and `rrf` returns the union
of its arms' candidates. `nearest` requires its window `k` (`T17`), the number
of nearest targets it keeps with all their rows; the `limit` is a separate cut.
BM25 needs neither, though a limit is recommended for bounded output.

Return the score by the name `as` gave it (`as $near` returns the column
`near`), or alias it; see [`search.md`](search.md#projecting-scores). The lexical
predicate `match_terms` is a Boolean operand in a test, under `not` and `or`
too, and a Boolean value in `return`, `order` or an aggregate. A ranked read's JSON carries a `ranking` object; see
[`search.md`](search.md#what-a-ranked-read-reports).

### Hybrid (reciprocal rank fusion)

Name the population once with `let` and rank it in every arm; `rrf` takes 2
to 16 arms (`nearest`, `distance`, `bm25`, another `rrf`, or an inline read
with an `order`), each over its own population and run as the same ranking
runs alone, and the arms must differ and rank one binding (`T75`):

```gq
query hybrid_search($vq: Vector(3072), $tq: String) {
    match {
        let $all = { match { $d: Doc } return { $d } },
        from rrf(nearest($all, $d.embedding, $vq, k: 10), bm25($all, $d.title, $tq)) as $score,
    }
    return { $d.slug, $d.title }
    order { $score desc }
    limit 10
}
```

## Aggregations

```gq
query friend_counts() {
    match { $p: Person, $p knows $f }
    return {
        $p.name,
        count($f) as $friends
    }
    order { $friends desc }
    limit 20
}
```

Supported: `count`, `sum`, `avg`, `min`, `max`, `collect`, `stddev`, `percentile`. Grouping is implicit on non-aggregated return fields.
`stddev($x.n)` is the sample standard deviation (null below two values) and
`percentile($x.n, 0.5)` the exact percentile with linear interpolation (null
over none), both a nullable `F64` over numeric values held in
`query_memory_bytes`; `p` is a literal from 0 to 1 (`T8` outside) or a
numeric parameter (`E5` when bound outside or to null), also through a
`from` call (a caller's column bound to `p` is `T8`), and neither takes
`distinct` (`T57`). Both work as block values too:
`percentile($s.amount, 0.5) { $s: Sale, $h sells $s } as $median`.
`count(distinct $f)` counts distinct nodes (distinct edges over an edge
binding `$k`) and `count(distinct $f.city)`
distinct non-null values; `distinct` under another aggregate but `collect` is refused
(`T57`). `collect($r.key) as $keys` gathers each group's non-null values into a
`[T]` list in the value order (`collect(distinct …)` drops repeats), `[]` over no
rows; a node or edge argument is `T86` (collect a property), and a large list
counts against `query_memory_bytes`. `return distinct { … }` keeps one row per distinct projected tuple
before `order`/`limit` (with aggregates: `T56`). A comparison in `return`
needs an alias (`T43`): `$p.age > 30 as $adult`, or over aggregates
`count($f) > 0 as $any`. Beside aggregates, an item that reads no aggregate
(`$p.age > 30 as $adult` included) is a group key. If `T9` names an
ungrouped property beside an aggregate, return that property as a key or
aggregate it. Returning the node alone does not group by its properties.
Return-clause integer `sum` accumulates exactly in 128 bits and rounds the total
once to `F64`; integer `avg` divides that exact total once. A float `sum` is the
exact sum rounded once to `F64`, and float `avg` that sum divided once by the
count, so row order never changes either; a total beyond `F64` is `E3`.

- `min`/`max` accept numeric, String, Bool (`false` before `true`), Date, and
  DateTime values and return the column's own type, the least and greatest in
  the value order an ascending `order` uses (`-0.0` before `0.0`, so a group
  holding both zeros has `min` `-0.0` and `max` `0.0`); lists, vectors, and
  Blobs are refused (`T8`).
- `sum`/`avg`/`min`/`max` over a bare node binding are refused (`T8`);
  `count($f)` is fine.
- An all-aggregate query over zero rows returns one row: `count` is 0, `collect`
  is `[]` and the other aggregates are null, so JSON omits their keys.
- An unaliased aggregate takes its argument's column name, so
  `return { $a.name, count($a.name) }` collides (`T25`). Alias aggregates.

## Filter Operators

`starts_with(…)`, `contains(…)`, `in`, `>=`, `<=`, `!=`, `>`, `<`, `=`, `is null`, `is not null`

Combine filters with `and`, `or`, `not` and parentheses (`or` binds loosest,
then `and`, then `not`); comparisons do not chain. A comparison with a null
operand is null and a filter keeps only true rows, so `not ($p.age > 30)`
skips null ages; add `or $p.age is null` to keep them. A `null` literal is typed by
its context (the other branch of `if`, the other arguments of `coalesce`, an
assigned property) and is `T7` where nothing types it; `$p.x = null` is `T7`
with `$p.x is null` as the fix. On a list property, `in` tests
membership (`"rust" in $p.tags`). Beside an integer property a float
literal is `F64` even when whole (beside an `F32` property it takes `F32` when
exactly representable): `$p.n = 9007199254740992.0` compares an `I64` as `F64`,
where integers above 2^53 round together; write the integer literal to compare
exactly. A bare name is not a value (`Q024`): write
`$p.name`, `$name` or `"name"`.

Both String predicates are functions, exact and case-sensitive:
`contains($p.name, "Al")` matches a substring and `starts_with($p.name, "A")`
a prefix. The infix forms (`$p.name contains "Al"`) and `contains` over a list
are refused (`T7`) with the call or `in` printed as the fix. They remain correct without an
index, and an index never changes their rows: a String `@index` (not a `@key` alone) builds an NGRAM that narrows
`contains` to candidates checked exactly (a needle under three characters, or with no run of
three letters or digits, reads every row) and a BTREE for `starts_with`; a list `@index` builds a
LABEL_LIST for `"x" in $p.tags`.

Scalar functions, null when an argument is null (`if` and `coalesce` aside):
`if(c, a, b)`, `coalesce(a, …)`, `concat(a, …)`; strings `lower`, `upper`
(Unicode case mapping), `trim`, `ltrim`, `rtrim` (Unicode whitespace),
`length` (characters, `I64`), `left(s, n)`, `right(s, n)`,
`substring(s, start, len)` (1-based, clipped; a negative count or length is
`E5`); numbers `abs`, `floor`, `ceil` and `round(x, digits: n)` (half away
from zero) in the operand's type, `sqrt`, `exp`, `ln`, `log10`,
`power(b, e)` as `F64` (`E5` outside the domain, `E3` for a result that is
not finite); `size(list)`; `cast(x, T)` between scalar types (`E6` for text
that is not a literal of `T` or a number out of range). A function of a
column is tested on each row the scan reads, never through an index
(`lower($p.email) = $q`, `contains(lower($d.title), $q)`), so compare the
bare column (`$p.email = $q`, `contains($d.title, $q)`) where
an index should answer. Full semantics: the user guide's "Functions and
operators" page.

`$m.number in $numbers` keeps the rows whose value is a member of a list
parameter or literal, one query instead of one per candidate; the right side
must be a list of the value's type. A list literal holds literals (`[-1, 2]`;
integers are `[U64]` with one above the `I64` range and `[F64]` beside a float,
and a negative one beside one above the `I64` range is `T3`)
and non-null scalar parameters of one declared type, the list's element type:
`$m.number in [$a, $b, "A-3"]` is pushed down as `in $numbers` is. No element
is cast, so `[$a, $b]` with `$a: I32` and `$b: I64`, or a literal of another
type, is `T53`; a list or nullable parameter, a binding or a `let` name as an
element is `T7`, and `[-$a]` does not parse. The same list may be a `nearest`
or `distance` query vector, `[$x, $y, 0.0]`. An empty `[]` takes its element
type from its context: the property it is assigned to (`set { tags: [] }` on
any list property), the other operand of `in`, or `coalesce`'s other
argument; with no such context it is `T7`.

```gq fragment
match { $p: Person, $p.age > 30
  and contains($p.name, "Al")
  and starts_with($p.name, "A") }
```

## Mutations

> **No `mutation` keyword.** Agents trained on GraphQL reflexively write `mutation { insert T { ... } }` or `mutation name(...)` — both are parse errors (`Q009` for the keyword). Every executable block in a `.gq` file is a named `query`; a body that ends in statements (`insert` / `upsert` / `replace` / `update` / `delete`) is a write. Dispatch via `omnigraph mutate` (not `query`).

A write body is one or more groups. A group selects its rows with the same
`match { … }` a read writes, tests included, `match { $x: Signal, $x.slug = $slug }`,
and its statements follow and run once per row: `update $x set { … }`,
`delete $x`. An `insert`, `upsert` or `replace T { … }` with no `match` runs once; a later group opens
with its own `match`. Every group selects on the graph the write started from,
never on an earlier group's effects, so a group whose selection reads a type an
earlier group changes is refused (`T91`). Share a `match` only when every statement
needs the same rows. An empty match skips even a constant insert. Reading
new values in a second write creates a separate commit. If it fails, the
first change remains visible. Statements sharing one `match` all read the original selected row in
expressions. Two updates assigning `n: $x.n + 1` increment it once. Use
`n: $x.n + 2` for two increments. Key and endpoint lookups see staged writes,
and updates keep staged changes to properties they leave alone. A test always names
properties through the binding (`$x.slug`, `$x.@src`). A statement takes no
`where`: `update T set { … } where …` and `delete T where …` are refused
(`Q008`), and a write's elements written without `match { }` are refused
(`Q013`); each diagnostic prints the group form. The selection takes a read's
traversals, edge bindings, blocks, `let`, `from` and `optional`, and runs as a read of the
graph the write started from:
`match { $c: Company, $p $k:worksAt $c, $c.slug = $slug }  delete $k`.
Assignments may read the row (`city: $c.city`; an endpoint as `@dst: $c`), and
an `insert`, `upsert` or `replace` runs once per row. A `Blob` read from a row copies
that cell (`data: $f.data`, also under `if` and `coalesce`; see
`references/blobs.md`); rows of one statement giving one entity's property two
values are refused (`E4`).

### Insert, upsert and replace

Five statements write, one per intent; three name their target by key:

| Statement | Key absent | Key present |
|---|---|---|
| `insert T { … }` | creates | fails with `key_conflict`; nothing publishes |
| `upsert T { … }` | creates | sets the named properties; the others, Blob and vector included, keep their values |
| `replace T { … }` | creates | writes the whole row; an omitted nullable property becomes null |
| `update $x set { … }` | selects nothing | sets the named properties of each selected node or edge |
| `delete $x` | selects nothing | removes each selected node or edge, and a node's incident edges |

`null` clears in every statement. A job that may retry after an uncertain
outcome uses `upsert` or `replace`, which are idempotent; a retried `insert`
whose first attempt landed fails with `key_conflict`, whose message names the
other two. On a type with no `@key`, `insert` always creates and `upsert` or
`replace` is `T92` (use `insert`). `upsert` reads the stored values of the
properties a row omits (Blob bytes included); a row naming every property
reads nothing more. An `update` that changes no stored value publishes no
commit; one assigning a Blob, and an unchanged `upsert` or `replace`, still
publish one.

```gq
query add_signal($slug: String, $name: String, $brief: String,
                 $stagingTimestamp: DateTime, $createdAt: DateTime, $updatedAt: DateTime) {
    replace Signal {
        slug: $slug,
        name: $name,
        brief: $brief,
        stagingTimestamp: $stagingTimestamp,
        createdAt: $createdAt,
        updatedAt: $updatedAt
    }
}
```

**Creating needs every non-nullable property.** For `insert` and `replace`,
lint catches a missing one as below; an `upsert` names only the key and what
it sets, and is refused at run time if it would create without one:

```
type error: T12: insert for `Signal` must provide non-nullable property `brief`
```

An `@embed` vector is a property like any other: no write embeds, so
assigning its source does not provide it. A non-null one omitted is `T12`, and
the message says so:

```
type error: T12: insert for `Doc` must provide non-nullable property `embedding`; it is the `@embed` vector of `body`, and assigning `body` does not provide it, since no write embeds
```

Supply the vector; use the offline embedding pipeline for generated values. A
nullable vector may be omitted and stays null.

### Insert edge

```gq
query link_signal_forms_pattern($signal: String, $pattern: String) {
    insert FormsPattern { @src: $signal, @dst: $pattern }
}
```

A propertyless edge needs only `@src` and `@dst`, the logical endpoint IDs or
bound references; the earlier `from:` and `to:` are refused (`T11`) with that
fix. GQ has no nested `data {}` block. A test reads the same names:
`match { $x: FormsPattern, $x.@src = $signal }  delete $x`.

When a node type and an edge type share a name, write `node:` or `edge:`
before it in `insert`, `upsert` and `replace`. For example, use
`insert edge:Link { @src: $a, @dst: $b }`. A bare shared name gives `T62`.
For `update` and `delete`, bind a variable. On a shared name `$x: Link`
selects a node. Bind an edge by position as in
`match { $x: Link, $y: Link, $x $e:link $y } delete $e`.
For an old predicate write on a qualified or shared type, lint reports
`Q008` and leaves the choice of binding to you.

### Update

```gq
query retitle_signal($slug: String, $new_title: String) {
    match { $x: Signal, $x.slug = $slug }
    update $x set { name: $new_title }
}
```

`update` takes a node or an edge variable. It cannot assign a `@key` property
or an edge endpoint (`T93`): delete and insert instead, in two writes. `null` as a value (`note: null`)
clears a nullable property; a null assigned to a non-nullable property is
refused before any row is matched.

### Delete

```gq
query remove_signal($slug: String) {
    match { $x: Signal, $x.slug = $slug }
    delete $x
}
```

### Multi-statement

```gq
query add_and_link($slug: String, $pattern: String, $createdAt: DateTime, $updatedAt: DateTime) {
    replace Signal { slug: $slug, name: $slug, brief: $slug,
                    stagingTimestamp: $createdAt, createdAt: $createdAt, updatedAt: $updatedAt }
    insert FormsPattern { @src: $slug, @dst: $pattern }
}
```

`replace` writes a keyed row whole and `upsert` sets only what it names; the
`FormsPattern` edge above uses `insert`: without a key it always creates, so
inserting it twice creates two edges; on an edge type with `@key(@src, @dst)` a
second `insert` fails with `key_conflict`, and `replace` makes it repeatable.
`load --mode upsert` and `--mode replace` are the bulk forms. `update $k set { … }`
changes an edge's non-key properties; to move an edge, delete it and insert
another, in two writes.

> **Constructive-only OR delete-only (the D₂ rule).** A single mutation query may contain inserts, upserts, replaces and updates, **or** deletes — never both. Mixing a `delete` with an `insert`/`upsert`/`replace`/`update` in the same query is a type error (`T76`) that `lint` reports. The split is deliberate: one mutation query is constructive XOR destructive. Split a delete-then-insert into two separate mutations.

A write's filter may compare at most four properties more than once each with `=`, `!=` or `in` (for example `$x.s in ["a"] or $x.s in ["b"]` compares `s` twice). One that compares more is refused before any effect; split the condition across groups or simplify it.

### Proposals and snapshots: `as commit`, `as unattached branch`

The clause after a write's parameters decides where its result lands; the
branch head stays where it was in both cases.

```gq
query propose_bob() as commit {
    replace Person { name: "bob", age: 41 }
}

query draft_person($name: String) as unattached branch {
    replace Person { name: $name }
}

query draft_more($base: String) as unattached branch on $base {
    replace Person { name: "carol" }
}
```

`as commit` records an unpublished commit: read it with `--snapshot <id>`,
then `commit publish "<id>"` installs it on its branch or `commit drop "<id>"`
discards it; a merge takes `branch merge feature into main as commit`.
`as unattached branch` records a snapshot that never publishes: its id is the
caller's tip, and the next write `on "<id>"` (or `on $base`) builds on it.

### Date and DateTime values

Prefer ISO strings on both paths:

| Path | Date | DateTime |
|---|---|---|
| `mutate --params` | ISO string `"2026-04-29"` | ISO string `"2026-04-29T10:00:00Z"` |
| `load` JSONL | ISO string `"2026-04-29"` (integer epoch days also accepted) | ISO string `"2026-04-29T10:00:00Z"` (integer epoch milliseconds also accepted) |

Integer epoch days remain useful for generated Arrow-oriented input, but are
not required for hand-authored JSONL. A `Date` string must name a calendar day;
a string containing a time of day is refused, even at midnight. Use `DateTime`
for an instant. A `DateTime` holds milliseconds: a string with a non-zero digit
past the third fractional digit (`"2026-04-29T10:00:00.123456Z"`) is refused on
both paths and in `datetime(...)` literals; trailing zeros (`.123000`) are
accepted. Loads refuse floats, booleans, and objects for either date
type, and refuse counts outside the JSON writer's supported calendar range.

## Branch Statements

A `.gq` source may instead hold exactly one statement, never beside a query
declaration: a branch statement, `commit publish "<id>"`/`commit drop "<id>"`,
`load csv …`, `show`, or `explain query …`:

```text
branch create "review/add-benchmark" from main
branch merge "review/add-benchmark" into main
branch delete "review/abandoned"
branch list
branch diff "review/add-benchmark" into main
branch merge-base "review/add-benchmark" into main
branch merge "review/add-benchmark" into main dry run
```

`from` and `into` default to `main`; `branch create "fix" from commit "<commit-id>"`
starts the branch at a published commit. Quote a name that is not a bare
identifier (a lowercase letter or `_`, then letters, digits, or `_`), such as
one containing `/`, `-`, or `.`. Run the writes (`branch create|delete|merge`,
`commit publish|drop`, `load csv`) with `omnigraph mutate -e '…'`
(`POST /mutate`) and the reads (`branch list|diff|merge-base`,
`merge … dry run`, `show`, `explain`) with `omnigraph query -e '…'`
(`POST /query`); the wrong verb is refused. A branch or commit statement takes
no name, `--params`, `--branch`, `--snapshot`, `--from`, or `--if-commit` (`load csv`
takes `--branch` as its target), and has no `--delete-branch` form: follow a
merge with `branch delete`. `lint` and stored-query registries reject statement files.
Outcome and receipt semantics differ from data mutations; see
[`changes.md`](changes.md#branch-statements).

## Upgrading from the Older Syntax

Omnigraph 0.19.0 removes older query forms. A stored query that no longer compiles is
unavailable while the rest of its graph serves, and the boot log, `queries
validate --json` and `cluster plan --json` give its code, position, fix and
byte edits. Review the suggestions and edit the source. Check every keyed
`insert` that an older release meant as `replace`. It compiles and fails
with `key_conflict` on an existing key. Use this map when rewriting queries.

| Older form | Current form | Code |
|---|---|---|
| a filter clause in `match` or a block | the clause kept in place as a test, with commas | `Q016` |
| `$x: T { p: v }` over a list property (earlier releases matched membership) | `$x: T, "v" in $x.p`; braces stay, meaning `$x.p = v`, equality only | `T7` |
| items separated by whitespace | commas | `Q016` |
| `not { P }` | `not exists { P }`, a test where it stands; `not { φ }` holding only filters is `not coalesce(φ, false)` | `Q012` |
| `not { $p: Person  φ }` (re-mentions an outer binding) | `not (φ)`, or `not coalesce(φ, false)` when φ can be null; under `count` or an aggregate, the scalar the block folds to over its one row (`if(φ, 1, 0)` for `count`) | `Q012`, then `T68` |
| a block of filters alone, `count { $p.age > 3 } > 0` | unchanged: a block of tests alone tests the row it is written on | none |
| a block in `match` naming a variable only a later element binds | kept in place as a test, which correlates only on the names bound before it; the new name is bound inside it | `Q016`, `T84` |
| a block's or `optional`'s triple naming a new variable | bind it inside: `count { $c: Company, $p worksAt $c }` | `T84` |
| `$c worksAt $p` against `WorksAt: Person -> Company` | `$p worksAt $c` | `T82` |
| `$x.t contains "g"`, list `$x.tags contains "r"`, `$x.t starts_with "O"` | `contains($x.t, "g")`, `"r" in $x.tags`, `starts_with($x.t, "O")` | `T7` |
| `search(f, q)`, `match_text(f, q)`, `fuzzy(f, q[, n])` | `match_terms(f, terms(q, mode: any))`, fuzzy with `max_edits: 2` (or `n`) | `T6` |
| `delete T where p = v`, `update T set { … } where …` | `match { $x: T, $x.p = v }  delete $x` / `update $x set { … }`; `from`/`to` are `$x.@src`/`$x.@dst`; an `insert` written after it stays ahead of the new group, so it runs once | `Q008` |
| `order { nearest($d.e, $q) } limit n` | `match { let $pop = { match { $d: Doc, φ } return { $d } }, from nearest($pop, $d.e, $q, k: n) as $distance } … order { $distance } limit n` | `T65` |
| `order { bm25($d.t, $q) }` | `from bm25($pop, $d.t, $q) as $score` … `order { $score desc }` | `T65` |
| `order { rrf(nearest(…), bm25(…), 60) }` | `let $all = { match { $d: Doc } return { $d } }, from rrf(nearest($all, …, k: n), bm25($all, …)) as $score`; the ranked binding's type comes from its triple's edge when no binding names it | `T65` |
| `query count()`, a read named after a function or keyword | renamed for review, `count_2` (callers invoke it by that name) | `T74`, `T69` |
| unaliased ranking in `return` (column `d._distance`, `d._score`) | `$distance as $_distance`, `$score as $_score` (`bm25` scores are now `F64`) | `T65` |

Moved codes: `T2` (an unknown property in a binding's braces) and `T11` in a
write's filter are `T6`; list equality in braces `T3` is `T7`, at the brace item; an aggregate call in a filter
(`T7`, `T44`) is `T8`; a block compared with a value of another type (`T40`)
is `T7`; a bare edge binding returned (`T23`) runs as its edge object, and a full-text call
in `return` (`T35`) runs as a Boolean; `T32`/`T33`/`T54` are `T65`; `T58` is `T9`;
`T59` is `T75`; a bare name (`T45` in an assignment, `T7` in a read's filter)
and an alias projected again (`T36`) are `Q024`; `lint` parse refusals
carry their own `Q…` code instead of `Q000`. A read named after a function
(`lower`, `length`, `round`, …) or an element keyword is `T74`; the list is
the functions of Omnigraph 0.19.0 and never grows, so a function added later never refuses an
existing read's name; over grouped rows every order key must be returned
(`T42`). With no suggested edit (`T91` prints a
prose fix): a later `update`/`delete … where` reading a type an
earlier statement of the write changed (`T91`: split the write), including
`update Doc … where …` then `insert Doc { … }`, whose `Q008` fix writes the
`insert` first; and `fuzzy(…, n)` with `n` above 2 (`T71`). An `optional`
of tests alone, `optional { $p.age > 3 }`, binds nothing and keeps every row;
move the test out of it. Every fix keeps the
comments it touches. Two keyed inserts of one key in one
write fail with `key_conflict`. The full map is the user guide's "Upgrading
queries" page.

## Naming Convention

`verb_object`:
- `get_signal`, `recent_signals`, `search_signals`
- `signal_patterns`, `signal_elements` (traversal queries)
- `add_signal`, `link_signal_forms_pattern` (mutations)

## Aliases Over Raw Queries

For anything an agent or script will call repeatedly, define an operator alias. See [`aliases.md`](aliases.md).

## Grammar Facts

The non-obvious facts that bite, then the full grammar:

- **Scalar param types**: `String Bool I32 I64 U32 U64 F32 F64 DateTime Date Blob`. Modifiers: `T?` (optional), `[T]` (list), `Vector(N)`; `$min: I32 = 18` declares a default (a literal of the type, else `T3`) that an omitted parameter takes, while a supplied value or explicit `null` replaces it; a defaulted parameter is followed only by defaulted ones (`T88`), since a call's arguments bind by position. There is **no `Int`** — use `I64`. An integer parameter takes its type's whole range (`U64` up to `18446744073709551615`); send a 64-bit value above 2^53 in `--params` as a decimal string so no client rounds it through a double.
- **A read is `match { … }`, then `return`** (`order`/`limit` optional); a write ends in `insert`/`upsert`/`replace`/`update`/`delete` statements instead of `return`.
- **`match` holds every element, tests included.** Elements are bindings `$x: Type` (property braces `$x: T { p: e }` are exactly `$x: T, $x.p = e`), triples, `optional { … }` (every row of the elements before it, once per match or once with the names it introduces null; those names are nullable after it; each adds compile work in proportion to its pattern and the names around it; a read's compile work is bounded by its plan budget, 32768 units unless it declares `@budget(plan: n)`, and a read past it is `T70`; a declared budget above the `plan_budget_limit` setting, 65536 by default and the operator's on a server, is `T89`, never clamped), `let`, `from` and tests (any Boolean expression; `$p.active` alone is one), separated by commas and joined by `and` (trailing comma allowed; a newline is not a separator). They run in written order: a test, a `let`, a `from` or an `optional` runs only on the rows the tests written before it keep, so `$n != 0, $t / $n > 1` is safe and the reverse order fails where `$n` is 0 (`E2`; `E1` for overflow): write the guarding test first, guard the value with `if(cond, value, 0)` or compute it in `return`; inside a test, `and`/`or` guard left to right too: `match { $p: Person, $p worksAt $c, $p.handle = $h, $c.name != "x" }`. A `where` in any scope (`Q025`, fixed by moving its expression into the list as the last element), a comparison in a binding's braces `$d: Doc { year >= 2025 }` (`Q027`) and a missing comma (`Q016`) are parse errors that print the fix. Every list takes commas: return items, order keys, arguments, assignments.
- **A bare name is not a value** (`Q024`): a property is `$x.name`, a parameter or a return alias `$name`, a string `"name"`. Every name the query binds is written `$n`, an alias included (`as $n`, `from … as $dist`; a bare one is `Q026`). A read may not be named after a function or an element keyword (`nearest`, `contains`, `lower`, `round`, `count`, `exists`, …: `T74`), and a keyword or reserved word is never a call (`where(…)`, `and(a, b)`: `Q019`). An annotation without arguments takes no parentheses (`@name`, not `@name()`: `Q012`).
- **A block, an `optional` or an inline read binds every name new to it** (`T84`): `not exists { $q: Person, $p knows $q }`, `optional { $c: Company, $p worksAt $c }`, `from { match { $p: Person, $c: Company, $p worksAt $c } return { … } }`; a name read from the enclosing scope correlates. A triple naming a name neither in scope nor bound there is `T84`, and the diagnostic inserts the binding with the edge's end type. Binding an outer name inside a block or an `optional` is `T68`: read it unbound to correlate; `not exists { $p: Person, $p.name = "bob" }` is written `not ($p.name = "bob")`, or `not coalesce($p.age > 30, false)` when the test can be null (a bare `not` drops the rows whose test is null, which the block kept), and a negated text search `not match_terms($d.title, terms($q, mode: any))`. `$_`, an edge binding `$k:e` and the read's own `match` need no binding; the names an `optional` binds enter the enclosing scope, nullable, and a triple outside it reading one is `T90` (it would drop the rows where the name is null), whose fix moves the triple inside.
- **`limit` takes an integer literal or parameter** — `limit 50` or `limit $n`, the parameter bound to a non-negative count (a negative or null one is refused).
- **Elements that share no variable are a product, refused (`T81`)** unless every component but one is a single node binding pinned by its `@key` or `@id` in a test: `match { $p: Person, $c: Company, $c.slug = $s }` runs, without the test it is refused. Join the components with a triple (`$p worksAt $c`; the fix names it when one edge type fits) or write the intended product as a named relation, `let $cs = { match { $c: Company } return { $c } }, from $cs` (the diagnostic's suggestion, which needs review). A test such as `$p.name = $c.name` does not join them.
- **A triple is written in its edge's declared order, source first** (`T82`): over `WorksAt: Person -> Company` write `$p worksAt $c` even when `$c` is the bound end; `$c worksAt $p` is refused whatever the end types, and the diagnostic swaps the ends. Between ends of one type (`Knows: Person -> Person`) the written order is the direction; `<knows>` reads both. A selection, `(a | b)` or `*`, reads each member in the direction its end types fix and is `T82` only when no member points along the written order.
- **Variable-hop traversal**: `$p knows{1,3} $f` — bounds are **required to be finite** (`{1,}` is rejected: "unbounded traversal is disabled"), and an edge whose endpoint types differ allows only one hop (`T5`). Hops are shortest-path distances; each `$_` is a distinct anonymous node; variables beginning `__` are reserved.
- **Undirected traversal**: `$p <knows> $f` matches the edge in either direction, deduplicated (a pair connected both ways appears once). Same-endpoint-type edges only (e.g. `Related: Issue -> Issue`) — asymmetric edges are rejected (T22). Composes with bounds (`$p <knows>{1,3} $f`) and correlated blocks (`not exists { }`, `exists { }`, `count { } > 2`).
- **Edge bindings**: an optional `$var:` prefix on the edge word — `$src $w:knows $dst`, undirected `$a $w:<related> $b` — binds the matched edge row, so edge properties work in filters (`$w.confidence = "asserted"`), projections (`return { $w.role }`), aggregates, and ordering. A bound traversal returns one row per edge (parallel edges stay distinct); binding a `{min,max}` multi-hop or rebinding a taken name is `T23` (`T68` inside a block, an `optional` or an inline read), and returning bare `$w` gives its edge object (`@id`, `@src`, `@dst`, `@type` over several types, its properties).
- **Literals & calls**: numbers (`-1` and `-0.5` are unary minus over a literal; an integer from `-9223372036854775808` to `18446744073709551615`, `T3` beyond), `now()`, `date("2026-04-29")`, `datetime("…T00:00:00Z")`, list `[…]` of literals (`[-1, 2]`) and non-null scalar parameters of one declared type (`[$a, $b, 3]`, also a `nearest` vector); no element is cast (`T53`), and a list or nullable parameter, a binding or a `let` name as an element is `T7`. Scalar functions: `if`, `coalesce`, `concat`, `lower`, `upper`, `trim`/`ltrim`/`rtrim`, `length`, `left`, `right`, `substring(s, start, len)` (1-based), `abs`, `floor`, `ceil`, `round(x, digits: n)`, `sqrt`, `power`, `exp`, `ln`, `log10`, `size(list)`, `cast(x, T)`; each is null on a null argument (`if`, `coalesce` aside), and one outside its domain or a failed `cast` refuses the read (`E5`, `E6`). A predicate over a function of a column (`lower($p.email) = $q`) uses no index: compare the bare column where an index should answer. See [functions](queries.md#filter-operators).
- **Filter operators**, the complete set: `starts_with($x.f, "A")`, `contains($x.f, "g")`, `in`, `>=`, `<=`, `!=`, `>`, `<`, `=`, `is null`, `is not null` (`$m.number in $numbers` tests membership in a list parameter or literal, `"rust" in $m.tags` in a list property; infix `contains`/`starts_with` is `T7`); conditions compose with `and`, `or`, `not`, parentheses and `is null` / `is not null`, and a filter keeps only rows whose expression is true (a comparison with a null operand is null). A literal compared with a property (or listed in an `in` against one), in any test or `let`, must fit the property's type: an enum value outside the set, a number against a non-numeric property, an integer out of an integer property's range or a malformed date is `T3`, whose fix names the nearest allowed value (a float against an integer property is fine: it compares through a cast). String predicates are exact and case-sensitive.
- **Aggregates** are `count/sum/avg/min/max/collect/stddev/percentile` (`count($f) as $n`, `count(distinct $f.city) as $cities`, `collect($r.key) as $keys`, a `[T]` list in value order; `stddev($d.amount)` the sample deviation, `percentile($d.amount, 0.5)` exact with linear interpolation, `p` a literal from 0 to 1 or a parameter); `min`/`max` also accept String, Bool, Date, and DateTime. Alias aggregates and order by the alias; `nulls first` or `nulls last` after an order key places its nulls (`order { $d.closed desc nulls last }`). `return distinct { … }` keeps one row per distinct projected tuple.
- **Result column names must be distinct** (`T25`): alias projections that would collide.
- **Stored-query metadata**: `@description("…")` / `@instruction("…")` may follow the param list.
- **Casing**: type names uppercase-initial (`Signal`); idents/edges lowercase-initial (`formsPattern`); variables `$`-prefixed. `//` and `/* */` comments only.
- **Write the canonical spelling**: lowercase keywords and function names, double-quoted strings, `!=`, `concat(a, b)`, `if(c, a, b)`, named arguments `name: value` (`@budget(plan: 100)`; `=` is `Q023`). `WHERE`, `'x'`, `<>`, `a || b`, `==`, `&&` and `!` are refused (`Q014`) with the GQ form as the fix; `case when … end` is the one other spelling that parses, as nested `if` (`L212`).

The compiler grammar in `crates/omnigraph-compiler/src/query/syntax/grammar.pest` is the
single source of truth.

## Edge Selections and Traversal Work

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

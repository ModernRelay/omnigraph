# Query Language (`.gq`)

A `.gq` file contains named, typed queries. Read queries match graph patterns
and return columns; mutation queries use the same declaration form and are
covered in [Mutations](../mutations/index.md). A file may instead hold one
statement, never beside a declaration: a branch statement (`branch create`,
`delete`, `merge`, `list`, `diff`, or `merge-base`; see [Branches, Commits, and
History](../branching/index.md)) or `show`. An `explain` statement, which
answers a read's plan instead of its rows ([Explain](explain.md)), ends its
file, after any declarations its read calls. Any of them may open with [session
settings](#session-settings) lines. A query written before Omnigraph 0.19.0 that uses
a removed form no longer compiles: see [Upgrading queries](upgrading-queries.md).

```gq
query engineers($title: String) @description("People with a title") {
  match { $p: Person, $p worksAt $c, $p.title = $title }
  return { $p.name, $c.name as $company }
  order { $company, $p.name }
  limit 50
}
```

Run an ad-hoc query with:

```bash
omnigraph query engineers --query queries.gq \
  --params '{"title":"Engineer"}' --target ./graph.omni
```

## Declarations and parameters

```text
query <name>($required: String, $optional: I32?, $min: I32 = 18) { ... }
```

Parameter types use the schema scalar types. A non-nullable parameter without
a default must be supplied; omission fails before execution. A trailing `?`
accepts `null` or an omitted value, which is null. `= value` declares a
default, a literal of the type (`T3` otherwise), that an omitted parameter
takes; a supplied value replaces it, and on a nullable parameter so does an explicit `null`. Since a call's arguments bind by position, a parameter with a default is followed only by parameters with defaults: `($min: I32 = 18, $city: String)` is `T88` at the declaration, whose fix moves the defaulted ones last.
`@description` and `@instruction` attach metadata for tool clients; an annotation without arguments takes no parentheses (`@name`, never `@name()`, which is `Q012`). An integer parameter carries
its type's whole range: a `U64` takes `0` to `18446744073709551615`. Every reader binds an argument by one rule: a fractional number for an integer parameter is refused, a whole one is the integer, and an integer for an `F32` parameter rounds once to single precision. A source
declares each name once, compared case-sensitively as a call resolves it; a
second declaration is `T83`, naming both: rename or delete the later one.

## Match patterns

A read is `match { ... }`, then `return`, `order` and `limit`. `match` holds
the elements, separated by commas and joined by `and`: bindings, triples,
`optional { ... }`, `let` and `from`, which produce rows, and tests, any
Boolean expression, which remove the rows on which they are not true. The
elements run in written order. There is no `where`: one is refused (`Q025`),
and its fix moves the expression into the list as the last element. A triple
is written source first (`T82`). Elements that share no variable are a
product, refused (`T81`) unless all but one are single bindings pinned to a
row by their `@key` or `@id`. A binding's property braces,
`$p: Person { handle: $h, age: 30 }`, mean exactly the binding and one
equality test per item, `$p: Person, $p.handle = $h, $p.age = 30`, in any
element list; each value is any expression, typed and refused as the test's. For the elements, edges, hops, products and inner scopes, with their
refusals and fixes, see [Traversal and match patterns](traversal.md). `from`
draws a ranking's rows in, and `let` names a relation; see [Search](../search/index.md).

A scalar-only `match` starts with one empty row. For a Boolean parameter,
`match { $enabled }` keeps that row when true. When false, a read returns
no matching rows and an insert in that group does nothing.

### Boolean expressions and nulls

A test combines its operands with `and`, `or`, `not` and parentheses. `or` binds
loosest, then `and`, `not`, comparison and arithmetic, so `not $p.email is null`
reads as `not ($p.email is null)`. Comparisons do not chain: `$a < $b < $c` is a
parse error. Operands of `and`, `or` and `not` must be `Bool` (`T41`), as in
`($d.stage = "open" or $d.stage = "paused") and not $d.amount < $cut`.

A comparison or string test (`contains(...)`, `starts_with(...)`) with a null
operand is null, and `not null` is null. A test keeps only rows whose
expression is true, so `not ($p.age > 30)` skips rows whose `age` is null.

Numeric comparisons choose their types before execution: an integer literal
takes the property's type when it fits, a float literal an `F32` property's
when exactly representable, else both use a common numeric type. Beside an
integer property a float literal is `F64` even when whole: an `I64` holding
`9007199254740993` equals the literal `9007199254740992.0`. Parameters use their declared type. An `F32` property
storing `0.1` differs from the literal `0.1`; `0.5` compares exactly. These
rules hold for list membership and a write's filters, in a scan or in memory.
Numeric predicates treat both signs of zero as equal. Sorting, grouping and `distinct` distinguish them. With an integer property, `$p.n in [9007199254740993, 2.0]` compares the integer exactly and the float as `F64`. A list parameter uses its declared element type.
Mixed signed and `U64` values keep integer precision. An integer literal reads from `-9223372036854775808` to `18446744073709551615`, a `U64` above the `I64` range included (`T3` beyond); `-1` and `-0.5` are unary minus over a literal, and a negative number assigned to a property is a literal of its type. A list literal of integers is `[I64]`, or `[U64]` with a member above the `I64` range, and `[F64]` with a float member; a negative member beside one above the `I64` range is `T3`. A number, enum value or date literal its
property's type cannot hold is `T3` ([checked literals](diagnostics.md#checked-literals)); a String against a number is `T7`.

| `x` | `y` | `x and y` | `x or y` |
|---|---|---|---|
| `true` | null | null | `true` |
| `false` | null | `false` | null |
| null | null | null | null |
| `true` | `false` | `false` | `true` |

`x is null` and `x is not null` are always `Bool` and are the only null tests:
A `null` literal takes the type its context fixes: the other branch of `if`, the other arguments of `coalesce`, the property it is assigned to, as in `let $r = if($n > 0, $t / $n, null)`.
Where nothing fixes its type (`return { null as $x }`, `$p.age + null`) it is `T7`, and `$p.x = null` and `$p.x != null` are `T7` whose fix writes `$p.x is null` and `$p.x is not null`. A parameter bound
to `null` makes every comparison on it null, and `is null` refuses a `Blob`.
`not ($p.age > 30) or $p.age is null` selects every row the comparison did not.

`and`, `or`, `not`, `is`, `null` and `in` are reserved words: none is a bare operand, a return alias or a call name. A keyword is never a call name either: `where(…)`, `match(…)` and `and(a, b)` are `Q019`, whose fix prints the form the word is used in (`a and b`).
Keywords and function names are lower case, strings double-quoted, inequality `!=` and a joined string `concat(a, b)`: `MATCH`, `'x'`, `<>` and `a || b` are refused (`Q014`) with that fix. `case` is the one [other spelling](functions.md#other-accepted-spellings) accepted, for `if`; lint names it. `$p.and` after a dot and `and: 1` in an assignment stay legal; `nothing` and `android` are ordinary identifiers. Whitespace may follow a minus sign: `- $p.age`, `[- 1, 2]` and a default `= - 3` read as `-$p.age`, `[-1, 2]` and `= -3`.
A bare name is never a value in a read (`Q024`): a property is `$x.name`, a parameter `$name` and a string `"name"`. Every name the query binds is written `$n` where it is declared and where it is used, a return alias included: `return { $p.name as $n } order { $n }` returns the column `n`. A bare alias, `as n`, is `Q026`, and a return alias that names another variable in scope is `T68`, so `$n` in `order` names one thing; a column drawn by `from` may be emitted again under its own name, as a `union` arm does.
A reserved word never names an edge, so `$i in $b` is always membership. A schema declaring `edge In` (or `And`, `Or`, `Not`, `Is`, `Null`) is refused when it is admitted, with the fix that renames the edge under `@rename_from`; an accepted one still opens, its edge reached through an edge binding `$k: In`, and a triple over it is `T7` with that fix. A [write](../mutations/index.md) selects the same way.

### Correlated blocks

`exists { ... }`, `not exists { ... }`, `count { ... } op value` and
`sum(expr) { ... } op value` (also `min`, `max`, `avg`, `stddev` and `percentile(expr, p)`) match a pattern once
per outer row; a block holds the same element list, tests included, `count {
$q: Person, $p knows $q, $q.age > 30 }`, reads an outer variable (`T39`, `T9`
under `not`) and binds every name new to it (`T84`, [inner
scopes](traversal.md#inner-scopes)). In a test the row is kept when the
comparison is true (`not exists` is `count = 0`, `exists` `count > 0`) against
any scalar of the outer row or another block's value (`count { … } >=
$p.quota`), by the [comparison rules](#boolean-expressions-and-nulls), and
under `or` or `not` a block is a Boolean operand like any other. A block is
also a value, `let $n = count { … }` or `count { … } as $n` in `return`, one
per outer row; `collect($q.name) { … }` is the list of its values, `[]` with none. Its argument is a scalar expression in the block's scope: numeric for
`sum`, `avg`, `stddev` and `percentile`; numeric, `String`, `Bool`, `Date` or `DateTime` for `min` and
`max`, as in `return`. With no matches `count` is `0`, `collect` `[]` and the others null.

Integer block `sum` accumulates exactly in 128 bits, refuses overflow of that
range, and rounds the total once to `F64` before comparison: `9007199254740993`
and `-9007199254740992` sum to `1`, while `9007199254740993` alone rounds to
`9007199254740992`. As in `return`, integer `avg` divides that exact total
once by the row count, so those two values average `0.5`. A float block `sum` or `avg` is exact and rounded once, as in `return`. `min` and `max` retain
the column's declared type, including the full `U64` range; comparing a `U64`
extremum with an `I64` parameter preserves both integer ranges. Row count and
column `count` use `I64` and refuse a count beyond its range; column `count`
skips null values.

The block narrows the rows before `order` and `limit`, so a paged listing
filtered by a relationship count is exact. A binding the block's traversal
connects to the outer row is reached through it, or the block runs once from a
node it binds by key if that is cheaper (`strategy` in [explain](explain.md));
a binding correlated only through a filter, or read by a text search, is
scanned. A single-hop, filter-free `count { ... }` over a directed, unbound
edge is answered from the graph index's degree. A bare aggregate in a test,
`count($d) > 2` without a block, is refused (`T8`) with the block over the
elements it counts as the fix.

```gq
query prolific($least: I64) {
    match { $a: Author, count {
        $p: Post,
        $a authored $p, $p.published = true
    } >= $least }
    return { $a.name }
    order { $a.name }
    limit 20
}
```

### Strings and lists

- `"rust" in $x.tags` tests membership when `tags` is a list.
- `$x.number in $numbers` tests membership in a list parameter or literal
  (`$x.number in ["A-1", "A-2"]`); the right side is a list of the value's type (`T7`).
  A list literal holds literals (`[-1, 2]`) and non-null scalar parameters of one declared type, its element type (`[$a, $b, "A-3"]`); no element is cast (`T53`), a list or nullable parameter, a binding or a `let` name is `T7`, and `[-$a]` does not parse.
  On a matched binding's property either list filters that binding's scan.
  An empty list has no member: `in` keeps no row, `not (... in [])` keeps the rows whose value is not null. `[]` takes its element type from its context (the property it is assigned to, the other operand, `coalesce`'s other argument); where nothing fixes it, it is `T7`.
- `contains($x.title, "graph")` tests exact, case-sensitive substring
  containment when `title` is a String.
- `starts_with($x.title, "Omni")` tests an exact, case-sensitive prefix.
- The infix forms `$x.title contains "graph"` and `$x.title starts_with "Omni"`,
  and `contains` over a list, are `T7`, with the call or `in` as the fix.

`NULL` never matches these predicates, and `%` and `_` are not wildcards. An
index never changes their rows; `@index` speeds `in` over a list and `contains`
([what `@index` builds](../schema/index.md#what-index-builds)) over the bare property, never over a function of it such as `contains(lower($x.title), $q)` ([indexes](functions.md#indexes)). Use [full-text
search](../search/index.md) for tokens, fuzzy matching, relevance.

### System fields

A node's identity and an edge's endpoints are system fields, read through
`@`-prefixed meta-fields that no user property can shadow: `$p.@id` is the
identity of any binding, `$e.@src` and `$e.@dst` the endpoints of a bound
edge. They work in filters, projections, and orderings (`$p.@id = $who`,
`return { $p.@id }`, `order { $p.@id asc }`) and answer on every graph,
whatever the stored column is called; a write reads them through its binding
too (`$x.@src = $who`), and a bare `@id` is `T6`. A stored entity's `@id` text never changes, under any later identity scheme. A bare `id` (`$p.id`, or
`id: ...` in an assignment) always names a user property called `id`; where none is declared
it is the unknown-property error, which names the meta-field. Edge writes
assign endpoints as `@src` and `@dst`. `$e.@type` returns the bound edge's
canonical schema type name as a non-null `String`, including on ordinary named
traversals; it is synthesized query metadata and cannot be written. On a node binding, which matches the one type it names, `@type` is `T6`, as `@type_id` is on any binding; an endpoint's type is the type its binding names, and there is no `@src_type` or `@dst_type`. `@src` and
`@dst` preserve stored orientation, including when the query traverses in
reverse. In type position the same prefix names an engine-owned, read-only
type: `$o: @Operator` binds the rows of the [engine catalogue](catalogue.md).

## Return, order, and limit

```gq fragment
return { $person.name, count($company) as $companies }
order { $companies desc, $person.name }
limit 20
```

Return expressions include variables, properties, literals, [arithmetic](traversal.md#values-and-inline-reads), [functions](functions.md) (`if`, `coalesce`, `concat`, `lower`, `round`, `cast`, …), `now()`, `count`,
`sum`, `avg`, `min`, `max`, `collect`, [`stddev` and `percentile`](functions.md#aggregates), and a [ranking](../search/index.md)'s score, named
by its `from`'s `as` (`T85`). Each gives one column named by its alias or
expression (`$p.name` gives `p.name`; `as $n` gives `n`; a score drawn `as $s` gives `s`); duplicates are
refused (`T25`). An alias is written `$n` and read as `$n`, in `order` too.

Integer `sum` accumulates exactly in 128 bits and rounds once to `F64`, and integer `avg` divides that total once. A float `sum` is the exact sum of its values rounded once to `F64`, and a float `avg` that
exact sum divided once by the count, so row order never changes either: `1e16`, `1.0` and `-1e16` sum to `1.0` in any order; a total beyond `F64` is `E3`. `min` and `max` accept numeric, `String`, `Bool`,
`Date`, or `DateTime` columns and keep their type, and take the least and greatest value in the value order an ascending `order` uses (false before true, dates chronologically, `-0.0` before `0.0`), so a group holding both zeros has `min` `-0.0` and `max` `0.0` whichever row comes first.
`collect(x)` is a group's non-null values as a `[T]` list in the value order (`-0.0` before `0.0`),
`collect(distinct x)` without repeats, held in `query_memory_bytes` as it grows; a reference
argument is `T86`. With no matches, an aggregate-only return gives one row (`count` 0, `collect`
`[]`, the rest null); a return that also projects a group value gives no rows.

A bare node returns one object with `@id` and every property except `Blob` and
`Vector`: `$p` produces column `p`; project a property for one field. `count($p)`
counts rows, `count(distinct $p)` distinct nodes (or edges) and `count(distinct $p.city)`
distinct non-null values, so a node reached by several paths counts once.
`sum`, `avg`, `min` and `max` require a property (`T8`) and refuse `distinct` (`T57`).

A comparison or Boolean expression needs an alias (`T43`), as in `$p.age > 30 as $adult`.
It returns `Bool` or, with a nullable operand, `Bool?`. An `is null` test always returns `Bool`.
Expressions over aggregates, literals, `now()` and parameters run once per group.
For example, `count($p) > 0 as $any` is `Bool?` because `count` is `I64?`.
Each item without an aggregate, including `$p.age > 30 as $adult`, is a group key.
In `$p.age + count($f) as $total`, return `$p.age` separately as a key or aggregate it
(`T9`). Returning `$p` alone groups by the node and leaves its properties unavailable.

`return distinct { $p.name }` keeps one row per complete projected tuple.
Repeated traversal matches and equal values on different entities collapse;
nulls compare equal. Every projection is a key, including comparisons, and
bare nodes deduplicate by identity. Deduplication follows `match` and precedes ordering and
limiting, so the limit counts distinct rows. Aggregates with `distinct` are refused (`T56`).
DISTINCT order keys must be projected values or aliases, including property keys (`T42`).

Order is total under the tie rule: after the written keys (null follows every
value, so ascending puts nulls last and descending first, as in Cypher and PostgreSQL; `nulls first` or `nulls last` after a key, as in `order { $p.age nulls first }`, places that key's nulls, and is the canonical form of the `is null` key it stands for, `$p.age is null desc, $p.age`; rows whose key is null fall to the later keys), each entity identity in the order the pattern writes it (a
traversal's destination before its edge; an edge over several types by its type, then its id), then a `from`'s value columns, all
ascending with nulls last; group rows use their keys, bare nodes (by id) first. Ids are read
only when they can change the order. A bare `limit` takes the prefix of an ordered input.
Filtering a single ordered `from` keeps its order. A join loses it. On unordered input,
`limit` sorts all matches by the tie rule. An outer `order` breaks ties on the columns the inner read exports. On ungrouped,
non-DISTINCT rows an order key need not be projected, as in `order { $p.age > 30 }`. A reference key sorts by identity:
`$p` by `$p.@id`, a multi-type edge by its type, then `@id`, returned whole or not; an identity's type compares by its stable type id, which a rename keeps, so a rename never reorders rows (`order { $e.@type }` orders the name, a `String`). Tie order is the same on the same data and release, but a graph rebuilt by export and load, which numbers its types afresh, or a later change of identity scheme can reorder ties, within one type or across types, and so change which rows a `limit` without `order` keeps. Over grouped rows,
an aggregated or DISTINCT return, an order key must be a return item or its
alias (`T42`): `count($d)` or `$deals` after `return { count($d) as $deals }`.

A read that draws from a [ranking](../search/index.md) orders by its score
column like any other: `order { $distance }` for `nearest`, by ascending
distance, and `order { $score desc }` for `bm25` and `rrf`, by descending
score, including through traversals, ranking the binding the ranking names
whichever binding its population declares first
([details](../search/index.md#ranking-a-traversal-reached-binding)). A
`nearest` window `k` and the `limit` are separate values. `limit` takes an integer literal or parameter, `limit $k`, bound to a non-negative count when the read runs. A ranking written as a call in `order` or `return` is refused (`T65`); a search
predicate in `return` is the row's Boolean.

For aggregate or DISTINCT returns, the ranking selects the input population;
it does not order the output, and its score is not an order key (`T42`); with
neither keys nor a `limit`, output is unordered. DISTINCT uses the selected
nearest population without retry overfetch, so duplicates can leave fewer rows
than the limit. BM25 reads every matching entity before the final limit.

## Blobs

A Blob property is not a read value: it cannot be projected, filtered, ordered,
aggregated, bound by `let` or tested with `is null` (`T24`). [Blobs](../blobs.md)
reads one cell, and a mutation may [copy one from the row](../blobs.md#copying-a-blob-from-a-row).

## Branches and historical reads

Reads default to `main`. Select another branch or an immutable commit with
`--branch` or `--snapshot`:

```bash
omnigraph query engineers --query queries.gq --branch review \
  --params '{"title":"Engineer"}' --target ./graph.omni
```

When the snapshot has an effective graph head, `omnigraph query --json`
includes its `graph_commit_id`, pinned with the returned rows; pass it to a
later mutation's `--if-commit` for read-modify-write. On a new, unmodified
branch it is the head inherited from the source branch. See [Branches, Commits, and History](../branching/index.md).

## JSON result spelling

JSON `rows` follow Arrow's JSON conventions: Omnigraph writes them with the
`arrow-json` writer from the result batches and keeps no per-type spelling of
its own. The spellings a consumer sees:

- A null cell's key is omitted from its row, and from a struct cell; a null
  element inside a list value stays `null`.
- `Date` is `"2024-01-01"`; `DateTime` is `"2024-01-01T12:34:56.789"` in UTC
  with no `Z`, and no fractional part when it is zero.
- Integers of every width are bare numbers; JavaScript's `JSON.parse` rounds
  values beyond 2^53.
- `F32` prints at 32-bit width (`0.99`) and `F64` at 64-bit width; integral
  floats carry `.0`; magnitudes from 1e10 up or below 1e-5 take exponent form
  (`1.0e20`, `1.0e-7`); a non-finite computed value is `null`.
- `Vector(N)` and list properties are JSON arrays.

Send a 64-bit integer above 2^53 as a decimal string, so a client that parses
JSON through a double keeps every digit. On input, a JSON number for an `F64`
parses to the nearest `F64` value, the one a GQ literal with the same digits
names, so an `F64` value read from `rows` loads back unchanged. A `Date` string is a calendar day, `"2024-01-01"`; a
string that carries a time of day, such as `"2024-01-01T02:00:00+05:00"`, is
refused as a load value, a param, or a `date(...)` literal, and an instant
belongs in a `DateTime` property. A `DateTime` holds milliseconds: a string
with a non-zero digit past the third fractional digit, such as
`"2024-01-01T00:00:00.123456Z"`, is refused as a load value, a param, or a
`datetime(...)` literal; trailing zeros, as in `.123000`, are accepted.

A `Date` or `DateTime` count outside the range the writer can format is refused
on load; a read that meets one fails with status 500 naming the column, row and
count, and an `update` of that row repairs it.

## Session settings

`set`, `reset` and `show` configure query execution; see [Session settings](settings.md).

## Linting

Validate queries without running them; a refusal reports a stable code, its
position or stage, the expectation and one fix ([Diagnostics](diagnostics.md)):

```bash
omnigraph lint --query queries.gq --schema schema.pg --json
```

A refused file reports its refusal's code at `line <n>, column <c>`: a
[branch statement](../branching/index.md) where declarations were expected is
`Q004`, a refused [settings line](#session-settings) `Q003`, and `T83` too. A
refused query reports every refusal with its code and line, and exits nonzero
on an error. [Lint](lint.md) suggests edits and canonical forms without changing the file.

For every query that compiles successfully, JSON output includes an
`operation` descriptor:

- `result` lists projected fields in return order. Each field has `name`,
  the result column (`p.name`, or the alias), `kind`, and `nullable`; list fields also have `item_kind`, and vectors
  have `vector_dim`.
- `reads` conservatively lists every node or edge type the query may inspect.
- `writes` lists every node or edge type the query may change and is empty
  for a read query.

Read and write entries are sorted, deduplicated objects with `kind`
(`node` or `edge`) and the case-sensitive `type_name`. Result kinds use
the spellings `string`, `bool`, `int`, `bigint`, `float`, `date`,
`datetime`, `blob`, `vector`, `list`, and `object`. A parse or type
error has no `operation` descriptor.

A mutation target appears in both `reads` and `writes`. An edge insert also
reads its endpoint node types, and a node delete includes incident edge types
that its cascade may remove.

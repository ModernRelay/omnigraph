# Diagnostics

Every refusal of a query carries four things: a stable code, where the failure
is, what was expected or violated, and one concrete fix. The reader is often an
agent that treats an error as the documentation it acts on, so the fix names
the construct to use, not the rule broken; with no fix, the decision is named.

| Field | Meaning |
|---|---|
| `code` | Stable identifier: `Q…` from the parser, `T…` from the type checker, `P…` from the planner, `E…` from execution. A code's meaning is frozen; its message text may improve. |
| `position` | Where the refused construct starts: `line` and `column` (1-based, in characters) and the `byte` offset. A parse refusal has one, and so does a type refusal of written text. |
| `end` | Where the refused construct ends, exclusive, in the same form: `position` to `end` is its span. |
| `stage` and `expression` | For a refusal after parsing: the stage (`typecheck`, `plan` or `execution`) and, when the site can render it, the expression it refused. |
| `expected` | What was expected or violated, one line, without a position. |
| `fix` | One concrete fix, absent when `expected` names the decision. |
| `suggestion` | Optional source edits with `applicability`, plus `start`, `end` and `replacement` for each edit. |
| `related` | Other spans the refusal names, each a `position`, an `end` and a `message`: `T83` names the first declaration of the repeated name. |
| `further` | The other refusals of the same compile pass, in source order, each in this shape. |

The one-line `error` text is the code and the expectation in the legacy form
(`parse error: …`, `type error: T6: …`, `plan error: P002: …`); the other
fields travel beside it. Codes that moved in Omnigraph 0.19.0 are listed in
[Upgrading queries](upgrading-queries.md#moved-error-codes).

## Every refusal in one pass

A compile returns every independent refusal of its earliest refusing stage
in one pass, in source order, each with its span; the first is the diagnostic
and the `error` line, the others its `further` list. The stages are parsing,
then name resolution and typing (`T83`, `T81` and `T86` included). After a
parse refusal the parser resumes at the next element, return item or order
key, assignment, argument, parameter, refused `where` (`Q025`), statement or
declaration. The type checker checks every element, conjunct, item, key, statement,
assignment and operand, in blocks, `optional`s and inline reads too, and
gives a refused construct an error type that passes every check: what reads
a name a refused construct would bind is not reported, and a block or inline
read holding a refusal is of that type. A triple end bound nowhere (`T84`)
is the exception: the triple typed it, so its block or inline read keeps the
type its fix would give, and a refusal of the scope it returns into is
reported in the same pass.

```text
query q() { match { $c: Company, $c.names = "x" and $c.slug = 3 } return { $c } }
```

```text
error[T6]: type error: T6: type `Company` has no property `names`; nearest: name (String), slug (String)
  --> line 1, column 34
error[T3]: property `slug` has type String, which is not numeric, but got the number 3
  --> line 1, column 53
  fix: "3"
```

An unknown type, property, edge, variable, return alias, option or parameter
type lists up to five names of its kind after `nearest:`, nearest first, each
with its type. An enum value outside its set lists the declared values, the
five nearest when there are more.

Applying every `machine_applicable` suggestion of one pass at once (they never
overlap) undoes no earlier edit and converges, so repairing the parse reveals
the type refusals (and an element list's repair can reveal a block's). Every
expect-error case reaches a source with no such suggestion within three passes.

## Typed suggestions

A declaration without its parameter list:

```text
query name { match { $p: Person } return { $p.name } }
```

```text
error[Q002]: parse error: expected `(`: a query declares its parameters even when it has none
  --> line 1, column 11
  fix: query name()
```

The `fix` is human-readable guidance. When the compiler can propose a specific
edit, `suggestion` carries it as data:

```json
{
  "applicability": "machine_applicable",
  "edits": [{ "start": 10, "end": 10, "replacement": "()" }]
}
```

Ranges use zero-based UTF-8 byte offsets in the exact original request source,
with an exclusive `end`. Equal offsets insert text. Ranges do not overlap;
apply multiple edits from the highest offset to the lowest. Do not apply an
edit to a source that has changed since the request.

`machine_applicable` means the compiler has enough evidence for this local
correction. `needs_review` means the caller must review the proposed change.
Neither value guarantees that the corrected query will pass every check;
validate it again. The compiler does not apply suggestions automatically.
Incomplete or ambiguous input can receive textual guidance without
`suggestion`; a missing suggestion does not mean there is no fix.

## Checked literals

A literal compared with a property, or listed in an `in` against one, is
checked against the property's type wherever it is written: a test of a
read's `match`, of a block, an `optional` or a write group's selection, and a
`let`, in either operand order. An enum value outside the declared set, a number against
a property that is not numeric, an integer outside an integer property's range
and a `date(…)` or `datetime(…)` that does not parse are `T3`: a misspelling,
refused under every operator, `!=` and `<` included. A float against an integer
or `F32` property is admitted: it compares through a cast and keeps its
fraction. `contains(…)` and `starts_with(…)` over an enum property refuse a
literal that no declared value passes. A parameter is not checked.

The fix names the nearest allowed value: the closest enum value by edit
distance, the range bound, the nearest calendar day, or a number's text as a
String (`true` or `false` for a Bool). Where the literal was written in a
comparison or an `in`, `suggestion` writes that value in its place as
`needs_review`, since the intended value is a guess. This source:

```text
query open_prs() { match { $pr: PullRequest, $pr.status = "Closed" } return { $pr.title } }
```

against `status: enum(closed, open)` is refused with `T3`, the expectation
``property `status` expects one of [closed, open], got 'Closed'``, the fix
`"closed"` and this suggestion:

```json
{
  "applicability": "needs_review",
  "edits": [{ "start": 58, "end": 66, "replacement": "\"closed\"" }]
}
```

A date with no nearest calendar day and a malformed `datetime(…)` print the
expected format instead, without an edit.

## Where the fields appear

- **CLI, human formats** (`table`, `kv`, `csv`): the form above on stderr, then `HTTP 400`
  when served, the `disposition` line and the [skill hint](../cli/index.md#output-and-errors),
  exit status 1, with no color codes and no backtrace footer.
- **CLI, machine formats**: `--json` and `--format json` print the API's error
  body pretty with its `disposition`, `--format jsonl` prints it as one line, and
  `--format toon` prints that same body as TOON. All of them go on stdout with
  exit status 1; stderr carries the skill hint. A served refusal keeps the server's `code` field
  (`bad_request`); an embedded one has none.
- **HTTP**: a `400` that refuses a query carries the additive `diagnostic`
  object in its error body. See
  [HTTP errors](../operations/troubleshooting.md#http-errors).
- **`omnigraph lint`**: a parse refusal is a finding with its own code
  (`Q001` and up) whose message is the expectation at `line <n>, column <c>`; `T83` (two declarations of one name) is a finding
  for the whole file at each later declaration's `line <n>, column <c>`. A
  refused query prints every refusal of its pass, each at its position with
  its fix, and `--json` lists them, each with the `fix` and `suggestion.edits`
  `lint --fix` applies, in `diagnostics`. See [Linting](index.md#linting).
- **`queries validate --json` and `cluster plan --json`**: each breakage or
  query parse/typecheck failure carries the same diagnostic information as
  `diagnostic` or `detail`, so a stored query the next release would refuse
  is a pre-upgrade finding. Cluster `detail` uses the compiler shape: `message`
  and a nested `stage` object. API and validation output use `expected` and
  separate `stage`/`expression` fields.

```json
{
  "error": "parse error: expected `(`: a query declares its parameters even when it has none",
  "code": "bad_request",
  "diagnostic": {
    "code": "Q002",
    "position": { "line": 1, "column": 11, "byte": 10 },
    "expected": "expected `(`: a query declares its parameters even when it has none",
    "fix": "query name()"
  }
}
```

## Parse codes

| Code | Meaning |
|---|---|
| `Q001` | The source does not match the grammar at the reported position; `expected` names the grammar rules the parser could accept there. |
| `Q002` | A query declaration is missing its parameter list. |
| `Q003` | A settings statement is refused: unknown setting, value outside its row, or a process setting in a request. |
| `Q004` | A branch, commit, show or explain statement is misplaced or malformed, or a `load csv` or `omnigraph load --mode` names a removed mode (`append` or `merge`; the fix is `insert` or `replace`). |
| `Q005` | A declaration body is refused; `expected` names the construct. |
| `Q006` | The source nests too deeply, checked before the grammar runs: more than 2,048 levels of brackets, `case`s and adjacent prefix operators (`not`, `!`, unary `-`), or an expression deeper than 16,384 levels when each `and`/`or` of a chain and each operator of an arithmetic or comparison chain also counts one. Each expression is measured alone, so sibling write groups, arguments and assignments never add up. Write a long `or` chain over one property as `$p.name in [...]`. |
| `Q007` | A traversal is written with an arrow; the fix is the triple. |
| `Q008` | An `update` or `delete` statement carries a `where`; the fix is the group's `match`, its filter a test there, as in `match { $x: Person, $x.email = $e }  delete $x`. A statement written after it that selects nothing of its own (an `insert`) stays ahead of the group the fix opens, so it runs once, not once per selected row. |
| `Q009` | `mutation` is not a declaration keyword; the fix is `query`. It catches a GraphQL habit: no Omnigraph release had the keyword, and a write was always a `query` whose body ends in statements. |
| `Q011` | A read body carries `as commit` or `as unattached branch`. |
| `Q012` | A respelling the language refuses (`not { … }`, fixed to `not exists { … }` where it stands, a chained comparison, a one-name edge group `(knows)`, a quoted edge name `$p "knows" $f`, an annotation's empty parentheses `@name()`); the fix prints the legal form. An edge whose triple spelling is a reserved word is renamed in the schema; until then a binding `$k: In` reaches it. |
| `Q013` | A write's elements are written without `match { }`, or after a statement; the fix is the group's `match`. |
| `Q014` | A spelling from another language (`==`, `&&`, `!`, `count(*)`, `like`, `\|\|`, `<>`, a single-quoted string, a keyword or function name in another letter case, …); the fix prints the GQ form. `case` is the one other spelling accepted ([other spellings](functions.md#other-accepted-spellings)). |
| `Q015` | A form the language does not have yet; the message names it: a type test `$x is T` or `$x is not T`, a union binding `$x: A \| B`, a type-variable binding `$x: $t`, `offset`, `returning`, … |
| `Q016` | Two elements, return items, order keys, call arguments or assignments are separated by whitespace alone; the fix is the comma. |
| `Q010`, `Q017`, `Q018`, `Q021`, `Q022` | Retired, their numbers never reused: `Q010` refused a binding's property braces, which the language keeps as the binding and its equality tests (`Q027` refuses braces holding anything else); `Q017` moved a test into a `where`, which the language does not have (`Q025` moves it back); `Q018` admitted a bare alias in `order` (`Q024`); `Q021` asked for `name = value` (`Q023`); `Q022` refused `as $n`, now the only spelling of an alias (`Q026`). |
| `Q019` | A call named by a keyword or a reserved word (`exists(x)`, `where(…)`, `and(a, b)`), or `from` over a parenthesized relation. |
| `Q020` | A read body's parts are missing, misplaced or unbraced. |
| `Q023` | A named argument written `name = value`, `@budget(plan = 100)`; the fix is `name: value`, as in calls and schemas. |
| `Q024` | A bare name where a value is read, `order` included: a property is `$x.name`, a parameter or a return alias `$name`, a string `"name"`; the fix is `$name` where a name the query binds bears it, however its declaration is spelled: a return alias (also `as n` or `as "n"`), a parameter, a binding, a triple's end, `let` or `from … as`. |
| `Q025` | A `where`, after `match { }` or inside a scope's braces; the fix moves its expression into the `match` list as the last element, the same term, and `lint --fix` applies it. |
| `Q026` | An alias written bare after `as`, `return { $p.name as n }` or `from … as dist`; the fix is `as $n`. The result column keeps the name without `$`. |
| `Q027` | A binding's braces hold something other than `property: value` equalities (`$d: Doc { year >= 2025 }`, `{}`, `{ @id: … }`), or an element starts with braces; the fix is the binding and the test after it, `$d: Doc, $d.year >= 2025`. |

Type codes are listed where the construct they guard is described, in
[Query language](index.md).

## Patterns that share no variable

Two components of a pattern that share no variable are `T81` at the second
component unless every component but one is key-pinned by `@key` or `@id`; see
[Traversal and match patterns](traversal.md#patterns-that-share-no-variable).

```text
query staff() { match { $c: Company, $p: Person } return { $p.name, $c.name } }
```

```text
error[T81]: type error: T81: `$p: Person` shares no variable with `$c: Company`, so the pattern multiplies their rows by a product; a product is written only when every component but one is key-pinned, one node binding whose every `@key` property, or whose `@id`, a test equates with a literal or a parameter
  --> line 1, column 38
  fix: join them through the edge, `$p worksAt $c`, or write the intended product as a named relation, `let $ps = { match { $p: Person } return { $p } }, from $ps`
```

The suggestion writes the named relation, which keeps the product's rows, and needs review: joining through the edge the `fix` names changes the rows.

## Triples against their edge's direction

A triple is written in its edge's declared order, source first; see
[Traversal and match patterns](traversal.md). A triple written against it is
`T82`, at the triple:

```text
query staff() { match { $c: Company, $c worksAt $p } return { $p.name } }
```

```text
error[T82]: type error: T82: `$c worksAt $p` is written against the declared direction of `WorksAt: Person -> Company`: a triple is written in its edge's declared order, source first, so its written order is its direction
  --> line 1, column 38
  fix: write the source first: `$p worksAt $c`
```

The machine-applicable suggestion swaps the two ends and leaves the rest as
written. A selection, `(a | b)` or `*`, is `T82` only when none of its members
points along the written order; each member matches in its own direction.

## Inner scopes

A triple in a block, an `optional` or an inline read naming a name that is
neither in scope nor bound there is `T84`; see
[Traversal and match patterns](traversal.md#inner-scopes).

```text
query loners() { match { $p: Person, not exists { $p knows $q } } return { $p.name } }
```

```text
error[T84]: type error: T84: `$q` is named in a triple of this block but bound nowhere: a name new to a block, an `optional` or an inline read is introduced by a binding element inside it, and a name read from the enclosing scope correlates
  --> line 1, column 51
  fix: bind it in the block: `$q: Person`
```

The machine-applicable suggestion inserts `$q: Person, ` before the triple and
binds every other name the scope's triples introduce in the same edit. A
triple outside an `optional` that reads a name the `optional` introduced is
`T90`; its suggestion moves the triple inside, binding the names it adds. The
fixes of `T68`, a binding of a name the enclosing scope holds, are described
there too.

## A ranked `from` names its score

A `from` whose relation carries an unnamed score, a ranking function or a
`let` bound to one, names the score with `as`; see [Search](../search/index.md). Without it
the `from` is `T85`:

```text
query near($q: Vector(3)) { match { let $pop = { match { $d: Doc } return { $d } }, from nearest($pop, $d.embedding, $q, k: 2) } return { $d.slug, $distance } }
```

```text
error[T85]: type error: T85: `from nearest(…)` ranks without naming its score: a ranked `from` names its score with `as`, and the score enters scope only under that name
  --> line 1, column 85
  fix: from nearest(…) as $distance
```

The machine-applicable suggestion writes `as $distance` after the ranking
(`as $score` for `bm25` and `rrf`), or a fresh variant when the name is taken.
An `as` on any other `from`, an inline read returning a named score
included, is `T85` too, and the suggestion removes it.

## Terms the planner does not lower

A read or write the type checker accepts, the planner runs. A term that
type-checks but that the planner has no plan for is refused at
type check with `T86`, at the construct it was written as (the `let`, the
`optional`, the `from`, the `limit`, the order key, the block's comparison,
the write group's `match`, the statement), before any storage is read. The
message names the construct and says this release does not support it yet;
a later release lowers it.

| Refused |
|---|
| A read that calls itself (`Fix`) |

A write group whose selection reads a type an earlier group of the write
changes is `T91`, not `T86`: every group selects on the write's snapshot.

```text
query reachable($from: String) { match { from union({ match { $p: Person, $p.handle = $from } return { $p as q } }, { match { from reachable($from), $r: Person, $q knows $r } return { $r as q } }) } return distinct { $q } }
```

```text
error[T86]: type error: T86: `reachable`: this release does not support a read that calls itself (`Fix`) yet
  --> line 1, column 42
```

`T86` prints a fix only where a form the planner runs has the same rows and
result columns, and none above has one.
`P006` is not a refusal: see [Planner codes](#planner-codes).

## Planner codes

A planner code refuses a well-formed, type-checked query shape by design. It
is the caller's error, answered as a bad request with the diagnostic, never as
an internal error; `P006` is the exception, the planner's assertion that the
type checker let through a term it does not lower.

| Code | Meaning |
|---|---|
| `P002` | An edge alternation or wildcard traversal has no finite traversal work limit. The fix sets `traversal_work_limit` before the query. No query through a session raises it: the setting is always finite. |
| `P003` | The traversal work limit is outside `1..=9223372036854775807`, or a plan records it twice. No query through a session raises it: an out-of-range value is refused when it is set. |
| `P004` | An edge alternation or wildcard traversal was asked to run in CSR traversal mode; it runs in `auto` or `indexed` mode. |
| `P006` | Not a refusal: the planner's assertion that a term the type checker accepted arrived unlowered. The type checker refuses every such term (`T86`), so `P006` is an internal error and a defect to report. |

`P001` and `P005` are withdrawn. A ranking ranks the binding it names
whatever its population declares first
([Search](../search/index.md#ranking-a-traversal-reached-binding)), and an
`rrf` whose arms rank two bindings is the type error `T75`.

## Execution codes

An execution code refuses a row while the query or write runs (`execution error: E2: …`). A refused write publishes nothing. A `limit`, `limit 0` included, hides no refusal: the return items and order keys are computed on every row before the cut.

| Code | Meaning |
|---|---|
| `E1` | Integer arithmetic overflowed its type. |
| `E2` | A divisor is zero. |
| `E3` | A float result is not finite. |
| `E4` | The rows of one write statement give one entity's property two values, which row order would otherwise decide; make the selection reach each entity once, or agree on the value. |
| `E5` | A [function](functions.md)'s argument is outside its domain (the root of a negative number, a negative count), or `percentile`'s bound fraction is null or outside 0 to 1. |
| `E6` | A value does not convert to `cast`'s type: text that is not a literal of the type, or a number out of its range. |
| `E7` | A recursion's last round under its `@budget(rounds: n)` still added a row, so the read stops short of its fixpoint and fails. Recursion is refused at type check in this release (`T86`); the code is reserved for the stage that runs it. |

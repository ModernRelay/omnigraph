# The `.gqt` file format

A `.gqt` file is one logic test. It can supply a schema and seed rows or run
against an existing graph. Each step states its expected result. This page is
the reference for what the parser accepts today.

The [README](README.md) owns the parts that need a longer explanation:
environments, fixtures, seams, concurrent blocks, plan lines and running. This
page gives their syntax and links there.

The parser is `crates/omnigraph-gqt-core/src/lib.rs`. Two commands answer from
it directly:

```bash
cargo run -p omnigraph-gqt --bin omnigraph-gqt -- --check path/to/case.gqt
cargo run -p omnigraph-gqt --bin omnigraph-gqt -- --grammar
```

`--check` prints every format error in a file and how to fix it. `--grammar`
prints the header keys, sections, expectation modes, rules and capabilities.

## A short example

```text
# issue: none
# notes: Rank groups the rows; name orders ties.

--- runner
timeout_ms: 10000
environments:
  - target: omnigraph-engine
    storage: local-filesystem

--- schema
node Person {
    name: String @key
    rank: I64
}

--- seed
{"type":"Person","data":{"name":"alice","rank":2}}
{"type":"Person","data":{"name":"bob","rank":1}}
{"type":"Person","data":{"name":"carol","rank":2}}
{"type":"Person","data":{"name":"dave","rank":1}}

--- query
query ranked() {
    match { $p: Person }
    return { $p.name, $p.rank }
    order { $p.rank asc, $p.name asc }
}

--- expect ordered
{"p.name": "bob", "p.rank": 1}
{"p.name": "dave", "p.rank": 1}
{"p.name": "alice", "p.rank": 2}
{"p.name": "carol", "p.rank": 2}

--- expect shape
p.name: String
p.rank: I64
```

[A longer example](#a-longer-example) uses branches and commit bindings.

## File layout

- A file is UTF-8 text with `\n` line endings. A `\r` anywhere is refused.
- A line that starts with `--- ` (three dashes and a space) opens a section.
- A section runs to the next such line or to the end of the file. No line inside
  a body can start with `--- `.
- The first word after the dashes is the section's kind. A space or a tab ends
  it. The rest of the line is its arguments.
- Everything before the first section is the header.

Sections come in this order:

| Position | Section | Count |
|---|---|---|
| 1 | `--- runner` | exactly one |
| 2 | `--- bench` | only with a `--- concurrent measured` block, and then exactly one |
| 3 | `--- schema`, then `--- seed` | both or neither |
| 4 | `--- branches` | at most one, only after a seed |
| 5 | steps, loops and `--- csv` fixtures | any number, zero included |

Comments depend on the section:

| Section | Comments |
|---|---|
| schema, query, mutate | `//` and `/* */`, as in the `.pg` and `.gq` languages |
| inline seed, JSON parameters, rows, shape, requests and concurrent expectations | none; use a `# notes:` header line |
| `--- expect plan`, `--- pin` | a line that starts with `#` is skipped |
| runner, bench, seam and generated recipes | YAML comments |
| `--- csv` | none; every line is file text |

A YAML body follows stricter rules than YAML does. Aliases, anchors, tags and
merge keys are refused. So are unknown fields, repeated fields and mapping keys
that are not strings.

## Header lines

A header line is exactly `# <key>: <value>`, with one space after `#` and one
after the colon. The value has no spaces at either end. Blank lines are allowed
between header lines. Any other line before the first section is refused.

| Key | Value | Required |
|---|---|---|
| `issue` | an issue number without sign or leading zeros, or `none` | always |
| `red_on` | free text: where and how the case failed before the fix | when `issue` is a number |
| `notes` | free text | no |
| `traversal` | `auto`, `indexed` or `csr` | no |
| `csv_slice_bytes` | a positive byte count | no |
| `overwrite_chunk_rows` | a positive row count | no |
| `writer` | `held` | no |

Only `notes` can appear more than once. Repeat it for a note of several lines.

The last four keys change how the engine runs the case:

- `traversal` builds the indexes before the first step. `auto` leaves the choice
  of traversal path to the planner. `indexed` and `csr` force that path. A step
  under a forced path fails if a traversal ran on the other one. A query with a
  traversal also fails if no traversal ran on the forced path, unless the query
  binds the edge.
- `csv_slice_bytes` sets how many source bytes one `load csv` parse partition
  owns.
- `overwrite_chunk_rows` sets how many rows a `load csv` overwrite collects
  before it writes them.
- `writer: held` makes the runner claim `main` as its writer before the first
  step.

[Plan expectations](README.md#plan-expectations) describes these four in full.

## File names

| Case | File name |
|---|---|
| `# issue: <N>` | `issue_<N>_<short_name>.gqt`, with the same number |
| `# issue: none` | `<short_name>.gqt`, and it cannot start with `issue_` |

`<short_name>` uses `a-z`, `0-9` and `_`.

A case can sit in any subdirectory of `cases/`. Under `cases/`, the test
`corpus_layout` fails on a symlink, on a file that is not `.gqt` and on a
`.gqt` file whose name starts with a dot. Other hidden files and hidden
directories are ignored. Slow cases live under `cases_slow/`
([Slow cases](README.md#slow-cases)).

## Runner section

`--- runner` is required and has no defaults.

```yaml
--- runner
timeout_ms: 10000
environments:
  - target: omnigraph-engine
    storage: local-filesystem
  - target: omnigraph-engine-dst
    storage: in-memory-object-store
    seeds: [0, 42]
```

| Field | Meaning |
|---|---|
| `timeout_ms` | Wall-time budget of the whole file, 1 to 600000. A case under `cases/` can declare at most 10000 |
| `environments` | 1 to 16 entries, no two equal |
| `target` | What executes the steps; see the next table |
| `storage` | `local-filesystem`, `in-memory-object-store`, `s3-compatible`, `azure-blob-storage` or `google-cloud-storage` |
| `seeds` | 1 to 64 distinct unsigned 64-bit integers. Required for the two `-dst` targets, refused for the others |

| Target | Runs | Storage it accepts |
|---|---|---|
| `omnigraph-engine` | The engine inside the runner | `local-filesystem`. The cloud storages only with `--store` |
| `omnigraph-engine-dst` | The engine under deterministic simulation (DST) | `in-memory-object-store`, or a simulated bucket: `s3-compatible`, `google-cloud-storage` |
| `omnigraph-server` | The case over HTTP, only when the runner is started with `--server` | Any name. It is recorded and not checked |
| `omnigraph-server-dst` | Nothing. The parser reads it and the runner refuses it | none |

Every step of a case runs on the target of the environment. A step cannot
choose its own route.

By default, each engine run starts with a fresh graph. Each DST seed runs
twice, and the two runs must agree.

**Use a disposable graph for external runs.** The direct engine writes to the
supplied `--store`. With `--base`, it writes to the clone and leaves the base
untouched. For a case with a fixture, `--store` names a fixture store: the runner
builds the declared graph there once and runs the case on a clone of it, so the
kept graph is never written. DST keeps its writes in memory. A `--server` run uses the selected
graph, where a nonempty inline seed can overwrite existing data on `main`
before the first step. See [Explicit execution](README.md#explicit-execution).

### What each target can run

A case is refused before its first step if a selected environment cannot run
one of its parts. The refusal names every such part.

| Part of a case | `omnigraph-engine` | `omnigraph-engine-dst` | `omnigraph-server` |
|---|---|---|---|
| Queries, mutations, branch and commit statements, generated loads, `--- optimize` | yes | yes | yes |
| `--- restart` | yes | yes | no |
| Settings step, or a settings prefix on a write statement, `load csv` or `show` | yes | yes | no |
| `--- concurrent`, `--- concurrent measured` | yes | yes | no |
| `--- concurrent scripted` | no | yes | no |
| `--- seam` | no | yes | no |
| `--- expect plan` on a query or `load csv` step | yes | yes | no |
| `--- pin` | yes | yes | no |
| [Reference comparison](#reference-comparison) | yes | no | no |
| `--- expect requests` | no | yes | no |
| Queries that use a search function | yes | yes | no |
| `--- csv` sections, and a `load csv` source that is not a URI | yes | yes | no |
| `# traversal:`, `# csv_slice_bytes:`, `# overwrite_chunk_rows:`, `# writer:` | yes | yes | no |

Against a server, one section is read and not checked: `--- expect shape`.
`--- optimize` needs a server that has the operation routes.

## Schema, seed and other fixtures

| Section | Body | Effect |
|---|---|---|
| `--- schema` | `.pg` source | The engine creates the graph with it. A server graph must already have a matching schema |
| `--- seed` | One JSON object per line, blank lines ignored | Loaded into `main` in one overwrite load. An empty body loads nothing |
| `--- seed generate: v1 seed: <u64>` | YAML recipe | Generated rows, appended batch by batch |
| `--- branches generate: v1 seed: <u64> count: <n> prefix: <name> [from: <branch>]` | YAML recipe, or empty | Creates the branches `<name>0` to `<name><n-1>` and loads the recipe into each |
| `--- csv <name>` | CSV text | A file that `load csv "<name>"` can read |

A seed line is an ordinary load record:

```text
{"type":"Person","data":{"name":"alice"}}
{"edge":"Knows","from":"alice","to":"bob","data":{"since":2020}}
```

- A schema may use `@embed`. A load or write supplies the vector itself.
  A string query to `nearest` would need an embedding provider and is refused.
- A file without schema and seed needs a graph that exists already. It runs only
  with `--store` or `--server`, so it cannot live under `cases/`.
- Seed and branches are part of the fixture. They have no step number, and an
  error in them is a setup failure.
- A `--- csv` section can stand anywhere among the steps, but not inside one.
  Its text is every line up to the next section, blank lines included. Its name
  is a bare file name, used once per case.

Details: [generated fixtures](README.md#generated-fixtures-and-loads) and
[CSV fixtures](README.md#csv-fixtures-and-the-load-statement).

## Steps

Steps run in file order. Each gets a number, starting at 1. Failure messages use
that number. The case stops at its first failing step.

| Section | Body |
|---|---|
| `--- query [branch: <name>]` | One read declaration |
| `--- query snapshot: $<name>` | One read declaration, run at a [bound commit](#commit-bindings) |
| `--- query` | One read statement: `branch list`, `branch diff`, `branch merge-base`, `branch merge … dry run` or `show` |
| `--- mutate [branch: <name>] [from: <base>] [if_commit: $<name>]` | One mutation declaration |
| `--- mutate [branch: <name>]` | One `load csv` statement |
| `--- mutate` | One write statement: `branch create`, `branch delete`, `branch merge`, `commit publish` or `commit drop` |
| `--- mutate` | Only `set` and `reset` lines: a [settings step](#settings) |
| `--- load generate: v1 seed: <u64> mode: <insert\|upsert\|replace> [branch: <name>]` | YAML recipe of rows to load |
| `--- concurrent`, `--- concurrent scripted`, `--- concurrent measured` | Two or more sessions that run at the same time |
| `--- restart` | Empty. Closes the engine and opens the same storage again |
| `--- optimize` | Empty. Runs the engine's optimize on `main` |

- `branch:` defaults to `main`. The name is taken as written, so do not quote
  it.
- `from:` names the branch a missing `branch:` is created from before the
  mutation runs on it. `if_commit:` names a [bound commit](#commit-bindings)
  as the head the write requires: the head of `branch:`, or the head of
  `from:` while `branch:` does not exist. The three arguments come in any
  order, each at most once.
- A section holds exactly one declaration or one statement.
- The parser checks that a read is under `--- query` and a write is under
  `--- mutate`.
- A branch, commit, settings or `show` statement takes no `branch:` argument. A
  branch statement names its branches itself. No statement takes `from:` or
  `if_commit:`.
- `explain` is refused. Use `--- expect plan`.
- `nearest` takes a vector literal or a vector parameter. A string is refused,
  because it would need an embedding provider.
- A mutation declared `as commit` or `as unattached branch` is allowed, and so
  is `branch merge … as commit`.

The languages themselves are documented in the user guide:
[queries](../../docs/user/queries/index.md),
[mutations](../../docs/user/mutations/index.md) and
[branches](../../docs/user/branching/index.md).

### Parameters

`--- params` directly follows a query or mutation declaration. No other step
takes it, and a step has at most one.

```text
--- params
{"name": "alice", "age": 30}
```

- The body is one JSON object. The keys have no `$`.
- Values convert as they do for the server and the CLI. An omitted nullable
  parameter is null.
- `--- params generate: v1 seed: <u64>` takes a YAML recipe in place of the JSON
  ([generated parameters](README.md#generated-fixtures-and-loads)).
- A parameter error counts as the step's error, so `--- expect error:` can match
  it.

### Pins

`--- pin` directly follows a query declaration, or its `--- params`. No other
step takes it, and a step has at most one. It is the step's precondition on the
plan: the runner gives each line to the planner, which takes it in place of the
cost rule the line names, and the step fails when the plan did not take it.

```text
--- pin
access_path $e: id_lookup
```

A line is `<pass> $var[ $var]: <choice>`: a pass whose cost rule records its
decision, the bindings the decision is recorded for, and one of its choices.

| Line | Choices |
|---|---|
| `access_path $var: <choice>` | `hash_join`, `id_lookup` |
| `expand_mode $src $dst: <choice>` | `csr`, `indexed_scan` |
| `late_materialization $var: <choice>` | `early`, `late` |
| `anti_join_strategy $var: <choice>` | `correlated`, `key_set` |

- A section pins a decision once. A line that starts with `#` is skipped.
- A pin names a decision site of the step's plan: the scan of a traversal's
  destination (`access_path`), an expand over one named edge (`expand_mode`), a
  block that has a `key_set` form (`anti_join_strategy`), a binding whose
  return-only columns a root `limit` can defer (`late_materialization`). The site
  takes the pin whether or not its cost rule would have recorded a decision
  there. A pin that names no site of the plan is not taken, and the step fails
  with that pin and the decisions the plan records. In a statement that holds an
  edge alternation or a wildcard, which runs under `traversal_work_limit`, no
  expand is a site.
- A pinned decision has no record in the explain document, so a `decision` line
  of `--- expect plan` does not hold on it. The node lines show the choice, and a
  `ran` clause that the run took it where the node records a side: an expand that
  binds its edge and a block answered from the index's degree record none.
- The step expects rows. `--- expect error:` is refused: a run that fails leaves
  no plan to hold the pins to.
- An `expand_mode` line prepares the indexes as a `# traversal:` header does. It
  is refused under a header that forces a path.
- Inside a loop, a line's whole choice may be the loop variable:
  `access_path $e: ${path}`.

### Seams

A `--- seam` section arms one fault in the step after it. The step must be a
`--- mutate` or a `--- load`.

```yaml
--- seam
at: branch_merge.post_authority_capture
occurrence: 1
action: fail
scope: next_step
```

`subject` is the one optional field, and a store place requires it. Several
seams can precede one step if their `at` differs. A case holds at most 16.
Seams are refused inside a loop. [Seam placement](README.md#seam-placement)
lists the actions and which step each seam accepts.

### Concurrent blocks

```text
--- concurrent
w1: query add_bob() { insert Person { name: "bob" } }
w2 x2 on side: query add() { insert Person { name: "n${worker}" } }
--- expect
w1: ok
w2: ok
```

- A session is `<label>[ x<n>][ on <branch>]: <statement>`, starting at the
  first column.
- A block has at most four labels and at least two sessions in total.
- `--- concurrent scripted` ends with an `order:` line. The other two forms
  refuse one.
- The `--- expect` after a block has no mode. Its body has one line per label:
  `<label>: ok` or `<label>: error: <substring>`.
- A block is refused inside a loop.

[Concurrent block](README.md#concurrent-block) describes the statements a
session accepts, the `order:` script and how each target runs a block.
[Measured block](README.md#measured-block) describes `--- bench`.

### Settings

- A `--- mutate` step of only `set` and `reset` lines changes the case's session
  for every later step, also across `--- restart`. Its expectation is `ok`.
- `set` and `reset` lines above a declaration, a write statement, `load csv`,
  `show`, `branch diff`, `branch merge-base` or a dry run apply to that step
  only. Against a server, the lines above a declaration travel in the step's
  request. The lines above one of those three branch reads travel too, and the
  server runs the read without them.
- Above `branch list`, such lines are read and have no effect.
- `show <name>;` and `show all;` return rows with the `String` columns `name`,
  `value`, `default`, `source` and `scope`.
- A setting with `process` scope is refused in a `set` or `reset`.

[Session settings](../../docs/user/queries/settings.md) lists the settings.

## Expectations

Every step needs an expectation, except `--- restart` and `--- optimize`. A
failed restart or optimize fails the step by itself.

| Mode | Body | The step passes when |
|---|---|---|
| `--- expect ok` | empty | it succeeds |
| `--- expect affected: nodes=<N> edges=<M>` | empty | it succeeds with exactly these two counts |
| `--- expect outcome: <word>` | empty | the merge succeeds with `already_up_to_date`, `fast_forward` or `merged` |
| `--- expect error: <substring>` | empty | it fails, and the error text contains the substring |
| `--- expect unordered` | rows | it succeeds and returns these rows in any order |
| `--- expect ordered` | rows | it succeeds and returns these rows in this order |

An `ok` on a `branch merge` also passes when there was nothing to merge. Use
`outcome:` to state which merge happened.

Three sections can extend a step's expectation in this order.

| Section | Follows |
|---|---|
| `--- expect shape` | a rows expectation, directly |
| `--- expect plan` | the shape of a query declaration, or the successful expectation of a mutation, a `load csv` or a `branch merge`, directly |
| `--- reference skipped: <reason>` | the last expectation of a query declaration, directly |
| `--- expect requests` | any step outside a loop, except a concurrent block |

A `--- bind commit` section comes after the plan.

| Step | Modes it accepts | Added sections |
|---|---|---|
| Query declaration | `unordered`, `ordered`, `error:` | `shape` required with rows; `plan`, optional [reference skip](#reference-comparison) |
| `branch list` | `unordered`, `ordered`, `error:` | `shape` required with rows; its one line is `name: String` |
| `branch diff`, `branch merge-base`, `branch merge … dry run` | `unordered`, `ordered`, `error:` | `shape` refused |
| `show` | `unordered`, `ordered` | `shape` not needed |
| Mutation declaration | `ok`, `affected:`, `error:` | `plan` |
| `load csv` | `ok`, `error:` | `plan` after `ok` |
| `branch merge` | `ok`, `outcome:`, `error:` | `plan`, not after `error:` |
| `branch create`, `branch delete`, `commit publish`, `commit drop`, `--- load` | `ok`, `error:` | none |
| Settings step | `ok` | none |

### Errors

The substring is required. An expectation of "any error" is refused, because it
would also accept the wrong error. Choose a stable part of the message. Type
errors carry a code, so `--- expect error: T12` is precise.

### Rows

The body has one JSON object per line. The keys are the result's column names.
Blank lines are ignored. An empty body means that the result has no rows.

| Expression in `return` | Column name |
|---|---|
| `expr as $alias` | `alias` |
| `$p.name` | `p.name` |
| `$p` | `p` |
| `count($p)`, `sum($p.age)` | the name of the argument: `p`, `p.age` |
| `$score` from a ranking bound with `as $score` | `score` |
| a literal | `literal` |

Give any other expression an alias.

### Shape

`--- expect shape` states the result columns, one `<name>: <type>` line per
column in `return` order.

```text
--- expect shape
p: Person
p.age: I32?
total: I64
```

- The type is a `.pg` property type: `String`, `Bool`, `I32`, `I64`, `U32`,
  `U64`, `F32`, `F64`, `Date`, `DateTime`, `Vector(<n>)`, or a list such as
  `[I32]`.
- A bare node column takes the node type's name. Use `Company?` for a
  node that can be absent after an `optional` match.
- `?` allows null cells in the column. It does not require one. Without `?`, a
  null cell fails the step.
- An empty body is accepted by the parser as a target for
  [bless](#bless-mode).
- `enum(…)` is refused; write `String`. `Blob`, annotations, comments and `${`
  are refused too.

A row cannot show the type of a null cell, because its key is missing. The shape
is what pins that type.

### Plan

`--- expect plan` has one claim per line about the plan the step ran with. Facts
that no line mentions are not checked.
[Plan expectations](README.md#plan-expectations) explains each form.

A query step accepts these lines:

```text
scan <Type>[ as $var]: columns [a, b]
scan <Type>[ as $var]: not columns [a, b]
scan <Type>[ as $var]: filter reads [v.a]
scan <Type>[ as $var]: no filter
scan <Type>[ as $var]: access <id_lookup|sequential>
scan <Type>[ as $var]: access index_probe <column>[ <btree|bitmap|label_list|ngram>]
scan <Type>[ as $var]: ranked <nearest|bm25>[ fetch <n>][ nprobes <n>][ diagnostics present]
scan <Type>[ as $var]: runtime filter <column>
scan <Type>[ as $var]: no runtime filter
scan <Type>[ as $var]: sent <= <n>
scan <Type>[ as $var]: rows <n> <exact|at_most|estimate>
filter reads [a.x, b.y]
expand $src[ <Edge>] $dst: mode <csr|indexed_scan>[ ran <csr|indexed_scan>[, at <start|hop <n>|batch> from <n> rows]]
expand $src $dst: selection <named|alternation|wildcard> [<Edge> <out|in|both>, …]
expand $src <Edge> $dst: rows <n> <exact|at_most|estimate>
hash join $var[ ran <hash_join|id_lookup>[, refused under <n> bytes]]
anti join $var: <correlated|key_set>[ ran <sequential|id_lookup>[, from <n> keys]]
contains join $h.x contains $n.y
cross join $h.x contains $n.y
hydrate $var: columns [a, b]
sort tiebreak [$a.@id, $e.@type]
sort no tiebreak
no scan <Type> as $var
score $var: <bm25|distance>[ fallback <two_pass|none>][ ran <one_pass|two_pass>]
fuse $var: arms [nearest, bm25, distance, ordered, rrf][ per outer row]
aggregate <column>: <func>([distinct ]<Type>) <accumulator> <overflow> -> <Type>
block aggregate <gq>: <func>(<Type>) <accumulator> <overflow> -> <Type>
result columns [<name>: <Type>, …]
type <gq>: <Type>
cast <gq>: <Type> -> <Type>
no cast <gq>
decision <pass> $var[ $var]: <choice>[, from <n> rows <choice>]
pass <name>
not pass <name>
pipeline <n>: <Source>[ -> <Operator>]* => <sink>[ after <n>[, <m>]]
validation scope <exact_subset|invariants_only>
```

The join and runtime filter lines claim this:

| Line | Claim |
|---|---|
| `scan …: runtime filter <column>` | Every selected scan is marked with a runtime filter on that column |
| `scan …: no runtime filter` | No selected scan is marked with one |
| `contains join` | A `ContainsJoin` node pairs the two columns |
| `cross join` | A `CrossJoin` node holds the `contains` comparison as a filter |

The tail of a `ran` clause claims where the run took that side, and the number
it had counted there:

| Tail | Claim |
|---|---|
| `, at start from <n> rows` | The traversal counted a first frontier of `<n>` rows before the first hop, asked its cost rule, and started on the mode it ran |
| `, at hop <n> from <n> rows` | It switched to the CSR at the top of that hop, from a frontier of that many nodes |
| `, at batch from <n> rows` | A one-hop traversal switched to the CSR before walking an input batch, the first included, with that many input rows read |
| `, from <n> keys` | The block weighed that many distinct keys of its pattern and took the side it ran |
| `, refused under <n> bytes` | The join ran `id_lookup` because the query's memory pool of `<n>` bytes refused its build |

A tail follows `ran <side>` only, and `refused under` only `ran id_lookup`. It
fails on a node whose run made no such choice: a pinned traversal asks no rule.
A refused build's tail names the pool, since the bytes at which the pool
refused follow what else the query held at that instant. On a one-hop
traversal the rows of a tail are a batch's. Where another traversal of the
query builds the CSR while this one runs, the place and the rows of its tail
follow the schedule: claim such a tail under a DST environment.

A mutation, `load csv` or `branch merge` step accepts these lines:

```text
load route: <plan|pipeline>
load scan: partitions <n> fallback single_scan
load validate value <table> [a, b]
load validate unique <table> <key|unique> [a, b]: access <delta|probe|scan>
load validate edge_ri <edge> <from|to> <Node>: access <delta|probe|scan>
load validate edge_ri <edge> <from|to> <Node>: probe <swept|judged>
load validate cardinality <edge> <from|to> <Node>
load validate retained_edges <node> <edge> <from|to>: access <delta|probe|scan>
load validate source_cardinality <node> <edge>: access <delta|probe|scan>
load validate removal <table>: <scan|none>
load write: <overwrite fragments|insert strict_insert|replace upsert|upsert upsert>
load pipeline <n>: <Source>[ -> <Operator>]* => <sink>[ partitions <n>][ after <n>[, <m>]]
load executed: partitions <n> rows <m>
load executed <Node>: rows <m>
```

A `<table>`, `<node>` or `<edge>` is written `node:Person` or `edge:Knows`. A
`<Node>` is the bare type name. The two `load executed` lines can hold only on a
`load csv` step.

### Requests

`--- expect requests` limits the store requests of one step. Each line is
`<pattern> <= <N>` or `<pattern> = <N>`. A pattern is `total`, a request class,
or the start of a class followed by `*`. Each pattern appears once. See
[Request expectations](README.md#request-expectations).

### Reference comparison

The direct engine compares read results and refusals with the core reference
interpreter. To opt out, put `--- reference skipped: <reason>` immediately
after the query's shape, plan or expected error. Give a nonempty reason and
leave the body empty. The runner rejects a skip on a query that fails before
comparison. See [Reference comparison](README.md#reference-comparison).

## Commit bindings

`--- bind commit $<name>` gives a name to the commit a write produced.

- The section is empty. It follows the expectation of a mutation, a `load csv`,
  a `branch merge` or a `commit publish` that is expected to succeed.
- The name is `$` and then `[a-z][a-z0-9_]*`. Each name is bound once, outside
  loops, before its first use. It stays bound across `--- restart`.
- The step fails if the write produced no commit.

A bound name is used in these places:

| Place | Spelling |
|---|---|
| Read at that commit | `--- query snapshot: $name` |
| Head a mutation requires | `--- mutate if_commit: $name` |
| Commit statements | `commit publish "${name}"`, `commit drop "${name}"` |
| Start of a branch | `branch create b from commit "${name}"` |
| Base of an unattached branch | `query q() as unattached branch on "${name}" { … }` |
| A side of a branch read | `branch diff "${name}" to main` |
| JSON parameters | `{"base": "${name}"}` |
| Expected rows of a branch read | `{"merge_base_commit_id": "${name}"}` |

Inside a statement, the name must be the whole quoted value.

## Loops

```text
--- foreach $who bob carol

--- mutate
query insert_person($name: String) {
    insert Person { name: $name, age: 40 }
}

--- params
{"name": "${who}"}

--- expect affected: nodes=1 edges=0

--- endloop
```

| Header | Values |
|---|---|
| `--- loop $i <start> <end>` | The integers from `start` up to, not including, `end`. At most 10000 |
| `--- foreach $x <v1> [<v2> …]` | The listed words, each from `[A-Za-z0-9_.-]` |
| `--- endloop` | Closes the loop |

- The variable is `$` and then `[a-z][a-z0-9_]*`.
- An empty range, an empty list and a loop without steps are refused.
- Loops do not nest. A loop cannot hold `--- bind`, `--- seam`,
  `--- concurrent` or `--- expect requests`.
- A step in a loop keeps one number for all values. A failure also names the
  value: `step 1 (mutate, $who=carol)`.

## Substitution

`${…}` is replaced as plain text. There is no escape for a literal `${`.

| Marker | Where it is allowed |
|---|---|
| `${var}`, the loop variable | JSON parameters, expected rows and the choice of a `--- pin` line inside that loop |
| `${name}`, a bound commit | The places in [Commit bindings](#commit-bindings) |
| `${branch}` | The recipe of `--- branches`: the name of each branch |
| `${worker}` | A session line of a concurrent block: the worker's index. Not inside a load recipe |
| `${NAME}`, the name a `--- bench` section sweeps | Anywhere outside that section |

Anywhere else, `${` is refused. That includes query text, seed rows, section
headers and shape or plan lines. A `# notes:` line can contain it.

A value reaches a query through its parameters, never through the query text.

## How a step is checked

A query declaration that expects rows is checked in this order. The first
failure ends the case.

1. The plan took every line of the step's `--- pin`.
2. The forced traversal path ran, if the header sets one.
3. The query succeeded.
4. `--- expect plan`.
5. `--- expect shape`: the number of columns, then the name, type and null cells
   of each.
6. The rows.
7. The [reference comparison](#reference-comparison) on the direct engine, unless skipped.
8. `--- expect requests`.

The pins are checked on the plan of a query that ran: a step whose query fails
reports that failure, whatever its pins.

Before the rows, the runner also checks that the compiler, the plan and the
result agree on the name, type and null cells of every column. The case writes
nothing for this.

### How values compare

Both sides are normalized first, at every depth. Then they must be equal.

| Value | Rule |
|---|---|
| Integer | Exact, over the signed and unsigned 64-bit range |
| Any other number | Rounded to 12 decimal places, trailing zeros removed. So `2` equals `2.0`, and `-0.0` equals `0` |
| String, boolean | Exact |
| List | Item by item, in order |
| Object | Key by key; the order of keys does not matter |
| Null cell | Its key is missing from the row. Leave the key out of the expected row too. An explicit `null` there does not match |
| Null inside a list | `null` |

[JSON result spelling](../../docs/user/queries/index.md#json-result-spelling)
gives the text form of dates and floats.

### Row order

`unordered` ignores order and counts duplicates: two equal rows expected means
two equal rows returned.

`ordered` compares row by row. For a query declaration it is refused when:

- the query has no `order` clause;
- a ranked `return distinct` orders only by the score or distance;
- the `return` list has an aggregate, unless the query reads a ranking and
  orders the groups by a key besides the score or distance.

Use explicit keys that order the output rows uniquely. If a tie depends on
a generated identity, it can differ between runs. Give the type a key or
supply IDs in the seed. See [ordering](../../docs/user/queries/index.md).

## How a case runs

When the case supplies a schema and seed, the engine runs the following
sequence for each environment and each DST seed.

1. Create a graph with the schema.
2. Load the seed.
3. Build the indexes on `main`, if the header has `# traversal:`, a `--- pin`
   has an `expand_mode` line, or a query uses `match_terms`,
   `nearest`, `bm25` or `rrf`. Otherwise the case runs without indexes.
4. Create the `--- branches`.
5. Claim `main`, if the header has `# writer: held`.
6. Run the steps.

With `--store` and no fixture, the runner opens the supplied graph and goes
straight to the steps. With `--store` and a fixture, steps 1 to 4 run once, when
the fixture store has no base for the fixture; every run then opens that base and
starts at step 6. With `--server`, it checks the schema, loads the seed and creates the
declared branches if the case supplies a fixture, then runs the steps.

The case has one session, and it lasts through every step. The runner does not
retry a step. The one exception is a session in a concurrent block, which it
runs again after a write conflict.

On `omnigraph-engine` with a fixture, a free-running concurrent block makes the
runner repeat the whole case, each time on a fresh graph (a new clone, on a
fixture store) and with another order of sessions.

[Run and reproduce](README.md#run-and-reproduce) covers the commands, reports,
replay, `--measure` and `--trace`.

## Bless mode

`OMNIGRAPH_GQ_BLESS=1` rewrites a failing expectation in the file. It changes
only two things:

- the rows under `unordered` or `ordered`;
- the lines under `shape`. A column gets `?` only if it holds a null.

The run still fails. Run again to confirm, and read the diff: bless writes what
the engine returned, right or wrong. It rewrites one section per run, because a
case stops at its first failure.

Bless does not rewrite:

- error text, counts, outcomes, plan lines or request lines;
- a step that failed where rows were expected, or the reverse;
- a shape on which the engine and the compiler disagree, or with a type that has
  no `.pg` spelling;
- a case that contains a loop.

It is refused for a server run, and for a case whose environments are anything
but one `omnigraph-engine`. Declared `omnigraph-server` environments do not
count. A blessed row of a branch read holds the commit ids of that run, so put
the `${name}` back by hand.

## Errors and limits

The parser reports every format error it finds, each with a line, a code and a
fix. `--grammar` lists the codes, and `--explain <code>` shows one with a broken
example. The examples are the files in
`crates/omnigraph-gqt-core/tests/invalid/`.

`--check` does not read the JSON of seed rows, parameters or expected rows. A
mistake there shows when the case runs.

| Limit | Value |
|---|---|
| `timeout_ms` | 1 to 600000; at most 10000 under `cases/` |
| Environments | 1 to 16 |
| Seeds of one environment | 1 to 64 |
| Iterations of `--- loop` | 10000 |
| Seams in a case | 16 |
| Seam `occurrence` | 1 to 1000000 |
| Labels in a concurrent block | 4 |
| Workers under one label | 8; `omnigraph-bench` sets its own limit for a measured block |
| Branches in `--- branches` | 10000 |
| Generated rows | [Generated fixtures](README.md#generated-fixtures-and-loads) |

`--version` reports [format 2](README.md#updating-cases-to-format-2).
`crates/omnigraph-gqt-core/tests/grammar/v2.txt` pins the output of `--grammar`.
A change that breaks existing cases gets a new version.

## A longer example

This is
[`cases/branch_create_at_a_commit.gqt`](cases/branch_create_at_a_commit.gqt)
with one of its environments.

```text
# issue: none
# notes: A branch that starts at a past commit reads that commit's rows and merges back.

--- runner
timeout_ms: 10000
environments:
  - target: omnigraph-engine
    storage: local-filesystem

--- schema
node Person {
    name: String @key
    age: I32
}

--- seed
{"type":"Person","data":{"name":"alice","age":30}}
{"type":"Person","data":{"name":"bob","age":40}}

--- mutate
query insert_carol() {
    insert Person { name: "carol", age: 22 }
}

--- expect affected: nodes=1 edges=0

--- bind commit $carol

--- mutate
query age_alice() {
    match { $p: Person, $p.name = "alice" }
    update $p set { age: 31 }
}

--- expect affected: nodes=1 edges=0

--- mutate
query remove_bob() {
    match { $p: Person, $p.name = "bob" }
    delete $p
}

--- expect affected: nodes=1 edges=0

--- bind commit $no_bob

--- mutate
branch create fix from commit "${carol}"

--- expect ok

--- query branch: fix
query people() {
    match { $p: Person }
    return { $p.name, $p.age }
}

--- expect unordered
{"p.name": "alice", "p.age": 30}
{"p.name": "bob", "p.age": 40}
{"p.name": "carol", "p.age": 22}

--- expect shape
p.name: String
p.age: I32

--- mutate branch: fix
query insert_dave() {
    insert Person { name: "dave", age: 50 }
}

--- expect affected: nodes=1 edges=0

--- bind commit $dave

--- query
branch merge-base fix

--- expect ordered
{"source": "fix", "target": "main", "source_commit_id": "${dave}", "target_commit_id": "${no_bob}", "merge_base_commit_id": "${carol}"}

--- mutate
branch merge fix into main

--- expect outcome: merged

--- query
query people() {
    match { $p: Person }
    return { $p.name, $p.age }
}

--- expect unordered
{"p.name": "alice", "p.age": 31}
{"p.name": "carol", "p.age": 22}
{"p.name": "dave", "p.age": 50}

--- expect shape
p.name: String
p.age: I32

--- query
branch list

--- expect unordered
{"name": "fix"}
{"name": "main"}

--- expect shape
name: String
```

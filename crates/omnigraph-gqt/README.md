# omnigraph-gqt

GQ describes operations; GQT describes the scenario and expectations; DST
controls execution. This private test package is not shipped in release builds.
Every `.gqt` file under `cases/`, including subdirectories, is one test
in the complete corpus. Test names retain the path relative to `cases/`.
Shared cases live directly under `cases/`, plan assertions under
`cases/planner/` and catalogue reads under `cases/catalogue/`. These
directories organize the corpus; discovery selects nothing by directory.
A compiler refusal on its own is no case: every code's refusals, their
printed fixes and repairs are rows of one table, the refusal law
(`tests/integration/law_refusals.rs`).
The reference for the file format is [FORMAT.md](FORMAT.md).

## GQ 2 cases

`gq-2/` holds GQ 2 text written after the break, a repro of a
respelling defect, never run by the corpus: each case is the GQ 2 side of
the case of the same path under `cases/`, its hand rewrite, which the
Cross-Version Comparison and the lint-fix GQ 2 proof pair with it
([test ownership](../../docs/dev/test-ownership.md#cross-version-comparison)).

## Slow cases

A case too slow for the complete corpus lives under `cases_slow/`, beside
`cases/`, with the same subdirectories. The author decides: nothing measures a
case and moves it. Put a case there when it needs seconds of engine work on
its own, because the complete corpus runs four cases at once on the CI runner
and each has ten seconds of wall time. `cargo test` never runs `cases_slow/`;
the `GQT slow nightly` workflow runs it on main once a night, one case at a
time, and a case there may declare `timeout_ms` above 10000. Run it locally
with the binary:

```bash
cargo run --bin omnigraph-gqt -- cases_slow
```

A slow case is not a pull request's regression test: the fix regression gate
counts only cases under `cases/`.

## Explicit execution

Every case starts with its issue header and a required runner section.
Schema and seed sections are optional together; without them, embedded execution
requires `--store <URI>` and served execution uses the selected server graph
without schema validation or seed loading. A case may have zero steps, including
a dataset containing only schema and seed. Configuration has no default target,
storage, seed or timeout:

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

With schema and seed, the complete scenario executes against a fresh graph
for each environment. These two target/storage combinations are implemented,
and two more: `omnigraph-engine-dst` with `storage: s3-compatible` or
`storage: google-cloud-storage` runs the case on a simulated bucket, an
in-memory store the engine reaches at an `s3://` or `gs://` root through the
paths a real bucket takes (the control adapter's client and Lance's store of
that scheme), with no endpoint and no network. The simulated GCS bucket
conditions writes on the object generation and refuses a write conditioned on
its ETag, as Google Cloud Storage does. `--store` is refused there, since the
bucket starts empty. A cross-section of the corpus declares both buckets beside
its other environments, one seed each: branch create, delete and merge,
proposals and snapshots, Blob writes, index builds and the fault seams around
them (`grep -l 'storage: google-cloud-storage' cases/`). Declare them on a case
whose storage path no enrolled case already takes, not on every case: each
adds two DST runs. No GQT statement runs `cleanup` or reads the change feed,
so neither runs on a simulated bucket here.
With `--store`, direct engine execution opens an existing `file://`, `s3://`,
`az://` or `gs://` root matching the declared `local-filesystem`,
`s3-compatible`, `azure-blob-storage` or `google-cloud-storage` backend. It skips initialization, seed loading and
automatic index building; ordinary steps may change the supplied store, and
seams and concurrent blocks are refused there. An `omnigraph-engine-dst`
environment takes `--store` with a `file://` root instead: the in-memory
environment reads through to the root below the measure ledger and the seams
(both the Lance store and the engine's control adapter), so a read of an
object the root holds is one counted request and nothing is copied; the graph
is opened there, and the case's steps, seams and concurrent blocks run on that
view. Every write of the run stays in memory, and a delete masks the root's
object for the rest of the run: the root is never written, since the store
that reads it has no write path. A symlink anywhere under the root refuses
the run by name, so nothing outside the root is ever read; a foreign file
(a stray dotfile, say) is ignored. Each run of the replay pair starts from the
root again, and the report's observations name the root; a saved report of
such a run still does not replay, since the root is not frozen by the report.
`--store` refuses server targets everywhere. For a case with schema and seed it
names a fixture store, described below.
Direct-engine memory storage and cloud fixture initialization fail admission
explicitly.

`--base <URI>` beside `--store` opens the store root as a shallow clone of the
graph at the base with `Omnigraph::open_clone`
([Graph shallow clone](../../docs/adr/2026-11-10-graph-shallow-clone.md)). The
root starts empty, or as the clone an earlier run left there, every read of an
object it does not hold falls through to the base, every write and every
delete marker lands under the root, and the base is never written. Both are
roots of one backend, `file://` directories or `s3://` prefixes of one
endpoint. The root is the caller's to get right: a root that holds another
graph, or a clone root built over another base, goes undetected and answers
from what it holds. It is admitted on the
direct engine only: `--base` without `--store`,
beside `--server`, or with a DST environment selected is refused. A
`--- restart` reopens the root over the same base. The cases under
`tests/fixtures/runner/clone/` exercise both options over a base that holds
a branch beside `main` (the first case,
run with `--store` alone, gives it that branch): a clone reads the branch,
deletes it, and after a restart still lacks it, while the base and a second
clone keep it; `runner_dispatch` runs them over a local base and, with
`OMNIGRAPH_S3_TEST_BUCKET`, against a bucket.

For a case with schema and seed, `--store <dir>` or
`--store s3://bucket/prefix` names a fixture store, which keeps the graph the
case declares. The first run builds that graph once, as a frozen base; every
later run opens the base and seeds nothing. The store is the benchmark's
([benchmarks](../../benchmarks/README.md)), with its layout, key, lease,
manifest and checks: a base lies at `bases/format-<n>/<key>/root/`, its
`base-manifest.json` beside it. The key covers the schema, the seed, the
branches, whether the graph is indexed, the catalog it is born on, the storage
format and the location, and nothing else of the case, so an edited
expectation finds the same base and two cases with one fixture share it. The
run prints `GQT base: built <root> key=<key>`, or `found` in place of `built`,
and the report keeps the same facts under `fixture_base`. The printed root is
a graph, which a case without schema and seed opens with `--store`.

A fixture store is a directory path or an `s3://` prefix, never a `file://`
URI, and a location that is itself a graph is refused. An S3 store needs a
declared `s3-compatible` environment of the direct engine.
`--bases <dir | s3://bucket/prefix>`, repeatable, names other locations to
find a base in, in order; one that is in none of them is built in the last.
The store and the locations are all directories or all S3 prefixes.
`--no-build` refuses a base that no location holds (`dataset_store_miss`).
Both options need `--store` and a case with schema and seed, and `--base` is
refused for such a case.

On the direct engine each pass of the case runs on an empty clone root under
`clones/` in the store, opened over the base as `--base` opens one. The run
deletes its clone roots whether it passed or failed, unless a worker could not
be stopped, then checks that the base's objects are unchanged. Under
`omnigraph-engine-dst` every execution reads the base through, as it reads a
`--store` root, and takes no clone; that check is skipped there, since the
store that reads the base has no write path. A DST environment takes a local
store only. Such a run does not replay.

A worker of its own finds or builds the base, for at most an hour and outside
the case's `timeout_ms`. Finding one reads every object of a local base (an S3
base is listed) and digests the graph's content, once per case. A base that
another run is building is waited for up to the case's `timeout_ms` and then
refused (`dataset_store_busy`). A build that fails leaves its lease,
`building.json`, and the message names it: delete the entry before building
again. The base's manifest is limited to 4 MiB and lists every object of the
graph, so a fixture of several thousand commits can exceed it. That is known
only after the build; the run then refuses the case, names both sizes and
deletes what it built.

Refused before anything is built: `# writer: held`, a node type without
`@key`, a node type with a composite index, a fixture above the benchmark's
source limits (512 KiB of text, 256 KiB as a plan), and an S3 store under
`OMNIGRAPH_GQ_SECOND_PUBLISHER=graph_log`. `--- expect requests` counts from a
handle that has just opened the base, not from the one that seeded, so a case
meant to count alike both ways starts with `--- restart`.

With `--server <URL> --graph <ID>` (plus `--token <TOKEN>` on a
token-protected deployment), the declared `omnigraph-server` environments run
against that server and nothing else is selected: each step travels to the
route that already serves it (`--- query` and `branch list`/`show` to
`POST /query`, `--- mutate` and the branch statements to `POST /mutate`,
`--- load` and the seed to `POST /load`) and is judged from the answer the way
the in-process path judges the engine. The server's graph must already carry
the case's schema (`GET /schema` is compared; a cluster-backed graph refuses a
remote schema apply), and the seed loads through `/load`, so the graph should
be fresh. Without `--server`, an `omnigraph-server` environment is planned
but not selected (the report says `partial`); the corpus therefore runs
in-process as before, and the served conformance test in
`crates/omnigraph-gqt-served/tests/gqt_served_conformance.rs` runs every case
that declares the target against an in-process server and requires a green
in-process verdict and the same served verdict; `gqt_served_count.rs` totals
the served and skipped cases and refuses an empty served set. A declared
`omnigraph-server-dst` environment is refused at admission on every run: no
runner implements it. The declared `storage` is recorded, not checked: no
route reports the server's backend. Refused before any request, by the
capability tables `omnigraph-gqt --grammar` prints (each route offers a set of
capabilities, each section, pin and flag needs one; the server offers none
beyond the statements it serves): `--- restart`, `--- apply schema`,
`--- concurrent`, seam directives, settings steps and settings prefixes on a
control or `show` step, `--- expect plan`, `--- expect requests`, `--- pin`, the
`# traversal:` pin, the `# writer:` pin, and queries that need indices (`match_terms`, `bm25`,
`nearest`, `rrf`). The `--- expect shape` section is not judged under a
server target: it holds the executor's Arrow schema against the compiler's,
which no wire answer carries, and no step is compared with the reference
interpreter, a property of the direct target. `--server` is exclusive with
`--store`, and a served run never blesses. `--server` selects exactly one `omnigraph-server`
environment (`--storage` picks when several are declared), since every pass
would share the one graph. Parameters travel as the case spells them, or as
its recipe generates them, and the server judges them, so a parameter error is
the server's text. A served report
carries no bearer token and does not replay: the server's state is not frozen
in it, as an external `--store`'s is not.

External workers inherit only the selected backend's storage configuration:
`AWS_*` for S3; `AZURE_*`, Azurite and managed-identity endpoint variables,
Azure HTTP allowances and object-store retry settings for Azure. These values
are not written to reports. The engine's existing backend admission rules
still apply. Keep external queries outside `cases/`: corpus execution has no
store argument and refuses a file without schema and seed.

A `--- query` or `--- mutate` section runs its last declaration. The
declarations before it, all reads, are the declared reads it calls, which
resolve in the same source unit; a mutation declaration before the last
refuses the case.

One engine instance survives ordinary steps and expected errors. Only
`--- restart` drops the engine and reopens the same storage. A case owns one
session ([Session settings](../../docs/user/queries/settings.md)) for
its lifetime: a `--- mutate` step of only `set` and
`reset` lines expects `ok` and changes that session for the steps that follow,
across a restart; a `set` prefix before any other body applies to that step
only; `show <name>` and `show all` are `--- query` rows steps with the five
`String` columns `name`, `value`, `default`, `source`, `scope` in definition
order, and that shape is derived, so a `show` step writes no `--- expect shape`
section; a `process` setting in a case body refuses the case at parse time. GQ operations
and GQT rows, shape, affected counts, errors and loop semantics are shared by
both paths. Unordered row comparison preserves duplicate counts.

An `expect error: <needle>` holds when the step fails and its error contains
the needle; a compiler diagnostic renders with its code, `parse error: Q024: …`
as `type error: T7: …` and `plan error: P002: …` do, so a case can name the
code it expects. A compile that refuses a source for several independent
reasons renders its first refusal; the needle matches that one, and the
others ride the diagnostic's `further` list. Every expect-error step the
compiler refuses is also held to fix convergence by the refusal law
(`tests/integration/law_refusals.rs`): applying every machine-applicable
suggestion of one pass at once shrinks the refusals and reaches a fixed point
within three passes, and a step whose refusal prints such a fix is listed
there with the text its fixes are meant to write, which the repair must
equal. A `--- query` or `--- mutate` section the compiler refuses at
parse is a step only under `expect error:` (any other expectation refuses the
case with the parse error); it runs through the engine's door like any query
and fails there with the same refusal.

`--- apply schema` applies its body, the whole desired `.pg` schema, to the
graph as `omnigraph schema apply` does, through the same session, and must
succeed; it takes no expect section. Schema apply needs a graph with only
`main`, so a case deletes its branches before the step. With `--- bind
commit` and `--- query snapshot:`, it is how a case reads a commit made under
an earlier schema. The served and per-step process paths refuse it by name,
so a case that holds one declares no `omnigraph-server` environment.

`--- optimize` runs the engine's optimize on `main`, the run `omnigraph
optimize` makes: compaction, the catch-up of the declared indexes, the
adjacency artifact under `__graph_index/`. The header is bare and the step
carries no `--- expect`: a failed run fails the step with the engine's error,
and what the run changed is pinned by the steps after it (a hop that plans
`indexed_scan` again once the edge BTREE a write left uncovered is caught up,
`cases/optimize_catches_up_the_edge_index_and_changes_no_answer.gqt`); an
optimized store answers every query as before. The run publishes one
maintenance commit on `main` when it compacts a table or catches an index up,
so `main`'s head moves: a branch created before the step merges back as
`merged`, never as `fast_forward`
(`cases/optimize_advances_main_so_a_branch_merge_is_three_way.gqt`). The
engine stays open across the step, and its report (the commit published, each
table's outcome, the artifact's refresh) is the step's `optimize` record. Against a server the
step submits the recorded operation (`POST /graphs/{id}/operations/optimize`
under the run's token) and reads its record every 500 ms until it is
terminal, as the CLI's default wait does; `succeeded` passes the step and any
other terminal state fails it with the record's reason. That door needs the
server's operation routes, an applied cluster and an actor with `maintain`,
which the corpus conformance server has not, so a corpus case with the step
declares the engine target only and the served step is proven on a
cluster-backed server by
`crates/omnigraph-gqt-served/tests/gqt_served_optimize.rs`. A benchmark
fixture recipe may end in the step: the optimized store is then a fixture of
its own ([benchmarks](../../benchmarks/README.md)).

A write's commit id can be bound for the rest of the case
([Unpublished graph commits](../../docs/adr/2026-10-10-unpublished-graph-commits.md)).
`--- bind commit $name`, an empty section directly after the
`--- expect` of a mutation declaration, a `branch merge` or a `commit publish`
expected to succeed, binds the receipt's commit id to `$name`
(`$[a-z][a-z0-9_]*`); a write that published no commit fails the step. A
`--- query snapshot: $name` header reads at that commit instead of a branch,
and a commit statement whose whole quoted operand is the name,
`commit publish "${name}"` or `commit drop "${name}"`, is dispatched with the
bound id, as is a `branch create <branch> from commit "${name}"` whose
commit is the whole quoted operand; these are the places `${` may appear in a statement
body, and the engine receives an ordinary literal. A mutation declaration
`as unattached branch on "${name}"`
([Unattached graph branches](../../docs/adr/2026-10-11-unattached-graph-branches.md)) is
substituted the same way, and a `--- params` body may spell a bound name,
`{"base": "${name}"}`, beside the loop variable; a `--- mutate` header without
`branch:` sends no request branch on the served path, so a child write
inherits its base's recorded target. A name is bound once, before every use,
outside a loop, and survives `--- restart`; the served path binds from the
`ChangeOutput.commit` the route answered and sends `snapshot` on the read.

A `--- mutate` header that holds a mutation declaration takes two more
arguments beside `branch:`, in any order. `from: <base>` names the branch a missing `branch:` is created from before
the mutation runs on it. `if_commit: $name` names a bound commit as the head
the write requires: the head of `branch:` when that branch exists, and the
head of `from:` when it does not. The engine targets call the entry point
that takes a base when the header names one; the served target sends `from`
in the body and takes the conditional route when the header names a head. A
statement, a `load csv` and a settings step take neither argument.

A `--- query` step may hold a [branch control read](https://github.com/ModernRelay/omnigraph/blob/5b7ab1c27e0203f6ee9323bb61b7efa25c3a5c92/docs/rfcs/0030-cdc-time-travel.md#L787-L807)
from ADR 0030. The supported forms are
`branch diff <source> [into <target>]`, `branch diff <from> to <to>`,
`branch merge-base <source> [into <target>]` or
`branch merge <source> [into <target>] dry run`. It takes `unordered`,
`ordered` or `error:`; its rows are the statement's answer, compared as JSON
whatever their key order, and it carries no shape section, since its columns
are the statement's. A side spelled `"${name}"` runs with the commit
`--- bind commit $name` captured, and `${name}` in an expected row stands for
the same id. The engine and DST paths call `Session::branch_read`; the served
path sends the statement to `POST /query`.

The configuration accepts 1–16 distinct environment parameter sets,
1–600000 milliseconds, and 1–64 distinct unsigned 64-bit seeds per DST
environment. The required corpus refuses budgets above 10000 milliseconds;
longer standalone reproductions must be selected deliberately. Unknown, duplicate, missing and inapplicable YAML fields are
refused, as are aliases, anchors, merge keys and tags. The same admission
serves `--- seam` directives and generated recipes, and its errors name the
section (runner configuration, seam directive, generated recipe). Mapping
keys must be strings: a plain `true`, `1` or `~` key is refused rather than
silently merged with its quoted twin. A YAML section body is the file text up
to the next header with every line newline-terminated, so a block scalar that
ends a body keeps the final line break the file shows. Each DST seed runs twice
in fresh worker processes; completed assertion failures also replay and later
seeds still run within the file budget. The two executions of a seed start
together when a worker slot is free (`--jobs`, Run and reproduce), and the
report keeps the order of one after the other. Matching replay of a failing graph
assertion remains a failure unless it meets the explicit known-failure contract below.

## CSV fixtures and the load statement

A `--- mutate` step may hold one `load csv` statement
([CSV loading](../../docs/user/mutations/index.md#csv-loading)); its
`branch:` argument is the statement's target, as for a mutation declaration,
and its `--- expect` takes the control-write forms (`ok`, `error: <needle>`).
`--- bind commit $name` after it binds the load's commit. The source is a
URI the engine reads under the case's external Blob policy, or the bare name
of a `--- csv <name>` section: that section's body is the file's text, the
runner writes every such section into a fresh directory before the store
opens, rewrites the statement's source to the file's `file://` URI, and
installs one `embedded_only` base over that directory on the case's handles,
across a `--- restart` too, so the statement is authorized by the rule any
source meets. A bare name without its section refuses the case. A served
environment refuses fixture sections and bare source names at admission,
before starting a worker or making any server request. A `load csv` step
there names an absolute
URI the server may read, and the `omnigraph-engine` environment is the one
that runs section-backed loads. The step is reported as a `load` kind.

```text
--- csv person.csv
id|firstName
2|bob

--- mutate branch: work
load csv "person.csv" into node:Person mode insert delimiter "|" header

--- expect ok
```

A `--- expect plan` section directly after a `load csv` step's `--- expect ok`
pins the load's planner document and executed report, read from the load's
receipt ([explaining a load statement](../../docs/user/queries/explain-load.md)).
The same section after a mutate step's `--- expect ok|affected` or a
`branch merge` step's expect pins the write's `Validate` nodes, one planner
document per table the write validated, read from the mutation's or the
merge's receipt; a fact holds when any of those documents holds it, and the
`executed` forms have no document to hold them.
Each line is one fact; a fact the section does not mention is unchecked, as
for a query plan. The forms: `load route: <plan|pipeline>` (the document's
`engine` or `executor` route); `load scan: partitions <n> fallback
single_scan`; `load validate value <table> [a, b]`; `load validate unique
<table> <key|unique> [a, b]: access <delta|probe|scan>`; `load validate
edge_ri <edge> <from|to> <Node>: access <delta|probe|scan>`; `load validate
cardinality <edge> <from|to> <Node>`; `load validate retained_edges <node>
<edge> <from|to>: access <delta|probe|scan>`; `load validate source_cardinality
<node> <edge>: access <delta|probe|scan>`; `load write: <overwrite fragments|insert strict_insert|
upsert upsert|replace upsert>`; `load executed: partitions <n> rows <m>`. The validate lines
are the one `Validate` node's checks. Tables are qualified (`node:Person`, `edge:Knows`);
an endpoint's referenced type is bare. A served environment refuses the
section at admission, since the wire answer carries no plan.

```text
--- expect plan
load route: plan
load validate edge_ri edge:Knows from Person: access scan
load write: overwrite fragments
load executed: partitions 1 rows 2400
```

## Generated fixtures and loads

An ordinary `--- seed` contains JSONL and loads with overwrite semantics.
`--- seed generate: v1 seed: <u64>` contains a strict YAML recipe, appending
one table batch per commit in recipe order. Later steps reuse that recipe:

```yaml
--- load generate: v1 seed: 42 mode: replace branch: work
tables:
  - kind: node
    name: Person
    rows: 3
    commits: 2
    start: 0
    columns:
      name: {kind: key, prefix: person-, width: 3}
      score: {kind: ordinal, start: -1, step: -1}
      bucket: {kind: modulo, modulus: 2}
      payload: {kind: repeat, text: x, count: 64}
      embedding: {kind: vector, dimensions: 3}
--- expect ok
```

The schema declares the types and keys. A load requires `mode: insert`,
`mode: upsert` or `mode: replace` (`append` and `merge` are refused with
`insert` and `replace` as their fixes); `branch:` defaults to `main` and must already exist. Its expect
is `ok` or `error: <substring>`, with no params, affected-count, row or shape
section. Table batches publish independently; a later failure does not undo
earlier batches. A node batch therefore carries no edges, and a node type that
is the source of an edge type with a non-zero `@card` minimum refuses it. A load in a loop repeats its unchanged recipe. Interpolation
in generator bodies and headers is refused. Seed headers require an explicit
unsigned 64-bit seed and `generate: v1`; load headers additionally require a
mode. A load requires at least one nonempty batch; empty recipes are admitted
only as seeds. Unknown, repeated or inapplicable arguments are refused.

A third fixture section may follow the seed. `--- branches generate: v1
seed: <u64> count: <n> prefix: <name> [from: <branch>]` declares `count`
branches named `<prefix>0` to `<prefix><count-1>`, forked from `from`
(default `main`) after the seed has loaded and, under a `# traversal:` pin,
after its indexes are built, each then loaded with the
section's recipe in append mode, `${branch}` in the recipe bound to that
branch's name; an empty body forks bare branches, and a recipe that loads
nothing is refused as a load's is. `${branch}` is replaced as text before
the recipe is read as YAML, so inside a flow mapping it is quoted as the
YAML needs. It is state the case
declares, built before step 1 on every route, so no step, label, report
row, measure row or DST observation names it; a failure is a setup failure
as a seed's is. `count` is in `1..=10000`, the loop's cap. `${branch}` is
the only marker the body admits, and the recipe is validated once with the
longest name substituted; a `${` in the header is refused as on any section
header. The section is refused before `--- seed`, after any step, and twice:

```yaml
--- branches generate: v1 seed: 0 count: 64 prefix: w from: main
tables:
  - kind: node
    name: Chunk
    rows: 4
    commits: 1
    columns:
      slug: {kind: key, prefix: ${branch}-, width: 3}
      n: {kind: ordinal, start: 0, step: 1}
```

Each table requires `kind: node|edge`, `name`, `rows`, `commits` and `columns`.
`start` defaults to zero; row `i` has ordinal `start + i`. Optional `wrap`
reduces that ordinal modulo a positive bound, allowing reversible updates to
existing keys. An edge also requires `from` and `to`. Optional `id` supplies
an explicit identity; omitting it lets the loader derive a declared key.
Envelope `id`, `from` and `to` generators must produce strings. Node recipes
cannot supply endpoints. All these generators emit ordinary loader JSONL:

| Column kind | Required fields | Value at ordinal `i` |
| --- | --- | --- |
| `literal` | `value` | The JSON value, including null |
| `repeat` | `text`, `count` | `text` repeated `count` times |
| `ordinal` | `start`, `step` | Signed 64-bit `start + step * i` |
| `key` | `prefix`, `width` | Prefix plus a decimal ordinal, padded to at least `width` digits; optional positive `modulo` first reduces `i` |
| `modulo` | `modulus` | `i % modulus`, with positive modulus |
| `ranges` | `ranges`, `fallback` | First `{end, value}` with `i < end`, otherwise fallback; ends strictly increase |
| `vector` | `dimensions` | Deterministic components in `[0, 1)`, exactly representable as `f32` |
| `endpoint` | `prefix`, `width`, `population`, `distribution` | A padded key selected from `0..population` |
| `blob` | `byte`, `length` | The `base64:` input text of a managed Blob holding `length` copies of `byte` (0–255) |

Endpoint distribution is `{kind: ordinal}`, `{kind: uniform}`, or
`{kind: zipf, exponent: 1.25}`. Ordinal selects `i % population`. Uniform
uses rejection sampling. Zipf assigns rank `r = 1..population` weight
`r^-exponent`. Explicit table order loads nodes before their dependent edges.

For nonempty tables, `commits` is in `1..=rows`. Without `batch_rows`, rows
split evenly across exactly that many calls, assigning remainder rows to the
earliest calls. Optional `batch_rows` fixes chunk size and must produce exactly
`commits` nonempty calls; the final chunk may be shorter. Zero rows require
zero commits; an explicit `batch_rows` must still be in `1..=4096`. The recipe admits at most 256 tables, 256 columns per table,
10 million total rows, 100000 total commits and a conservative 4 GiB JSON
size bound. Each batch has at most 4096 rows and a conservative 16 MiB byte
bound. Vectors have 1–4096 dimensions, key widths at most 128 and ranges at
most 256 entries. Zipf requires a finite exponent in `(0, 16]`, population
at most one million and at most eight million CDF entries across the recipe.
Overflow, unsupported generators and YAML aliases, anchors, merge keys and
tags are refused before initialization. A `#` line inside a recipe is YAML
text, data inside a block scalar and dropped elsewhere; the `#`-line refusal
applies to inline JSONL seed and expect bodies only. Schema compatibility is
validated by the engine loader.

`v1` pins the random stream to SHA-256 of the bytes
`omnigraph-gqt-generate-v1\0`, then seed, ordinal, lane and rejection-attempt
as little-endian `u64`, then the table and column names, each preceded by its
UTF-8 byte length as little-endian `u64`. The word is the first eight digest
bytes interpreted little-endian. Column names are `data.<name>` or `row.id`,
`row.from`, `row.to`. Vector lane `d` uses word bits 40–63 divided by `2^24`.
Uniform accepts words at or above `(-population) % population` in unsigned
64-bit arithmetic, then takes the remainder; at most 128 attempts are admitted.
Zipf accumulates weights in rank order using pinned `libm 0.2.16`, normalizes
the cumulative sums, and selects the first bound strictly above word bits
11–63 divided by `2^53`, clamping the final rank. Endpoint lane is zero;
all non-rejection attempts are zero. Values depend on the seed, table, column
and ordinal, so changing chunk boundaries leaves row values unchanged.

A query or mutate step's parameters may be generated too. In place of a JSON
`--- params` body, `--- params generate: v1 seed: <u64>` holds a strict YAML
recipe whose `params:` map names each parameter with one column generator,
evaluated at ordinal zero:

```yaml
--- params generate: v1 seed: 0
params:
  title: {kind: literal, value: exact}
  content: {kind: blob, byte: 7, length: 33554432}
```

The header takes `generate: v1` and a seed, never `mode:` or `branch:`. A
recipe names 1–256 parameters, and its values have a conservative 64 MiB JSON
bound, enough for one 32 MiB Blob (about 44.7 MB of `base64:` text); its Zipf
endpoints share the eight million CDF entry bound a table recipe has. All three
are checked when the case parses. The case keeps the recipe, and its step
generates the values when it runs, so a report carries the recipe, never the
generated bytes. A recipe takes no `${` substitution, inside a loop or not. Its
random stream uses table name `params` and column names `param.<name>`. On an
`omnigraph-server` target the runner sends the generated values in the request
body, so the server's request limits apply: a 32 MiB Blob exceeds the 1 MiB
mutation body.

`LoadStep::call_count()` exposes the exact number of engine loader calls.
For one call, generation and JSON encoding complete before the execution
host's operation callbacks. For multiple calls the callbacks surround the
whole step, including batch generation; a benchmark selecting an engine-only
load measurement must require exactly one call. Expectations run afterward.
Every engine load error reaches the host as a typed fault before formatting.

`benchmarks/fixtures/branch_merge_d50.gqt` declares the full synthetic merge
dataset. `cases/generated_branch_merge_dataset.gqt` is its small parity
fixture; tests compare its schema, rows, keys, payloads, branch divergence and
publication history with the previous fixture builder, including reversible
history preparation. A scaled D50 fixture also compares full content across
four edge tables, including the `[5, 4, 4, 4]` update distribution. The full
800000-row D50 recipe has a static check for 200 base publications and 12
divergence publications per side, or 213 reachable commits per branch;
that static check does not execute or verify the full-size dataset.

## Seam placement

Place a seam directly before its mutate operation, a GQ mutation or a branch
statement, or before a generated load; no seam is crossed by a query step yet. Several seam blocks may
precede one operation when they name distinct seams (contention at
publication and a lost acknowledgement on one mutation,
`cases/mutation_contention_and_lost_ack_survive_reopen.gqt`); each carries
its own delivery record, and the same seam twice before one operation is
refused. The one exception is the store: at most one directive per step may
act on the store, as a store place or as a store action on a decision seam; a
second is refused at admission with `unsupported_environment: one store
action per step`:

```yaml
--- seam
at: branch_merge.post_authority_capture
occurrence: 1
action: fail
scope: next_step
```

The four fields `at`, `occurrence`, `action` and `scope` are required, and
`subject` is optional. `at` names a decision seam in the engine's catalog
(`omnigraph::seams::catalog`, ADR 0066) or a store place in `STORE_PLACES`
(`omnigraph-dst`); a store place requires `subject`, a glob over the object's
root-relative name (`Subject` in `crates/omnigraph-core/src/seams/store.rs`), and a block whose catalog
entry or row declares no subject refuses it; a decision seam that declares a
store effect carries its own subject, which a case does not restate. Quote a
subject that begins with
`*`: the case reader refuses an unquoted leading `*` as a YAML alias; a
quoted subject is read as one scalar, so globset's `{a,b}` and `[!x]` forms
are fine inside the quotes. A store
place is admitted before a mutate, load, branch or commit step (a branch create writes
nothing through the adapter, so a store place before it is `seam_unobserved`). `action` is `fail`,
`contention`, `skip`, or a store action, the first being `misdirect`, with
`lose`, `error`, `corrupt` and `delay` spellable and refused at admission
naming the table row until admitted. `fail` selects the fail effect when declared,
otherwise contention for compatibility with existing cases. `contention`
selects only contention, so a seam declaring both failure effects lets a
case choose either. `skip` selects only skip; an undeclared effect is
refused. `hold` is refused until concurrent steps exist. A seam declares one
effect when it sits between two steps and several when it wraps one
operation and can declare both fail and skip. A `fail` action on a
contention-only seam, or an explicit `contention` action, injects a retryable
error that the publisher retries, so the step succeeds and the `seam_delivered` record is its only
proof; on a seam declaring fail the step states the injected error in its
`--- expect error:` row, unless the site swallows the failure by design (the
lost acknowledgement after a publication, `publish.post_merge_pre_ack`, which
the publisher's read-back recognizes as success, so the step succeeds and the
delivery record is the proof,
`cases/mutation_contention_and_lost_ack_survive_reopen.gqt`). A `skip` action carries
the healthy expectation the skipped path produces; a lost durable write is
then proven healed by a `--- restart` and the query after it. The occurrence counts
crossings inside that operation, including production retries; setup and
preceding operations cannot consume it. The installed decision is removed
before the next operation or restart. Seam directives inside loops are
refused. GQT does not add retries.

A seam is admitted when its catalog operation matches the step it precedes:
`mutation` before a mutate or load, `branch_merge`/`branch_create`/`branch_delete`
before the matching branch statement, `any_write` before any of those; a seam of
operation `unreachable` is refused. Occurrences must be 1–1000000. Delivery
is proven by the runner's own decision: it counts crossings, fires the
admitted effect on the declared occurrence, and the report carries
`seam_delivered` with the seam, the occurrence, the crossings, the effect,
`declared_at` (the file and line of the seam's static, beside the code it
guards) and `fired_at` (the helper call whose crossing fired); an unfired seam fails
with `seam_unobserved`. Text in data or an error cannot satisfy this check.

There is no `--- fault` section: a fault injected at the object store is a
`--- seam` naming a store place or a decision seam that declares a store
effect, and a `--- fault` section is refused with a pointer to `--- seam`.
The store places, their methods and the actions each honors are the
`STORE_PLACES` table in `crates/omnigraph-dst/src/store_places.rs`; a place-and-action pair outside it, or listed but not implemented, is
refused at admission naming the table row. An old `--- fault` block
converts by renaming the section and its `return_error` action to
`action: fail`; `at`, `occurrence` and `scope` keep their names. The DST runner
does not support process crashes, server/CLI sessions or network simulation.

## Concurrent block

A concurrent section runs two to four labeled GQ statements at the same
time on the case's one handle; it is one step of the case, and its header
says which block it is. `--- concurrent scripted` is a scripted block, its
last line the `order:` script, run in the order the script names under the
DST runner only. `--- concurrent` is a free-running block, which takes no
`order:` line; the plain host runs it once per session order (every order
up to three sessions, six seeded orders above, each pass on a fresh store,
`timeout_ms` budgeting one pass) and the DST runner once per session with
the seed's interleaving. A scripted block without its script and a
free-running block with one are refused. `--- concurrent measured` is the
free-running block `omnigraph-bench` times (§Measured block below); this
runner runs it as any free-running block.

```text
--- concurrent scripted
w1: query add_bob() { replace Person { name: "bob" } }
r1: query all() { match { $p: Person } return { $p.name } }
order: w1 park put __manifest/_versions/, r1 start, r1, w1 put __manifest/_versions/
--- expect
w1: ok
r1: ok
```

A session is `<label>[ x<n>][ on <branch>]: <statement>` at column 0,
continued on the lines that follow: one query or mutation declaration with
no parameters, a `branch merge <source> into <target>`, or a `load
generate: v1 seed: <u64> mode: <insert|replace|upsert>` recipe on the indented lines
after it, on `main` unless `on <branch>` says otherwise. A block declares
at most four labels. `x<n>` declares `n` workers `<label>.0` to
`<label>.<n-1>` with the same statement (a scripted host admits at most 8
under one label; the `--- expect` names the label once for all of them),
and `${worker}` on the session line is the worker's index, refused inside
a recipe; a counted label belongs to a free-running block. A recipe is a
dealt stream over one node table with a `kind: key` column and no `blob`
column: worker `w` on its run `s` loads row `w + n·s`, keys disjoint by
construction, and after the block every dealt row is read back by its key
as a node match and compared column by column with the generated row, a
missing or changed row failing the block; a dealt session expected to fail
is not read back. A case with several free-running blocks runs the largest
block's pass count, a smaller block cycling its own orders. A session's authority conflicts are the
times its write prepared again after `ReadSetChanged`, the engine's
pre-effect reprepares plus the host's own retries (up to 32): a measurement
in the block's detail beside the grants and wall times, not replay-compared
and named by no expect line.
Every session is a `Session` over the case handle, so the
sessions share its in-process locks the way a server's requests do.
`order:` closes a scripted block: comma-separated entries,
each `<label> start` (the session's statement begins; the runner holds it
before that), `<label>` (the session's completion, reported as `done`),
`<label> <verb> <key-suffix>` (the session's next store request of that
verb whose key contains the suffix, run in turn; the cursor moves past the
entry when the request completes: a multipart write when its upload
completes or aborts, a listing when its first item or end arrives, a `copy`
is named by its destination key, a listing by the prefix it lists, which
carries no trailing slash: `list __log/entries`) or `<label> park <verb> <key-suffix>` (the
session arrives at that request and is held there, inside whatever the
engine holds at that point, until its next entry is due; arrival moves the
cursor; the entry after a park for its label is that request without
`park`, or the label's completion). Verbs are `get`, `head`, `put`, `list`,
`delete` and `copy`. Labels are `[a-z][a-z0-9]*`; `setup`, `runner`, `step`
and `order` are reserved. A request no entry names runs at once, and a
request made outside any session's future (a Lance pool thread, a task the
engine spawned) can never be named. The `--- expect` after the block is
bare, one `<label>: ok` or `<label>: error: <needle>` line per session;
rows are not compared inside a block.

For replay, session observations and result evidence are grouped in declaration
order. Each session's event order and values are preserved; completion timing
does not determine report order.

Nothing drives the paused clock while a session waits on the script: the runtime idles and tokio moves the
clock only to the earliest pending timer, never while a task of its own
blocking pool runs. Lance's CPU pool is a second runtime that rule does
not cover, so the universe covers it itself (`omnigraph-dst`,
`environment/lance_cpu.rs`): the runner's worker is alone in its process,
so its universe keeps a job of its own on each thread of that pool, so a
job of Lance's can only queue, runs the queue only while its own thread is
stopped (before it parks and around every poll, once its own blocking pool,
where a query operator's body is polled, is quiet), and polls a session a
job woke again at once. A call onto the pool is therefore
atomic under the paused clock: it takes no virtual time, and its caller
goes on before any other session is polled. A
timer farther than the block's work fires the moment a session parks with
nothing nearer pending, so the engine's commits run without Lance's commit
timeout under simulation (`lance_commit::commit_builder`) and any other
far timer ends the block as its own timeout, visibly. The
block fails as starved when neither an entry nor a request arrives for half
the case's `timeout_ms` of wall time, at most ten seconds, read off the
runtime by a guard thread, or when a session finishes without a request
entry of its own. A session blocked in the engine while no session waits
on the script ends as the case's timeout. The example above is the read-during-publish case: on an engine
whose publish holds the schema gate and the handle's coordinator lock
across the manifest commit, `r1` waits behind `w1` (at the schema gate,
before it reaches the coordinator lock) and the block starves at entry 3;
on an engine that installs the published state after the commit, it
passes. An entry naming a request the engine makes while holding a lock
another session needs starves the block too: the writer's manifest `put` is
safe to park at, a read's `__manifest` listing is under the coordinator read
lock and is not, which is what `start` is for. The evidence row
`concurrent_block` carries each session's outcome, the entry the cursor
stopped at and the block's failure, replay-compared; the grant sequence
with its wall times and the count of requests made outside any session are
in the report's measurements, not the cost table. Under `--measure` each
session is its own row, labeled by its session label, and the block's own
row holds the requests made outside any session, so a read's virtual time
beside a write is a number. So is its wait: every in-process lock the engine
takes is a gate whose acquisition crosses the seams `gate.<gate>.acquire`,
`gate.<gate>.hold` and `gate.<gate>.release`, plus `gate.coordinator_cas.refused`
for an install that ends without a hold (`table`, `branch`,
`schema_shared`, `schema_exclusive`, `export`, `coordinator_cas`; the
engine's `write_queue` module doc §Gates), and a session's `acquire`-to-`hold`
spans on the virtual clock are summed per gate into `wait.<gate>` ticks, in
its row's `waiting` column and in the TSV. The clock rule: the virtual clock
moves only while a request sleeps its cost (or an engine timer its distance),
so a wait is the modeled cost of what the holder did meanwhile, the same on
every run of a seed; a wait no request fills reads 0 and a 0 says the clock
stood still, not that the gate was free; a wait at the front door
(a read parked at the schema gate before its first request) is in the row
all the same, since the span starts at the crossing, not at a request. A gate
seam is a wait event, not a phase: the session's phase stays the last other
seam it crossed. Outside a block one statement runs on the handle at a time,
so no `wait.<gate>` row is written there. Once a block is starved its sessions drain, and
the requests they make from then on are in phase `after_abort`: a starved
block's rows are the drain, not the interleaving the script named. Store
requests are the only points an entry can name in this version; seams and
in-process gates as entries, control statements as sessions and sessions on
separate handles are later extensions.

### Measured block

`--- concurrent measured` marks the free-running block a measuring host
times, and a `--- bench` section directly after `--- runner` describes that
run. The two require each other, and a case holds one measured block.

```text
--- bench
warmup_seconds: 5
duration_seconds: 30
sweep: { W: [1, 2, 4, 8, 16] }

--- concurrent measured
writer x${W}: load generate: v1 seed: 42 mode: insert
  tables:
    - kind: node
      name: Chunk
      rows: 4096000
      commits: 1000
      columns:
        slug: {kind: key, prefix: cw-, width: 7}
        n: {kind: ordinal, start: 100000, step: 1}
reader x4: query seeded_row() { match { $c: Chunk, $c.slug = "seed-0017" } return { $c.n } }
--- expect
writer: ok
reader: ok
```

The section is YAML: `duration_seconds` (1 to 3600), and optionally
`warmup_seconds` (0 to 3600, 0 when absent), `repetitions` (1 to 10000) and
`sweep: { <NAME>: [<n>, ...] }`, one name of the form `[A-Z][A-Z0-9_]*`, at
most 16 characters, with 1 to 16 rising values between 1 and 4096. A `rate:`
key is refused: it belongs to an open-loop driver, which no host runs.
`${<NAME>}` on any line outside the section is replaced by one value of the
sweep before the file is parsed, so `writer x${W}` is a worker count.

This runner and the DST runner read the sweep and nothing else of the
section: they bind its first value and run the block as any free-running
block, every worker once per pass, under the bound of 8 workers per label.
`omnigraph-bench` runs the case once per value of the sweep, each value a
point of its own, and loops every worker through the warmup and then the
duration; its README (Measured blocks) says what it records. There a dealt
recipe must hold the rows its workers take, since worker `w` on its run `s`
loads row `w + n·s` and a stream that runs out fails the block.

## Plan expectations

A query step may carry an `--- expect plan` section directly after its
`--- expect shape`. Each line asserts one fact of the query's v2
plan, obtained from the engine's explain document before row
comparison, without executing the query a second time:

```text
--- expect plan
scan Doc as $d: columns [__id, slug, state]
scan Doc: not columns [embedding]
scan Doc as $d: filter reads [d.state]
scan Doc as $e: no filter
hash join $e
anti join $p: key_set
expand $d Knows $e: mode indexed_scan
filter reads [d.rank, e.rank]
sort tiebreak [$d, $e]
hydrate $d: columns [body]
decision access_path $e: hash_join, from 1 rows id_lookup
pass projection_pushdown
not pass aggregate_pushdown
aggregate total: sum(I64?) exact_integer round_to_nearest -> F64?
block aggregate sum($c.amount): sum(I64?) exact_integer round_to_nearest -> F64?
validation scope exact_subset
pipeline 0: Scan -> Projection => Sort
pipeline 1: Sort => consumer after 0
```

A `scan <Type>[ as $var]:` line selects the scans of that type (or the one
bound to that binding) and claims one fact of each: `columns [..]` the exact
columns it projects; `not columns [..]` columns it must not read; `filter
reads [..]` a pushed filter reading exactly those columns (`binding.property`);
`no filter` no pushed filter at all. `no scan <Type> as $var` states that no
scan of that type binds `$var`: a traversal's end that nothing reads more of
than its identity, which the expansion carries. `filter reads [..]` on its own states that
an in-memory `Filter` node stays in the plan reading exactly those columns.
`sort tiebreak [$a.@id, $e.@type, $e.@id]` states the exact ordered metadata
keys a physical `Sort` appends after user order keys. `$a` abbreviates `$a.@id`;
`sort no tiebreak` requires an empty list. Dropping a type key or swapping key
order fails these assertions. `fuse $d: arms [nearest, bm25]` states that a
physical `Fuse` of `$d` ranks its arms as written, in order (`nearest`,
`distance`, `bm25`, `ordered` or `rrf`), and fuses once; with ` per outer row`
appended, the `Fuse` is partitioned per outer row of the correlated read
holding it (an `rrf` whose arms read an outer name).
`hydrate $d: columns [..]` states that a physical `HydrateColumns` fetches
exactly those columns of `$d` by row address above the root limit (pass
`late_materialization`); the `scan` lines keep reading the logical plan, whose
projection still lists them. `pass <name>` states that a named optimizer pass
fired, `not pass <name>` that it did not. Projection/read lists are sets; identity keys and selection members
are ordered lists. A mismatch prints the run's profile rows, then the whole explain document.
`aggregate <column>: <func>(<Type>) <accumulator> <overflow> -> <Type>`
checks the named output's aggregate function, input type, accumulator,
overflow rule and result type. Accumulators are `count`, `exact_integer`,
`float64` and `extremum`; overflow rules are `round_to_nearest` and `error`.
Types use shape syntax, node type names or `exact_integer`. A type's `?`
declares nullability here; a shape line's `?` describes observed null cells.
An unfiltered count-only query can use `MetadataCount`, which has no aggregate
specification and does not satisfy an `aggregate` line.
`block aggregate <gq>: <func>(<Type>) <accumulator> <overflow> -> <Type>`
checks the same facts on an AntiJoin's aggregate leaf, named by its GQ text,
even beneath a comparison cast. Bare row count has no aggregate spec.

`result columns [total: F64?, person: Person]` checks the complete declared
result in return order, including names, types and nullability. It follows
Sort and Limit to the result node; a MetadataCount also declares columns.

`type $p.age: I64?` requires at least one non-cast expression with that GQ
text, and every matching expression must carry the stated type. Types are
stored compiler declarations, including nullability. `cast $p.age: I64? ->
F64?` requires an explicit conversion over that expression with exactly those
source and target types; `no cast $p.age` refuses any conversion over it.
The checks search every typed tree in the physical plan, including pushed
filters, sort keys, ranked scans, join predicates, aggregate arguments and
both block comparison operands.
Cast text is transparent, so a `type` line selects the underlying expression.
The internal `exact_integer` and `[exact_integer]` comparison types, optionally
nullable, are accepted here but cannot be returned as public result columns.

`pipeline <n>: <Source>[ -> <Operator>]* => <sink>[ after <n>[, <m>]]` claims
one entry of the document's `pipelines` by position: the physical plan cut at
every node whose operator emits nothing before it has seen its whole input
(`Sort`, `Aggregate`, `AntiJoin`, `Fuse`, a costed multi-hop `Expand`)
and at a join's build side. The source is the entry's first node, the
operators follow in run order, the sink is the node the pipeline drains into
(a breaker by its name, a build side as `HashJoin(build)`, or the `consumer`)
and `after` lists the pipelines drained before this one starts. A mismatch
prints every pipeline the document holds in the same spelling.

Every successful rows step compares the plan root's declared schema with the
compiler's independent inference and with the executed result. The inference
check compares declared nullability; the execution check rejects observed
nulls in non-null columns and compares node objects by their complete Struct
type. The runner also serializes and deserializes the executed bound plan,
validates its typed expression trees and aggregate signatures/specs, compares
its explain documents, and directly compares stored schemas, return types,
named node-object declarations and complete block predicates/specs. These checks require no plan section
and execute no additional query.

Pass names must be registered optimizer passes. Excluded columns must
exist in the selected type's catalog schema. Unknown names fail even in
negative assertions. Assert destination projection on the dependent scan;
`Expand` carries topology alone.
`expand $a $b: selection alternation [Knows out, Likes in]` checks the exact
resolved member list and per-member directions. Selection kinds are `named`,
`alternation` and `wildcard`; `wildcard []` checks an empty selection. Types use
canonical catalog names, with JSON quotes available for a member name. An
endpoint-only `expand $a $b: mode indexed_scan` applies to every Expand between
those bindings, including selections.
The optional `# traversal: auto` header prepares indexes while leaving mode
selection to the cost model. Without a traversal header or another index
requirement, a fixture does not build indexes. `indexed` and `csr` prepare
indexes and force their respective paths.
A `--- pin` section fixes one cost decision of one query step to a choice
(`access_path $e: id_lookup`), so a case runs the choice the cost rule does
not make on its fixture; a pin the plan did not take fails the step
([FORMAT.md](FORMAT.md#pins)).

The optional `# csv_slice_bytes: <n>` header sets the source bytes one
`load csv` parse partition owns and the slice it reads at once, 8 MiB without
the header, so a case of a few KiB cuts two or three partitions and pins what
happens at their boundaries; the header's head range keeps its 64 KiB floor.
An in-process pin: a server target refuses it.

The optional `# overwrite_chunk_rows: <n>` header sets the rows one `load csv`
overwrite chunk holds before a Lance writer takes it, Lance's file target
(1 Mi rows) without the header, so a case of a few hundred records writes
fragments before its last record is judged and pins what a late refusal leaves
behind. An in-process pin: a server target refuses it.

The optional `# catalog: chain` or `# catalog: log` header states the catalog
implementation the case's expectations hold under: `chain` for a case whose
expectations name `__manifest` versions (a scripted `put` or `head` of
`__manifest/_versions/`), `log` for one that names log entries. It is a
requirement and selects nothing: which implementation a run uses is the
runner's second-publisher input alone. A run on the other implementation plans
the case's executions, runs none of them, prints a `GQT not run:` line and
passes, and its report lists each execution under `not_run` as `unselected`.
A case with no header runs under both. A served run installs no second
publisher, so a case that requires `log` never runs through a server; a case
run in process is on the first implementation, so one that requires `log`
prints the same line there and is not run.

The optional `# writer: held` header makes the case's process the writer of
`main`: the runner claims the branch's writer epoch through
`Omnigraph::claim_branch_writer` once the fixture has loaded and before the
first step, so every step runs on a held branch, and a `--- restart` reopens
a handle of the process that still holds it. `held` is the only value. The
claim is one `__manifest` version outside every step: it moves no head and
no measured step carries its requests; under `--measure` they are the `setup`
label's. The pin runs on the case's own schema and seed only: `--store`
refuses it, and so do a bench dataset recipe and a bench workload file,
because the claim would stay in a store that outlives the case and no command
claims a branch back in this release. An in-process pin: no route claims, so a
server target refuses it.

An `expand $src <Edge> $dst:` line selects every matching named-edge physical `Expand` between
those bindings over that edge type and claims `mode csr` or `mode
indexed_scan`, the traversal mode the planner recorded (pass `expand_mode`
when the cost model chose it); it fails when no such expand is in the physical
plan or its mode differs. A `scan <Type>[ as $var]: access id_lookup` line
selects the physical scans of that type (or the one bound to that binding)
and claims each is a traversal's destination read once per slice of at most
256 input rows; it fails when no such scan is in the physical plan, the scan
has another access path or is the build side of a hash join. A `hash
join $var` line claims that a physical `HashJoin` reaches `$var`'s rows by
reading its table once as the build side the traversal probes (pass
`access_path` when the cost model decided); it fails when the plan holds no
hash join over that binding. An `anti join $var: <correlated|key_set>` line
claims the strategy of every physical `AntiJoin` correlated on `$var` (a `not`,
`exists`, `count` or aggregate block): `correlated` starts its inner tree from
the outer rows, `key_set` runs it once from the block's own bounded binding
(pass `anti_join_strategy`); it fails when no such block is in the physical
plan or one took the other strategy. A `score $var: <bm25|distance>[ fallback
<two_pass|none>]` line claims the kind of every physical exact `Score` of
`$var` and the fallback it declares; it fails when no such score is in the
physical plan. The `hash join`, `expand`, `score` and `anti join` lines take a
trailing `ran <side>` (`hash join $e ran id_lookup`, `mode indexed_scan ran
csr`, `score $d: bm25 ran two_pass`, `anti join $p: key_set ran id_lookup`,
whose sides are `sequential`, the block's outer scan read whole, and
`id_lookup`, the rows of the block's keys fetched by id): the side of the
node's declared switch the run took, read from the execution report of the
same run (the last attempt of the node's row, joined to the explain row by the
node's `id`); it fails when the run recorded no side on that node or another
side. The `hash join`, `expand` and `anti join` lines can also take a
tail that claims where the run took that side and the number it had counted
there, read from the same report's `switches`, the
[run-time choices](../../docs/user/queries/cost-decisions.md#run-time-choices)
of the node in the pass of its last attempt. On an `expand` line: `, at start
from <n> rows` (the traversal counted a first frontier of `<n>` rows before the
first hop, asked its cost rule, and started on the mode it ran), `, at hop <h>
from <n> rows` (it switched to the CSR at the top of hop `<h>`, from `<n>`
frontier nodes) or `, at batch from <n> rows` (a one-hop traversal switched
before walking an input batch, the first included, with `<n>` input rows
read). On an `anti join` line: `, from
<n> keys` (the block weighed `<n>` distinct keys of its pattern against its
outer table and took the side it ran). After `hash join $var ran id_lookup`:
`, refused under <n> bytes` (the query's memory pool of `<n>` bytes refused the
join's build, which is why it looked ids up; the bytes at which it refused are
in the profile and follow what else the query held). Every `<n>` is digits
alone. A tail fails when the run made no such choice, as on a pinned traversal,
which asks no rule, or when it counted another number; the failing directions
live in the crate's unit test. Where another traversal of the query builds the
CSR while this one runs, the place and the rows of its tail follow the
schedule, so such a tail is claimed under a DST environment. A `scan <Type>[ as $var]: sent <=
<n>` line claims the work the selected scans did: the rows each sent in the
run, summed over its attempts, read from the same execution report by the
node's `id`, at most `n` (an attempt that never polled the scan sent no
rows, so `sent <= 0` holds for a scan the run skipped); it fails when a
scan sent more, when the run
recorded no row count on it, or when the scan was not drained or the run did
not say (a consumer that stopped early leaves a floor, not a count). A line
that fails is the step's failure, which no `expect` form pins, so the failing
directions live in the crate's unit test. It is the one line that
sees a scan reading a whole type for an answer that needed a few rows, which
the rows and the plan shape both hide. A `scan <Type>[ as $var]: rows <n>
<exact|at_most|estimate>` or `expand $src <Edge> $dst: rows <n> <kind>` line
claims the planner's own row estimate of the node, read from the explain
document's `properties.estimate` (its `rows` and its `kind`, both; `<n>` is
digits alone, no sign); it fails when the node carries none or states another
number or kind. On a hash join's destination the selected scan is the build
scan, whose record is its own table read; the join's own estimate has no
line. A `scan <Type>[ as $var]: ranked
nearest[ fetch <n>][ nprobes <n>]` line claims the ranked access path of the
scan, the candidates it asks the index for and the probe cap the plan carries
(`0` spells no cap, as the `ann_nprobes` setting does). `validation scope <exact_subset|invariants_only>` claims
what acceptance checked of the plan, as the document's `validation` reports
it; a failed planning step has no document and keeps its `expect error:`.
Nothing is compared as rendered text, so a planner that reaches the same
facts by another route keeps the case green.

A `decision <pass> $var[ $var]: <choice>` line selects the records of the
explain document's `decisions` that `<pass>` made for the named bindings (the
destination binding of `access_path`, the source and destination of
`expand_mode`, the binding of `late_materialization`, the correlation binding
of `anti_join_strategy`) and claims what each chose: `hash_join` or
`id_lookup`, `csr` or `indexed_scan`, `late` or `early`, `key_set` or
`correlated`. It fails when the document records no such decision, which is
how a choice no cost rule made reads: a pinned traversal mode writes no
record. `early` leaves no node of its own in the plan, so this line is its
only claim; on a `correlated` block it tells a priced one from a block with
no `key_set` form, which has no record.

A trailing `, from <n> rows <choice>` on a `decision` line (its words
separated by any whitespace, as every plan line's are) reads the
`decision` rows of the same run's profile: the run counted `<n>` rows for the
node the decision's row estimate stands for, read to its end, and from them
the pass's rule chooses `<choice>`. It fails when the profile holds no such
row (an `anti_join_strategy` decision, a node the run did not poll), when the
node was not read to its end, or when the rows or the choice differ.

Every successful inspected query also holds the document's `decisions` to its
own physical plan, without a plan section: every `HashJoin`, every `Expand`
that lists an alternative, every hydrated binding and every `key_set` block
has a record with its choice (an `Expand`'s also with its
`frontier_estimate`), and no more records than nodes; a decision the plan's
settings list as pinned has no record, and a record of it fails the step;
every record stands on such a node, on an id-lookup scan or on a `correlated` block, with that
node's input as its `rows_of`, an `early` one on the scan of its binding; and
every `rows_of` has a row in the execution report. Each arm of an `rrf`
has its own physical subtree. A record that breaks one is the step's failure, so
the failing directions live in the crate's unit test.

A nearest ranked-scan line may end in `diagnostics present`, for example
`scan Doc as $d: ranked nearest fetch 3 diagnostics present`. Every selected
nearest scan must report at least one measured attempt; a fusion with two
nearest arms must report both, while an exact arm's unranked scan of the same
type is not selected. A `ranked` claim reads the ranked scans among the
selected ones. A missing
scan, missing report, or missing diagnostic fails the assertion. Other attempts
may have no metrics, and their positions are never renumbered. The clause is
refused on BM25 and takes no duration or counter value.

Every successful inspected query also holds its physical plan to the places a
row estimate is left out, without a plan section: a node prints no
`properties.estimate` only over an edge selection, on a type the snapshot
holds no count for (a scan whose rows are unknown, an expand whose `versions`
hold a `null`), at a `Correlate` whose inline read can group or cut its rows,
or above a missing input estimate. The check visits every fusion arm and
the inner plan of each correlated block, optional match and inline read.

Every successful inspected query also validates any ANN diagnostics without
requiring a plan section: known counter/timing names with unsigned integer
values, nonempty metric rows, unique `(id, rung, attempt)` identities, and joins
to a physical nearest scan and an existing probe attempt. The same run's profile
must preserve those diagnostics. Missing fields remain absent and zero is valid;
no elapsed time, physical count, or equality across runs is asserted. Diagnostics
are not added to DST replay observations. The explicit presence clause catches
complete loss of metrics that these conditional checks alone would allow.

A `scan <Type>[ as $var]: access sequential` line requires the recorded
sequential choice. `access index_probe <physical-column>` requires a probe
with that physical column in a leaf of `index_query`, and `access index_probe
<physical-column> <family>` (`btree`, `bitmap`, `label_list`, `ngram`) one
through an index of that family; neither compares rendered search text,
residuals or index names. `pass scan_access` records
completed finalization; `pass key_to_id` records a safe key narrowing.

A `load csv` step may carry an `--- expect plan` section directly after its
`--- expect ok`.
Its lines are checked against the planner document in the executed load's
receipt ([Explaining a load statement](../../docs/user/queries/explain-load.md)).
A mutate step's `--- expect ok|affected` and a `branch merge` step's expect
may carry the same section: its lines are checked against the write's
`Validate` documents, one per table the write validated (a JSONL load, a
mutation, a blob cell or a branch merge plans each table it stages), and a
line holds when any of them holds it; the `load executed` forms claim a
report only a `load csv` receipt carries.
Each line is one fact claim, and a fact no line mentions is unchecked:

```text
load route: plan|pipeline
load scan: partitions <n> fallback single_scan
load validate unique <table> key|unique [<cols>]: access delta|probe|scan
load validate edge_ri <edge-table> from|to <node-type>: access probe|scan
load validate edge_ri <edge-table> from|to <node-type>: probe swept|judged
load validate cardinality <edge-table> from <node-type>
load validate retained_edges <node-table> <edge-table> from|to: access delta|probe|scan
load validate source_cardinality <node-table> <edge-table>: access delta|probe|scan
load validate removal <table>: scan|none
load write: overwrite fragments
load write: insert strict_insert
load write: replace upsert
load pipeline <n>: <Source>[ -> <Operator>]* => <sink>[ partitions <n>][ after <n>[, <m>]]
load executed: partitions <n> rows <m>
load executed <Node>: rows <m>
```

`load route` claims the document's route, `plan` for `engine` and `pipeline`
for `executor`.
`load scan` claims the `CsvSource` node's partition count and its `single_scan`
fallback.
A `load validate` line claims one check of the `Validate` node with that
identity, and its `access` suffix claims the check's access path. An
`edge_ri` line with a `probe` suffix claims where the check probes the
committed ids: `swept`, on the parse partitions as the delta arrives, when
both endpoint checks read their set whole (`scan`) over node types keyed by
one `I32`, `I64` or `U32` `@key`; `judged`, after the drain, otherwise.
`load validate removal` claims the node's `removal`: `scan` when the plan
finds the committed ids an overwrite removes, `none` when no planned check
reads them (an empty committed table, a node target no edge type references,
an edge target, append, upsert or replace).
`load write` claims the `FragmentWrite` node's mode and adapter.
`load pipeline` claims one entry of the document's `pipelines` by position:
its source node, its streaming operators in run order, the sink it drains
into (a node that holds its whole input, a join's build side, or the
`consumer`), after `partitions` the streams its source runs (the `CsvSource`
node's `max_partitions`, spelled only above one) and, after `after`, the
pipelines drained before it starts; an overwrite load prints
`0: CsvSource => Validate` and `1: Validate -> FragmentWrite => consumer after 0`,
a source over 8 MiB `0: CsvSource => Validate partitions 2`.
`load executed:` claims the partitions and rows the load executed;
`load executed <Node>: rows <m>` claims the rows one node's operator emitted
(`CsvSource`, `Validate`, or the rows `FragmentWrite` staged), read from the
receipt's `executed.operators`; the operator timings there are measurements
and have no line.

```text
--- csv knows.csv
from|to
1|2
2|3

--- mutate
load csv "knows.csv" into edge:Knows mode overwrite delimiter "|" header

--- expect ok

--- expect plan
load route: plan
load scan: partitions 1 fallback single_scan
load validate unique edge:Knows key [from, to]: access delta
load validate edge_ri edge:Knows from Person: access probe
load validate edge_ri edge:Knows to Person: access probe
load write: overwrite fragments
load executed: partitions 1 rows 2
```

## Request expectations

A step may end with an `--- expect requests` section, after its own expect
sections: the store requests the step may make, one line per pattern,
`<pattern> <= <N>` for at most `N` and `<pattern> = <N>` for exactly `N`,
where the pattern is `total`, a class as the `--measure` ledger spells it
(`<realm>_<kind>.<verb>`, `manifest_meta.put`), or a class prefix ending in
`*` (`table_*`). A pattern is checked for its shape alone: a class the ledger
never spells counts 0, so a misspelt class holds under `<=` and under `= 0`
and fails under `= N`; `*` is every class, the same number as `total`. A `=`
line fails on fewer requests as on more, so it is for
a count that is a fact of the step and equal on every seed; a `<=` line is a
threshold. The runner measures the case whether or not `--measure`
was given, counts the step's requests under its own label once it ends, and
fails the step naming every line it breaks and the classes it made. The
counts are replay-compared evidence, so a line holds or fails the same on
both runs of a seed. The section bounds one step: it is refused inside a loop,
directly after one, and after a concurrent block, whose sessions' requests
are in the block's detail. It runs under DST environments alone, where the
ledger is: the section needs the `request ledger` capability, which the
`capabilities` table of `omnigraph-gqt --grammar` gives to `omnigraph-engine-dst`
alone, so a run that selects a direct engine or a server environment is
refused before any worker, naming the step and what the route offers.

```text
--- mutate
query add() { insert Person { name: "carol" } }
--- expect affected: nodes=1 edges=0
--- expect requests
total <= 15
table_data.put = 1
manifest_* <= 8
```

## Updating cases to format 2

Format 2 removes the comparison with the retired engine. Delete the
`--- expect same as v1` line from each affected query step. Keep the expected rows,
their ordering mode, `--- expect shape` and any `--- expect plan` or
`--- expect requests` sections. Run `omnigraph-gqt --check <path>` to
validate the file, then run the case to check the results. Generated
fixtures still use `generate: v1`.

## Reference comparison

Every read step on the direct engine (`target: omnigraph-engine`) is also
evaluated by the core reference interpreter
(`omnigraph_reference::Interpreter`, the crate `omnigraph-reference`): the
runner checks the step's query to its core IR again and evaluates it over the
rows of the step's read target, a branch or a `snapshot:` commit, read
through the engine's export. The step's own expect still applies; the
comparison is added to it, and the rule depends on what the engine answered:

| The engine | The reference must |
|---|---|
| returns rows | return the same rows, ordered or as bags as the step's `--- expect` compares them, and bit for bit: a float by its bit pattern, so `-0.0` is not `0.0` and nothing is rounded |
| refuses a row with an `E` code (`E1` overflow, `E2` a zero divisor, `E3` a non-finite float) | refuse with the same code |
| refuses input the query cannot read: a parameter value (an omitted required parameter, a null or out-of-range value, a window or constant outside its range), or a read target that does not resolve | refuse its input |
| stops at one of its resource bounds (`query_memory_bytes`, `traversal_work_limit`, `read_work_limit`) | return rows, since it has no such bound |

Any other pairing fails the step, and the failure prints both answers. A
step's own expect body, written by hand, compares numbers to twelve decimals
and reads `-0` as `0`; the sign of a zero a step returns is held by this
comparison, which the engine's and the reference's rows meet exactly. A
step the engine refuses at compile time (a `Q`, `T` or `P` diagnostic) has no
core term and is not compared. Writes, `show` and the branch statements are
not read steps, and the DST runner, the served runner and the benchmark
executors do not compare: the comparison is a property of the direct target,
not of the case.

A step opts out only with a stated reason, in a `--- reference skipped:`
section directly after its last expect section (`--- expect shape`,
`--- expect plan` or `--- expect error:`):

```text
--- query
query operators() {
    match { $o: @Operator }
    return { $o.name }
}
--- expect unordered
{"o.name": "Scan"}
--- expect shape
o.name: String
--- reference skipped: the reference reads the branch's export, which carries no catalogue type's rows
```

The reason is required and printed, with the step and its line, under the
case's result line whenever the case runs on the direct engine. The section is
refused (`reference_skip`) without a reason, with a body, after a mutate or
statement step and anywhere but directly after a query step's last expect,
and at run time on a step the comparison does not reach (a compile-time
refusal, a parameter the runner refuses), where it would say nothing.

The interpreter evaluates each core operator of the RFC's operator table
directly: nested loops, whole-table reads, no index, planner or cost model.
It evaluates a field's analyzer profile as the RFC fixes it (NFC, the simple
tokenizer, lowercasing, the English Snowball stemmer and `english_v1`'s stop
list of each word and its stem, ASCII folding of Latin letters, refusing any
other non-ASCII letter in a folded field) and `bm25_v1` in `F64`, at the type
the checker gives the score. A step that scans a catalogue type, which the
export does not carry, or whose data is beyond nested loops in the case's
budget, opts out with that reason. When the RFC's semantics change, the
interpreter changes in the same pull request.

## Physical layouts

Indexes, fragments and deletion vectors are derived state, so no case's
rows may depend on them. `tests/gq_layout_tests.rs` (one libtest test per
case, as `gq_logic_tests.rs`) re-runs every case that declares
`target: omnigraph-engine` on the local filesystem with its seed stored in
each physical layout (`omnigraph_gqt::Layout`):

| Layout | The seeded graph |
|---|---|
| `a` | no index built; every read scans |
| `b` | every index the schema declares built (`ensure_indices`) |
| `c` | every index built, then the second half of the seed's keyed nodes written again (`load` with `replace`), so their rows sit in fragments no index covers |
| `d` | the second half and then the first quarter of the keyed nodes written again, leaving several fragments with deleted rows and their re-inserted copies, then every index built |

Every step runs as in the corpus, the reference comparison included, and
must keep the case's rows, shapes and refusals. A step's `--- expect plan`
(and a load's or merge's plan expectation) is not held: it names the access
path of the case's own layout. `OMNIGRAPH_GQT_LAYOUTS` picks the layouts,
`a,b` when unset (the `GQ Logic Tests` gate); `GQT slow nightly` runs
`a,b,c,d`. A case whose rows or refusal depend on its own layout opts out
with a header naming the layouts and the reason, printed beside the result:

```text
# layout: skipped b, c, d: its refusal is the endpoint-set memory admission, estimated from index coverage
```

A difference found under a layout is a defect: a shrunk case pinned as a
`hunt:` test (`tests/integration/layout_hunts.rs`) names it, and the corpus
case it came from opts out of that layout with `hunt:` and the test's name in
its reason until the fix lands.

## Run and reproduce

Run the complete package (the workspace Cargo configuration enables seeded
Tokio from any directory; the commands below use crate-relative paths):

```bash
cd crates/omnigraph-gqt
cargo test -p omnigraph-gqt --locked
cargo test -p omnigraph-gqt --test gq_logic_tests -- --list
cargo test -p omnigraph-gqt --test gq_logic_tests planner/
cargo test -p omnigraph-gqt --test gq_logic_tests -- --test-threads=2
cargo run --bin omnigraph-gqt -- cases/dst_restart_preserves_rows.gqt
cargo run --bin omnigraph-gqt -- cases/dst_restart_preserves_rows.gqt --target omnigraph-engine-dst --storage in-memory-object-store --seed 42
cargo run --bin omnigraph-gqt -- cases/dst_restart_preserves_rows.gqt --jobs 1
cargo run --bin omnigraph-gqt -- --replay ../../target/gqt-artifacts/invocation-EXAMPLE.json
cargo run --bin omnigraph-gqt -- cases/dst_restart_preserves_rows.gqt --measure
cargo run --bin omnigraph-gqt -- cases/dst_restart_preserves_rows.gqt --trace
cargo run --bin omnigraph-gqt -- --store file:///path/to/graph /path/to/queries.gqt
cargo run --bin omnigraph-gqt -- --store /path/to/fixtures cases/dst_restart_preserves_rows.gqt --target omnigraph-engine
cargo run --bin omnigraph-gqt -- --check cases/dst_restart_preserves_rows.gqt
cargo run --bin omnigraph-gqt -- --check --json cases/
cargo run --bin omnigraph-gqt -- --explain missing_expect
cargo run --bin omnigraph-gqt -- --grammar
cargo run --bin omnigraph-gqt -- --version
```

`--check <case.gqt|dir>...` parses every case named and runs nothing: it
prints every format error the case carries, one `path:line: code: message`
line per error with the source line quoted under it and the fix under that,
`ok <path>` for a clean case, and exits 1 when any file has an error. Beside
the parser's rules it applies the corpus admission the runner would refuse on
(`timeout_ms` above 10000 under `cases/`, for a case named there or resolved
there through a link). It reads a case as a run does, so a file the run
refuses to read (not a regular file, over 256 MiB, not UTF-8) is one error
under its path. A directory that holds no case is one error under its own
path; the other paths are still checked, and the exit is 1. `--json` prints
one JSON object per file or refused path,
`{"gqt_format", "path", "errors": [{"code", "line", "source", "message", "fix"}]}`,
for tools. The refusal of a run (`refused: …`) carries the same text, one
`invalid_case:` line per error. `--corpus` reads every named case as a
member of the required corpus wherever it lives, so a case drafted outside
`cases/` hears the corpus cap before it moves in.

Every error carries a code, the stable name of the rule it breaks, and a
fix, the line to write. `--explain <code>` prints the rule and, beside a
source tree, the case under `crates/omnigraph-gqt-core/tests/invalid/` that
demonstrates it with the errors `--check` reports for it. That directory is
the negative corpus: one case per rule, broken on purpose at a known line,
and a library test holds the (code, line) pairs each one must report, so a
rule that moves, drops or misnames its error is a red test, and a new code
without a case is one too.

`--grammar` prints the surface of the case format: its version, the header
keys, the section kinds, the expect modes, the corpus cap and every rule
under its code. `crates/omnigraph-gqt-core/tests/grammar/v<N>.txt` pins that
text, so a change to the surface is a diff in review; a change a case
written for the previous version would not survive is a new version.
`--version` names the binary's crate version and the format version it
reads, and every `--check --json` object carries the latter as
`gqt_format`.

`--store` may precede or follow the case paths. External-store reports retain
the URI and step evidence, but cannot replay: the report does not freeze the
store contents. `--- restart` reopens that same root. Both hold for a run on a
fixture store.

`--trace` saves diagnostic JSONL for each selected DST attempt, including
both runs of every seed. It requires at least one selected DST environment;
direct-engine attempts in a mixed case still run without recording. The flag
may precede or follow paths and combines with `--measure` and selectors.
The case format and assertions stay unchanged. Recording is off by default.

Each attempt gets a unique file under `target/gqt-artifacts/trace/`, or
`<dir>/trace/` with `--artifacts <dir>`. The runner prints each path before
launching its worker and includes it in the invocation report. Files contain
GQT operations, observations and assertion evidence, every decision seam
crossing, plus available `omnigraph` tracing spans and events from all
worker threads. This is a diagnostic stream, not a complete graph history or
a lineage oracle.

`--artifacts <dir>` also keeps, for every inspected query step of every
attempt, the step's explain document and the same run's profile rows as one
JSON file, `<dir>/documents/<stem>/attempt-<n>/<seq>-step-<ordinal>.json`,
with the keys `step`, `query`, `explain` and `profile`; the sequence counts
the attempt's documents in run order, so a looped step's generations stay
apart. The document of a step with a `--- pin` section, and of no other, also
has the key `pins`: the section's pins in order, each as its `pass`, its
`bindings` and its `choice`. The file is written before the step's expectations are read, so a
failing step leaves one too, and the attempt names its directory in the
invocation report (`documents`). Without `--artifacts` no document is
written. A document the worker could not write is a `documents_failed` line,
`<file>: <reason>`, of that attempt's worker report, outside the replay
comparison as the measurements are, so a directory the file system refuses
fails no step and leaves the two runs of a seed agreeing; `--replay` writes no
documents and carries no such line.

Every line is one flat JSON object: `idx`, `kind`, the columns of that kind,
and from the first `operation` on the step the runner began last as `step`,
`step_line`, `loop_binding` and `generation` (the `truncated` terminator
excepted: it carries no step columns, so it always fits the bytes reserved
for it). The schema is
[`trace_schema.json`](trace_schema.json), one branch per kind; a library
test serialises one row of every kind against it.

| `kind` | columns | meaning |
|---|---|---|
| `start` | `format`, `version`, `invocation_id`, `case_path`, the three digests, `environment`, `seed`, `replay` | the header the supervisor writes before the worker starts; never carries step columns |
| `operation` | the step columns | the runner began a case operation |
| `observation` | `text` | one host observation, the lines the report keeps |
| `evidence` | `record`, `value`, `session` | one assertion evidence record (`record` is `expectation`, `assertion`, `seam_delivered`, ...) with its value |
| `seam_crossing` | `seam`, `decision` (`pass`, `fire`, `store`), `effect`, `session` | the engine crossed a decision seam and the installed decider answered |
| `store_request` | `verb`, `class`, `dataset`, `path`, `range`, `bytes`, `session` | one object-store request as the `--measure` ledger notes it, both realms; only with `--measure`; `session` is the ledger's label (`setup`, `step`, `runner` or a block session), never null |
| `span`, `span_record`, `span_close` | `id`, `parent`, `target`, `name`, `level`, `file`, `line`, `thread`, `session`, `fields` | an `omnigraph` tracing span opened, recorded fields, closed |
| `event` | `parent`, `target`, `name`, `level`, `file`, `line`, `thread`, `session`, `fields` | an `omnigraph` tracing event; `parent` is the enclosing span's `id`, as on `span` rows |
| `finish` | `code`, `phase` | the worker completed with this result |
| `truncated` | `reason`, `max_bytes`, `max_records` | recording stopped at the limit; never carries step columns |

Seam crossings come from the runner, not the engine: a pass-through observer
sits on every catalog seam the step did not arm, and the armed deciders are
wrapped, so each crossing lands with the decision the decider returned. The
crossing's position inside the action is not recorded; the seam name and the
step are. Store requests are the measure ledger's: with `--trace --measure`
every request of both realms lands as a `store_request` row at the moment
the ledger notes it (a listing page refused later keeps its `list` verb in
the trace and is `list_failed` in the ledger), with the ledger's label
(`setup`, `step`, `runner` or a block session) as its `session`. `--trace`
alone wraps no store, so a store place that is not armed leaves no row. A
concurrent block is one step whose sessions interleave on one thread;
`session` names the session a row belongs to: `null` outside a block on
evidence, crossing, span and event rows, the ledger's label on store rows.

Recording stops at 16 MiB or 100000 records with a `truncated` record. Trace
fields may also be shortened to bound capture memory. A killed worker
retains its written prefix; a missing `finish` means the recording is
incomplete.
Recording errors fail the invocation and preserve the original case error.
Trace paths and bytes do not participate in deterministic replay comparison;
`--replay <report.json>` replays the case without creating another trace.
Recording adds host I/O and may consume more of the case's wall-time budget.

`--measure` records, for every step of each DST environment, the object-store
requests made while the step ran (the engine's, and under a `--- store` rule
the fault wrapper's own), in both of the engine's realms. The Lance
realm: the measuring store is a decorator on the engine's
`object_store_seam`, the seam the DST fault decorator uses, so every store the
registry builds is wrapped, `__manifest` and table traffic alike. The control
realm: the init claim and probe, manifest-root preflight and graph-index
artifacts go through the engine's `StorageAdapter`. The classifier also
recognizes legacy schema files (`_schema.pg`, `_schema.ir.json`,
`__schema_state.json` and their `.staging` twins) and `__recovery/` paths.
Format 13 stores the live schema contract inline in `__manifest`, so its I/O
belongs to the Lance realm. The adapter's DST store is a second in-memory object store
the registry never builds; the worker wraps the adapter it hands the engine
and logs each call as the requests the in-memory adapter makes for it: a text
read one `get`, a bounded read one `get` of `0-(max+1)`, a write one `put`,
a conditional write the store refused `put_failed`, an `exists` one `head` (a
miss `head_failed` and the `list` of the prefix that follows), a rename a
`copy` and a `delete`, a directory listing one `list` per page of the entries
it returned (a bounded listing walks nested and unmatched entries it does not
return; those are not paged). The engine is not edited. The ledger keeps every request of the run, tagged with the label
current when it was made: `setup` before the first step, `step` N while step
N runs, `runner` N from its end to the next step (the runner's own checks);
the runner only moves the label, and the report is the ledger grouped by it,
so the rows add up to every request either store saw (`slot` column; the
control realm's limits below are the exceptions). Per group it reports:

- `requests`, the work, and `repeat_reads`, the `get`s and `head`s of an
  object and byte range the group had already read (the same bytes paid for
  twice; objects are told apart by their real names, uuids included, and a
  control object never meets a Lance object of the same name);
- `after_publish`, the requests of either realm after the group's last
  `__manifest` version put, the publish CAS; absent when the group published
  nothing. A schema apply includes its contract in that same publication;
- a count per `<realm>_<kind>.<verb>` class (`manifest_meta.put`,
  `table_data.get`, `control_schema.head`, …) where the realm is the dataset
  (`__manifest`, the table, the recovery root) and the kind its Lance
  directory, or `control` and the kind the object's role (`schema`,
  `recovery`, `graph_index`, `claim`, `probe`, `manifest` for the adapter's
  probe of the `__manifest` root, `other`); a request the store refused
  counts under `<verb>_failed`, for every verb (`get`, `head`, `put`,
  `put_part`, `put_multipart`, `put_complete`, `put_abort`, `copy`,
  `delete`, `list`); a `list` counts one request per 1,000 keys the store
  returns, and a listing of the keys after an offset counts the keys after it
  alone, one request when there are none (S3's `start-after`), a multipart
  upload the create, one request per part and the complete or abort, the
  shapes S3 bills;
- the schedule in the work-span model: the measuring store sleeps the
  request's cost on the paused DST clock, so requests the engine issues
  together overlap and a group's `makespan` (ticks of one millisecond, from
  its first request's start to its last request's end) is the time its
  schedule took under the model; the in-memory store alone answers
  synchronously and would make every request its own tick;
- its phases, from the engine's own decision seams: measure mode installs a
  pass-through observer on every empty seam of the engine catalog, and a
  request's phase is the last seam the engine crossed in the step (`start`
  before the first crossing), so the report names `mutation.post_stage_pre_effect_gate`,
  `fork.before_classify`, `mutation.post_finalize_pre_publisher`,
  `publish.load_state`, `publish.pre_merge`, … in the order they were crossed;
  nothing is inferred from the log's shape. A `--- seam` directive takes its
  seam back for its step and the observer returns after it. Each phase has
  its makespan, its `span` (the critical path with the phase's tables side by
  side: the phase's non-table requests in series plus the longest single
  table's time; a table request is one in a table's realm, so a branch's own
  `__manifest` lineage under `__manifest/tree/` is never a table), its
  requests and tables; the step's `span` is the sum of the phases' spans,
  the critical path under "phases in sequence, tables independent within a
  phase", so `waiting` (makespan minus span) is the time tables spent in
  series that the model says they need not; every schedule column is the
  model's time in ticks, a request spanning its start to its end, so they
  share one unit under every model, and the printout shows the parallelism
  achieved (requests per makespan tick) beside the parallelism available
  (requests per span tick);
- its gate waits, for a concurrent block's session: the engine's six
  in-process gates cross `gate.<gate>.acquire` and `gate.<gate>.hold`
  (§Concurrent block), and the session's spans between the two are summed
  per gate into ticks, printed after `waiting` as `<gate> <ticks>` when
  above 0 and carried in the TSV as `wait.<gate>` for every gate the session
  crossed, 0 included (0 means no request moved the clock while it waited,
  not that it did not wait); schedule-derived like makespan, so in the
  measurements, never in the `io` evidence row;
- `sim ms`, the group's virtual time under the latency model, and `u$`, its
  requests at S3 list prices in microdollars (PUT, COPY and LIST 5.0, GET and
  HEAD 0.4, DELETE free).

Every label the runner set is a row, so a step that made no request (a
settings step, a no-op mutation before its first table) reports zero, and
zero stays distinct from missing.

`--model <name>` picks the latency model, what one request costs on the
virtual clock: `unit` (the default: one tick per request, the model every
count is stated under), `s3-like` (17 ms per request, the slope measured on
the branch-age chart, plus the bytes at 50 MiB/s, Durner et al., until a
calibration run on the real store replaces both) or `local` (0.1 ms plus the
bytes at 1 GiB/s). The bytes are charged when they are known: a write's and
a bounded read's before the call, a whole-object or offset read's after it,
once the result says how much came back. Requests still overlap under every
model; there is no per-device queue, since a serialized queue would make the
makespan equal the request count and hide the overlap the schedule columns
exist to show.

The request counts (`requests`, `repeat_reads`, `after_publish`, the class
counts) are an `io` evidence row per group, so the two runs of one seed must
agree on them; the schedule-derived numbers (`makespan`, `span`, the phases,
`sim ms`, `u$`) are measurement-only, since a detached commit's overlap moved
by one tick between two runs of one seed (in the seed load and in a step), a
determinism gap of the write path under DST, not of the counting; bytes and
the uuid-redacted request log (each request with its start tick, so requests
sharing a tick ran together) go to a `measurements` field the replay
comparison skips. Redaction gives every data file of a table one `path`, so
a request on a redacted name also carries `object`: the ordinal, from 1, of
its object among the objects of that `path`, in the order the run first
logged a request on each (a request is logged when it returns, a streamed
`list` when it is first asked for). Two requests of one run are on the same
object when `path` and `object` both agree; an ordinal names nothing across
two runs. A `path` with no `object` is the object's whole name, and
`dataset` (`control` for a control object) tells the two realms' objects of
one name apart. The invocation prints one ASCII table per environment, a
row per step and per gap and a row per phase, and writes the long-form TSV
under `target/gqt-artifacts/cost/` (phase rows as `phase.<name>.<field>`).
`--measure` requires at least one selected DST environment and refuses a
direct-only selection before starting any worker. In a mixed selection,
direct-engine environments record nothing: on a `file` root Lance bypasses
the wrapped store for data files, so only the DST in-memory object store
sees every request. The control realm's counts are the in-memory adapter's:
under DST its store never holds a Lance object, so the engine's probes of a
dataset root through the adapter (such as init's `__manifest` preflight)
always miss, `head_failed` then `list`. `delete_prefix` logs only its listing;
deletes performed inside the adapter are not counted. An
`exists` the store refused is `head_failed` whether the head or the list
after it failed. An adapter the engine builds for itself instead of using
the handle's (the graph-index load of a historical
read) is outside the wrapped one; no gqt step reaches one today. An adapter
object probed then read in one step is a repeat read: `head` and whole-object
`get` share a key. Repeated loads in that step also count as repeat reads.
Every case measures the same way; nothing in a case
declares it, and the invocation takes several case paths or directories,
anywhere on disk. `--artifacts <dir>` puts the report and the TSV in that
directory instead of the build tree's `target/gqt-artifacts/`, so a suite
kept outside this repository keeps its outputs beside its cases.

**Baseline.** `--baseline <path>` names a TSV, anywhere on disk, with one
row per case, environment, seed, slot and step and the three counts
`requests`, `repeat_reads` and `after_publish`; the repository commits no
such file, and without the flag a measured run prints its table and
writes its TSV without a delta. A case is named by its path under the
corpus whichever spelling the invocation used (a case outside the corpus
by its absolute path). `--write-baseline` (with `--baseline`) replaces,
for each measured case, the rows of the environments and seeds the run
measured and keeps every other row, so a `--target` or `--seed` selection
rewrites only what it ran; a run that failed writes nothing and says so;
rows of a case the run did not measure stay, so after a case is renamed or
removed, delete the file first and let a run over the directory rebuild
it. With `--baseline` alone the run prints each case's delta against the
file: a mutate, control, settings or restart row at any change, a query,
show or list row past two requests or five percent, whichever is more, or
at a changed crash window, plus the rows the baseline lacks and, within
the measured environments and seeds, the rows the run lacks. The delta is
a report, never a failure. A baseline that cannot be read or parsed fails
the invocation, and its saved report says so.

`--target`, `--storage` and `--seed` only narrow declared executions; all supplied
filters must match. There are no environment IDs or runner format versions.
Reports identify each environment by its full declared parameters. Unknown selections
fail; a selected subset is recorded explicitly. A workspace-root build without
seeded Tokio refuses any selected DST environment. The required GQT CI context
owns both this unavailable-build check and the entire configured corpus; Test
Workspace explicitly excludes this separately tested package.

`--jobs <n>` is the number of worker processes the runner keeps in flight, a
positive integer given once; unless given it is the machine's available
parallelism, the corpus test's count. At 1 every execution runs on its own,
in declared order; from 2 a DST seed's two executions start together, and no
value starts more, since the runner takes its cases one after another. A
harness that already runs several runner processes at once passes `--jobs 1`,
or each of them starts two workers on the shared machine. At every value the
report follows the declared order: attempts are recorded in that order, and
a second execution in flight when the first ends in a worker error is
killed, reaped and reported not run. What can differ is how long the
executions take, and with it an outcome that depends on wall time. Each
worker starts with the file budget left at its own dispatch, so two
executions that overlap spend the budget once: a case whose executions fit
the budget only when they overlap times out at 1 and finishes from 2. Two
executions at once also share the machine, so a case that depends on wall
time (a concurrent block that ends as starved, a budget with little room)
can end differently from 2, and `--jobs 1` is the run to compare against.
Under `--trace` the
executions run one after the other at any value, since a trace file is made
when its worker starts. The corpus test takes no such flag: it has as many
worker slots as the machine has available parallelism, a case in flight holds
one, and a second execution starts beside the first only on a spare one, so
`--test-threads` at the CPU count leaves no spare and at half of it runs
every seed's two executions together.

The supervisor freezes the case bytes and selection before graph setup. Workers
consume that input rather than reopening the case. The executable digest and a
build-time source revision/content digest bind reproduction to the tested build.
Each worker verifies those identities. The supervisor hashes the executable once and
names the file it read to its workers, so a worker hashes it again only when it runs
from another file. Workers start with a cleared environment
and explicit pool/entropy settings, preserving no inherited fault configuration.

Every file invocation retains a JSON summary under workspace
`target/gqt-artifacts/` and prints its path and replay command; the corpus
test prints them, and a DST seed's `replay matched` line, for a failing case
alone, so a green run of the corpus is one line per case. Reports include
frozen inputs, environment/seed/attempt attribution, assertion evidence,
executed Arrow column types and rows, mutation counts, fault delivery, lifetime
events and DST main snapshots. Failed assertions retain actual evidence too.
Replay compares the recorded observations; it does not claim identical internal
I/O or complete unqueried graph state. A changed executable or mismatched report
fails. Direct-engine execution has no deterministic replay guarantee.

Case input, worker reports and the terminal summary each have a 16 MiB limit.
Observation collection also has a 100000-event limit; exceeding a bound fails
explicitly. Missing or unwritable reports fail the invocation. The file timeout
covers preflight and all selected worker attempts; overdue workers are killed
and reaped within a separate 250 ms containment allowance, one allowance for a
seed's two executions when both are in flight. Failure to confirm
containment stops further dispatch and retains the worker context. Remaining
attempts are accounted for when execution cannot continue. The supervisor uses
synchronous local-file reads and report writes; these host I/O operations are
not interruptible by its worker deadline.

For case invocations, `OMNIGRAPH_GQ_BLESS` accepts `1` to enable rewriting;
unset, empty, or `0` leaves it disabled. Other values, including non-UTF-8
values, produce an `invalid_case` report before execution or rewriting.
Replay ignores this variable and refuses saved blessing invocations.

`OMNIGRAPH_GQ_SECOND_PUBLISHER` names the catalog implementation the graphs a
direct or DST worker creates are born on: `off`, empty or unset for the
binary's own stamp, the `__manifest` chain; `graph_log` for the graph log,
which the worker selects by configuring the process's catalog format as the
log before it opens a graph, so every publication of a graph it creates is one entry under
`__log/entries/` below the graph root, committed through the first writer's
loop in place of a `__manifest` version, and every read of the catalog is the
log reader's. The log's writes and reads go through the engine's own store, so
a case's request counts and its `--- expect requests` rows are the log's under
`graph_log` and the chain's under `off`; a case whose counts differ between the
two names the implementation it counts (`# catalog:`, above) and is not run
under the other. It is an input of the runner and not a setting: a case cannot
`set` it or choose it.

Invocation reports freeze a value other than `off` in the worker input, and
replay uses the recorded value; an input without the field means `off`, so the
input digest of an `off` run is unchanged. Under `graph_log` a worker also
installs a forwarding reader on the engine's reader seam, the one place the
coordinator's reads of catalog rows get their reader, so every such read and
every freshness probe is counted; a case whose rows all come from the
publisher's acknowledged image reads no row through it, so the count is
evidence and not a verdict, and it rides the report's measurements, outside
the replay comparison, since how many scans the coordinators of a free-running
block make follows their interleaving. Each worker report carries one
`second_publisher` evidence row with the value, the count of log entries the
worker's publications appended and saw acknowledged (the genesis entry of
every graph it created among them; an entry whose acknowledgement was lost and
not read back is not counted) and the number of failures, then one
`second_publisher_finding`
row per failure with its code and its detail. The one failure: a case whose
inline seed loaded rows and appended no entry, `environment_changed`, so the
job cannot pass with the variable unread. It names the result of a case that
was otherwise green; a case that already failed for another reason keeps that
result, and the failure stays in its evidence. A served case is refused: its
executions reach the engine through a server's routes, and no count is defined
for them. So is a case run in process. Any other value, non-UTF-8 values
included, produces an `invalid_case` report before workers start, including on
replay.

A graph's catalog is fixed when it is created and no stamp in the store names
it, so the runner looks before any worker starts: a local root with an entry
under `__log/entries/` was born on the graph log. Under `graph_log`, `--store`
takes such a root, on the direct engine or read through under
`omnigraph-engine-dst`, and with `--base` the base must be one; every other
root is `invalid_case`, a bucket root included, since the runner looks in a
`file://` directory alone. Under `off` a local `--store` or `--base` root born
on the log is `invalid_case` too, and the message names the input to run it
under; a bucket root is not looked at, so one born on the log fails when its
graph is opened. A fixture store holds bases of both catalogs: the catalog is a
term of a base's key, and the runner checks that the base it acquired holds log
entries exactly when the worker runs on the log.

`OMNIGRAPH_GQ_BLESS=1` is supported only for a case declaring one direct-engine
environment. A subset selection cannot bless a multi-environment case. It rewrites a failing row or shape expectation and still returns
failure until a subsequent run confirms it. DST cannot bless. The legacy
`OMNIGRAPH_GQ_CASE_TIMEOUT_SECS` helper applies to library mechanism tests;
file invocations refuse that ambient override and take their timeout from the
runner section. Ambient fault, entropy and pool overrides also refuse
admission, including replay, as does a set settings variable
(`OMNIGRAPH_RRF_PLAN`, `OMNIGRAPH_MERGE_LINEAGE`,
`OMNIGRAPH_ANN_NPROBES`, `OMNIGRAPH_LOAD_CONCURRENCY`,
`OMNIGRAPH_TRAVERSAL_WORK_LIMIT`, `OMNIGRAPH_HISTORY_RELEASE_BYTES`) and the retired
`OMNIGRAPH_TRAVERSAL_MODE`, which names no setting any more. A case session
never reads the environment, so neither variable decides anything; the refusal keeps a stale
one in a CI environment from being mistaken for a live control, and keeps the
retired name from lingering. A case that must run one value writes it in a
`set` step.

## Shared execution library

`omnigraph-gqt-core` owns the format, ordinary execution and expectation checks.
It runs over a supplied `Session` and uses an explicit host for observations
and operation boundaries. The GQT runner owns process isolation, discovery,
DST scheduling, reference comparisons and measurement reports.

Run both packages to include the shared format and executor tests:

```bash
cargo test -p omnigraph-gqt -p omnigraph-gqt-core --locked
```

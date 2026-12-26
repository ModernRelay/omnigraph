---
name: omnigraph
description: Operate Omnigraph graphs and deployments. Use for first-time setup and onboarding, `.pg` schemas, `.gq` queries, Omnigraph CLI commands, `file://`/`s3://`/`az://`/`gs://` graph URIs, `cluster.yaml`, operator config, bearer-authenticated servers, graph-backed knowledge or memory, Blob values, embeddings, branches, commits, and change feeds. Apply especially before schema changes, bulk loads, and retries after uncertain remote outcomes.
license: MIT (see LICENSE at repo root)
compatibility: Covers the current CLI and server with HTTP contract 1, graph storage v20, schema IR v5 and cluster ledger v5. Upgrade the CLI, server and HTTP integrations together.
metadata:
  author: ModernRelay
  version: "0.19.0"
  repository: https://github.com/ModernRelay/omnigraph
---

# Operating Omnigraph

Omnigraph is a typed graph database with Git-style branches. A `.pg` schema
declares node and edge types, `.gq` files hold named queries and mutations, and
the `omnigraph` CLI runs everything. This page is the working set, condensed.
Every section ends with the file that holds the rest; print one with
`omnigraph skill show references/<file>.md`.

| For | Read |
|---|---|
| Setting up for a new user: install, first graph, next steps | `references/onboarding.md` |
| `.pg` syntax, types, constraints; `schema plan`/`apply` | `references/schema.md` |
| Designing or reviewing a schema | `references/schema-design.md` |
| `.gq` reads, traversal, aggregates, mutations, grammar; rewriting a source written before Omnigraph 0.19.0 | `references/queries.md` |
| `mutate` or `load`, load modes, review branches | `references/data.md` |
| Commits, history, diffs, change feeds | `references/changes.md` |
| Full-text and vector search, embeddings | `references/search.md` |
| Blob values | `references/blobs.md` |
| Targets, storage URIs, operator config, credentials | `references/targets.md` |
| Every command, flag and output format | `references/commands.md` |
| `cluster.yaml`, deploy, serve; HTTP server and policy | `references/cluster.md`, `references/server-policy.md` |
| Stored queries and aliases | `references/stored-queries.md`, `references/aliases.md` |
| Timeouts, 504s and safe retries | `references/remote-ops.md` |
| One host: memory, threads, scratch, indexes after a load, one server for many graphs, local S3, bulk load | `references/one-machine.md` |
| Upgrades and storage formats | `references/migrations.md` |
| An error message and its fix | `references/gotchas.md` |

## The working loop

1. Look first: `omnigraph schema show --target ./graph.omni` prints the graph's
   schema; `omnigraph <command> --help` prints a command's flags.
2. Write queries in a `.gq` file and lint after every edit:
   `omnigraph lint --query q.gq --target ./graph.omni` (or `--schema schema.pg`).
3. Run reads with `omnigraph query <name> --query q.gq --params '<json>' --target ./graph.omni`,
   writes with `omnigraph mutate <name> --query m.gq --params '<json>' --target …`, and
   bulk JSONL with `omnigraph load --mode …`.
4. Check the result with a read that does the counting and filtering itself,
   not with `grep`, `sort` or `wc` on its output or on an export. How many
   `WorksOn` edges each project has, and their hours:

   ```bash
   omnigraph query -e 'query check() {
       match { $j: Project, $p $w:worksOn $j }
       return { $j.slug, count($w.@id) as edges, sum($w.hours) as hours }
       order { $j.slug }
   }' --target ./graph.omni
   ```

   Add `--format json` to a read for machine output.

`--target ./graph.omni` addresses a local graph directly; a bare name resolves
from the operator config (`references/targets.md`). Pass values with `--params`; never
paste them into query text.

## Schema (`.pg`)

```pg
// comments are //, never #
node Person {
    slug: String @key                         // identity: one value per node
    name: String
    role: enum(engineer, designer, manager)   // enums are inline only
    level: I32?                               // ? = optional (nullable)
    tags: [String]?                           // lists hold scalars only
    joined: Date
    email: String? @unique
}

node Team {
    slug: String @key
    name: String
}

node Project {
    slug: String @key
    title: String
    description: String @index                // @index enables full-text search
}

edge MemberOf: Person -> Team @card(0..1)     // at most one team per person
edge Owns: Team -> Project
edge Mentors: Person -> Person
edge WorksOn: Person -> Project {             // declared PascalCase
    hours: I32                                // edge properties go in the body
}
```

- Types: `String Bool I32 I64 U32 U64 F32 F64 Date DateTime Blob`, `Vector(N)`,
  lists `[T]`, optional `T?`. There is no `Int`.
- No standalone `enum` blocks and no lists of enums. `_`-prefixed names are
  reserved; `from` and `to` are reserved on edges.
- Constraints: `@key`, `@unique`, `@index`; in a type's body `@unique(a, b)`,
  `@range(prop, 0..10)`, `@check(prop, "regex")`; on an edge `@card(min..max)`
  and `@unique(@src, @dst)`. A node an edge's `@card` minimum requires must
  arrive in the same load or mutation as that edge.
- `@key(@src, @dst)` in an edge body keys the edge by its pair: an `insert`
  of a stored pair is `key_conflict`, and `upsert` or `replace` writes it.
- Create a graph: `omnigraph init --schema schema.pg ./graph.omni`.

More: `references/schema.md`; for design choices, `references/schema-design.md`.

## Read queries (`.gq`)

```gq
query team_contributors($team: String) {
    match {
        $t: Team { slug: $team },     // braces: the binding and `$t.slug = $team`
        $t owns $proj,                // edge Owns, written lowerCamelCase
        $p worksOn $proj, $p.level >= 3   // commas; tests are elements
    }
    return distinct { $p.name }
    order { $p.name }
    limit 50
}
```

- Every block is a named `query`, even with no parameters: `query q() { … }`.
  A read is `match { … }`, then `return`; `order` and `limit` are
  optional, and `limit` takes a number or a parameter.
- `match` holds comma-separated elements, run in written order: bindings
  `$x: Type`, triples, blocks and tests (`$p.level > 3`). A `where` (`Q025`),
  `$t: Team { slug: $team }` and `not { … }` are refused, each with its fix.
- Filters: `=`, `!=`, `<`, `>`, `<=`, `>=`, `contains($p.name, "an")`,
  `starts_with($p.name, "A")`, `in` (a list parameter `$slugs: [String]` or
  literal, or `"rust" in $p.tags` on a list property), `is null`,
  `is not null`, combined with `and`, `or`, `not` and parentheses. A
  comparison with a null is null and drops the row, so keep nulls
  explicitly: `not ($p.level > 3) or $p.level is null`. `= null` is refused;
  write `is null`.
- Traversal: a triple is written source first, as its edge is declared
  (`$p worksOn $j`), whichever end is bound: it also finds a project's people
  from `$j`, and `$j worksOn $p` is refused (`T82`). Chain triples for more
  hops. Bounded hops `$m mentors{1,3} $p` and undirected `$a <mentors> $b`
  need the same node type at both ends. `$a (knows | likes) $b` follows
  either type. Bindings that no triple joins are refused (`T81`).
- Edge properties: bind the edge with `$name:`, as in `$p $w:worksOn $j`, then
  use `$w.hours` in filters, `return`, `order` and aggregates. A bound traversal
  returns one row per edge.
- Blocks: `not exists { $p worksOn $_ }` (no match), `exists { … }`, and
  comparisons on a block's count or aggregate:
  `count { $t: Team, $p memberOf $t } >= $least`. A block binds every name
  new to it (`T84`); a name from the enclosing read correlates.
- Aggregates: `count`, `sum`, `avg`, `min`, `max`, grouped by the other
  returned fields: `return { $t.name, count($p) as $members } order { $members desc }`.
  Use `count(distinct $x)` or `return distinct { … }` for distinct rows.
- Output columns are named `p.name` unless aliased with `as`; names must be
  distinct.
- Identity is `$p.@id` (edges: `@src`, `@dst`); `$p.id` means a user property.
- Literals: `date("2026-04-29")`, `datetime("2026-04-29T10:00:00Z")`, `now()`.
  In `--params`, dates are ISO strings.
- Run a file's query: `omnigraph query <name> --query q.gq --params '{"team":"t-web"}' --target ./graph.omni`.
  Run an inline one: `omnigraph query -e 'query q() { … }' --target …`.

More: `references/queries.md` (traversal, blocks, grammar facts, rewriting a
source written before Omnigraph 0.19.0), `references/search.md`.

## Mutations

```gq
query add_member($slug: String, $name: String, $role: String, $joined: Date, $team: String) {
    insert Person { slug: $slug, name: $name, role: $role, joined: $joined }
    insert MemberOf { @src: $slug, @dst: $team }     // edge: endpoint keys
}
query log_hours($p: String, $j: String, $h: I32) {
    insert WorksOn { @src: $p, @dst: $j, hours: $h } // edge properties inline
}
query set_level($slug: String, $level: I32) {
    match { $x: Person, $x.slug = $slug }       // select, then write
    update $x set { level: $level }
}
query leave_teams($slug: String) {
    match { $m: MemberOf, $m.@src = $slug }     // edges by endpoint
    delete $m
}
query remove_person($slug: String) {
    match { $x: Person, $x.slug = $slug }
    delete $x                                        // its edges go too
}
```

- There is no `mutation` keyword: a write is a named `query` whose body ends
  in write statements. `insert`, `upsert` and `replace T { … }` stand alone;
  `update $x set { … }` and `delete $x` follow a `match { … }` that
  selects `$x`, as a read's does. Run it with `omnigraph mutate`, not `query`.
- One intent per statement: `insert` creates and refuses an existing key
  (`key_conflict`); `upsert` creates, or sets only the properties it names;
  `replace` creates, or writes the whole row (an omitted nullable property
  becomes null). `upsert` and `replace` are safe to retry; a retried `insert`
  whose first attempt landed fails.
- One mutation query holds inserts, upserts, replaces and updates, or deletes,
  never both (`T76`, which lint reports). Use two mutations.
- `insert` and `replace` give every non-nullable property (`T12`).
- An unkeyed edge inserted twice is two edges; an edge type created with
  `@key(@src, @dst)` is keyed by its pair, and identical keyed writes on two
  branches converge on merge.
- `update` changes properties, never a `@key` value or an edge's endpoints:
  insert the node under the new key with its edges, then delete the old node,
  as two mutations.

More: `references/queries.md` (Mutations), `references/data.md`.

## Loading data (JSONL)

```jsonl
{"type":"Person","data":{"slug":"ivan","name":"Ivan","role":"designer","joined":"2026-10-01"}}
{"edge":"WorksOn","from":"ivan","to":"p-site","data":{"hours":15}}
```

```bash
omnigraph load --data f.jsonl --mode replace --target ./graph.omni
```

- `--mode` is required and names the write statement each record runs:
  `insert` refuses an existing ID; `upsert` sets the properties a record
  names; `replace` writes each record's row whole; `overwrite` replaces every
  node and edge type that appears in the file.
- Keyed nodes get their identity from `@key`; `data` holds only declared
  properties. Re-running a file duplicates unkeyed edges unless each
  edge line carries a stable top-level `"id"` (or the edge type has
  `@key(@src, @dst)`).
- `Date` is `"YYYY-MM-DD"`; `DateTime` is ISO 8601 to the millisecond.
- `load --check` validates without writing. For remote checks, upgrade the CLI
  and server together. Never fall back to a write route if the check fails.
- `load --from main --branch review/x` forks a review branch and loads into it.
  CSV loads are a `load csv` statement run with `mutate`.

More: `references/data.md`.

## Changing a schema

```bash
omnigraph schema show --target ./graph.omni > next.pg     # edit next.pg
omnigraph schema plan --schema next.pg --target ./graph.omni --json
omnigraph schema apply --schema next.pg --target ./graph.omni
```

- Always plan before apply. Apply runs only when `main` is the only branch:
  delete merged branches first.
- Rename with `@rename_from(title)` on the new name; that keeps the data.
- Applied in place: new nullable properties and types, `@index`, a node
  `@unique`, new enum values, wider `@card`, renames, drops, and `T?` → `T`
  once every row has a value.
- A required property on a populated type takes three steps: add it as `T?`
  and apply, fill it with `update` or `load --mode upsert`, then make it `T`
  and apply.
- Refused, and needing a rebuild: changing `@key`, narrowing enums, adding
  `@range`, `@check` or an edge `@unique` to an existing type.
- A cluster-managed graph changes through `omnigraph cluster apply`, not
  `schema apply`.

More: `references/schema.md`.

## Branches and history

```bash
omnigraph branch create review/x --target ./graph.omni
omnigraph load --data f.jsonl --mode insert --branch review/x --target ./graph.omni
omnigraph branch merge review/x --into main --target ./graph.omni
omnigraph branch delete review/x --target ./graph.omni
```

- Reads and writes take `--branch`; merging leaves the branch in place until
  deleted.
- `load` and `mutate` take `--from <base>` to create a missing `--branch`
  with the write, so a task that never writes creates no branch
  (`references/changes.md`).
- History: `omnigraph commit list --target ./graph.omni --json` lists commits
  newest first; `omnigraph query … --snapshot <graph_commit_id>` reads the graph
  as of one. `omnigraph diff` compares two branches or commits.

More: `references/changes.md`, `references/data.md`.

## Search

- Full text: `match_terms($d.description, terms($q, mode: any))` as a test
  (`mode: all` for every term, `max_edits: 2` to tolerate typos); the
  property needs `@index`. `search`, `match_text` and `fuzzy` are refused,
  each with its `match_terms` fix.
- A ranking is a relation drawn with `from`, never a call in `order`: name the
  population, `let $pop = { match { $d: Project } return { $d } }`, then
  `from bm25($pop, $d.description, $q) as $score` and `order { $score desc }`;
  `from nearest($pop, $d.embedding, $v, k: 10) as $distance` and
  `order { $distance }`; `rrf(…)` fuses rankings `as $score`. `nearest`
  needs `k:`.
- `@embed` does not fill vectors; `omnigraph embed` generates them offline.

More: `references/search.md`.

## Blobs

A `Blob` property takes `"base64:<payload>"` or an external URI in params and
JSONL, is never returned by `return { $n }`, and is read and written with
`omnigraph blob stat|get|put|clear`. More: `references/blobs.md`.

## Servers, clusters and remote targets

- The server serves clusters only: `cluster.yaml` declares graphs, schemas,
  queries and policies; `omnigraph cluster plan` then `cluster apply`
  converges it; `omnigraph-server --cluster .` serves it. More: `references/cluster.md`,
  `references/server-policy.md`.
- Remote graphs are reached through registered targets; agents connect with
  `omnigraph mcp --target NAME`. More: `references/targets.md`.
- On a server, `omnigraph query <name> --target NAME` runs the stored query of
  that name (the verb asserts read or write: a stored mutation runs with
  `mutate`), and `omnigraph alias NAME` runs an operator alias. More:
  `references/stored-queries.md`, `references/aliases.md`.

## The Seven Rules

1. **Lint before commit** — `omnigraph lint --schema schema.pg --query queries/foo.gq` validates both sides against each other. No running repo required.
2. **Plan before apply** — never run `schema apply` without a successful `schema plan` first. Apply is destructive; plan is free. (Cluster mode has the same rule with different verbs: `cluster plan` before `cluster apply` — the plan embeds the engine's real migration steps.)
3. **Branches are for data; apply is for schema** — review bulk data loads on a feature branch then merge. Schema changes go straight to `main`: in cluster mode edit the `.pg` and run `cluster apply` (a server target deploys without restart; a direct root target requires stopped serving; a direct `schema apply` **refuses** a cluster-managed graph); for the managed service commit, `cluster push --target managed`, `cluster plan --target managed --rev <rev>`, then `cluster apply --target managed --plan <preview-id>`; `schema plan`/`apply` is for a non-cluster store.
4. **Pick the right write command** — `mutate` for edits (typechecked, parameterized); `load` for bulk JSONL, local **or** remote, with a **required** `--mode` (`insert` strict · `upsert` patch · `replace` whole row · `overwrite` replaces only the node/edge types represented in the batch). `load --from <base>` forks a review branch in one shot; bare `load` needs an existing target branch.
5. **Parameterize everything** — never string-interpolate values into `.gq` bodies or `--params`. Declare `$var: Type` and pass via `--params`.
6. **Expose agent reads as aliases** — aliases decouple a read operation name
   from its stored-query implementation. Aliases are read-only; invoke a served
   stored mutation with `omnigraph mutate <name> --target ...`.
7. **Treat a lost remote response as unknown** — an effectful data mutation or load returns its exact commit, but a proxy can return 504 after publication. Branch statements have different outcome/receipt semantics. On timeout, reconcile the intended effect and relevant history before replay. More: `references/remote-ops.md`.

## CLI Reference (condensed)

`omnigraph version` prints the CLI version, the HTTP contract (`1`) and the
storage format, `internal-schema 20 (serves v20 to v20)`. This build requires
schema IR v5 and cluster ledger v5. For incompatible data, see
`references/migrations.md` before switching binaries.
Use `omnigraph formats --json` to list the versions this binary reads and
writes by operation without a target, operator configuration or credentials.
Commands that select a target print it on stderr and results on stdout.

| Family | Operations and applicability |
|---|---|
| Engine inventory | `catalogue -e '<gq>'` or `catalogue --query file.gq`, optionally `--json`; local, without operator configuration, credentials or storage |
| Data | `query`, `mutate`, `load --mode insert\|upsert\|replace\|overwrite`, `branch`, `commit`, `snapshot`, `export`, `blob`, `diff`, `changes`; direct or served targets |
| Managed data | `graphs list` and common served graph commands, subject to endpoint capabilities and policy; no direct maintenance fallback |
| Direct schema | `schema plan`; `schema apply` requires a standalone graph target |
| Maintenance | `optimize` on a direct target, or on a cluster server as a recorded operation; `index build`, `index rebuild --kind full-text`, `cleanup` direct only |
| Source-only | `cluster validate --config DIR`; no backend target. `lint` takes `--schema FILE` or a graph `--target`, plus `--query FILE` |
| Root control | `queries list/validate`, `policy validate/test/explain`, `cluster observe/force-unlock`; direct root targets; `queries list` also reads one served graph |
| Deployment | `cluster plan/apply --config DIR` on a direct root or server; `cluster status` uses only the target |
| Managed account | `cluster create/list`, `organization list`, `organization members/invitations/m2m-applications`; `--profile NAME` |
| Managed cluster | `cluster members/pull/push/plan/apply/status/operation/history/cancel/token/delete/undo-delete`; complete cluster target |
| Local configuration | `config validate/rename-profile/rename-target/recover-rename`, `target list/inspect/add/refresh/remove`, `skill export/show`, `formats`, `version`, `embed`; `alias NAME` owns its target and graph |
| Authentication | `login --create-profile NAME`, `login --profile NAME`, or `logout --profile NAME` for platform sessions; `credentials set/status/remove/export` requires explicit profile or standalone target |
| Access | `access [--branch B [--target-branch T]]`; the actor and the actions the graph's policy grants it, from a server or managed target's access route or, for a direct graph or root target, the installed policy; catalogue targets refuse |
| Agent MCP | `mcp --target NAME [--graph G] [--write]` relays an agent's stdio MCP to an existing server or managed target's `/mcp` with that target's credential, bound to one graph, read-only tools unless `--write` (the server's policy still decides every call); a cancelled write gets no answer and may still have landed; direct targets refuse |
| Studio | `studio --target NAME [--graph G] [--json]` opens Omnigraph Studio on a graph of a server or managed target through an `omnigraph-studio://graph` link and prints it, sending no request; the graph is `--graph`, else `default_graph`, else it refuses `graph_required`; direct targets refuse; without Studio it refuses `studio_unavailable` |

`init --schema schema.pg ./graph.omni` is the one command that takes its graph
address as a positional argument. Other graph commands use `--target`. Every
command and flag: `references/commands.md`. Targets, storage and credentials: `references/targets.md`.

## Common gotchas

| Trap | Symptom | Fix |
|------|---------|-----|
| `#` comments in `.pg` | `parse error: expected schema_file` | Use `//` |
| Standalone `enum Foo { ... }` block | `parse error: expected EOI or schema_decl` | Inline: `kind: enum(a, b)` |
| `[Category]` (list of enum) | compile error | Use `[String]`; lists must contain scalars |
| `mutation` keyword or wrapper in `.gq` | `Q009` (`mutation` is not a declaration keyword), or a parse error at its `{` | Use `query <name>(...) { insert T { ... } }` |
| Habits from other languages: a `where`, a comparison in a binding's braces (`$d: Doc { year >= 2025 }`), `not { … }`, elements without commas, a write's bindings written without `match { }` | `Q025`, `Q027`, `Q012`, `Q016`, `Q013` | `match { $p: Person { name: $n }, $p knows $q, $d: Doc, $d.year >= 2025, not exists { … } }`; property braces hold equalities only; each diagnostic prints the fix |
| `update T set { … } where …`, `delete T where …` | `Q008` | `match { $x: T, $x.prop = $v }  update $x set { … }` / `delete $x`; the diagnostic prints it |
| Mixing `delete` with `insert`/`upsert`/`replace`/`update` in one query | `T76` | Split into two mutations |
| `insert` of a key that exists | `key_conflict`; nothing published | `upsert` to set the named properties, `replace` to write the whole row |
| Missing required field in `insert` | ``T12: insert for `X` must provide non-nullable property `Y` `` | Accept the param in the mutation signature |
| `$p.id`, `id: $v` for identity | ``T6`` (read): ``type `Person` has no property `id`; the system identity is `$p.@id` ``; ``T11`` (write): ``…; the engine assigns system identity`` (a failing stored-query registry quarantines its graph) | Use `$p.@id`, `$e.@src`/`@dst`, `$x.@id = $v`; `id` means a declared user property |
| `omnigraph load` without `--mode` | `the following required arguments were not provided: --mode <MODE>` | Pass `--mode insert\|upsert\|replace\|overwrite` — there is no default (overwrite is destructive, so it is never implicit). Address direct storage or a served graph |
| Re-running a `--mode replace` load with unkeyed edges | duplicate edges | Supply stable top-level edge `id`s, or declare `@key(@src, @dst)` when creating the edge type |
| `schema apply` with feature branches open | `schema apply requires a graph with only main` | Delete them (`merge --delete-branch` or `branch delete`); a merge alone leaves the branch live |
| Adding non-nullable property without backfill | unsupported migration | Add it optional → backfill → promote `T?` → `T`; the promotion is refused, changing nothing, while a stored row holds a null (OG-MF-104) |
| `order { nearest(...) }`, `bm25(...)`/`rrf(...)` in `order` or `return` | `T65` | Draw the ranking with `from … as $score` (`as $distance` for `nearest`) and order by it; the diagnostic prints the fix |
| `nearest(…)` without `k:` | `T17` | Add the window, `nearest($pop, $d.embedding, $q, k: N)`; `limit` is a separate cut of the rows |
| Bare `src`/`dst` in an edge constraint | offline `lint` passes; `init`/`schema plan` fail `unknown property reference 'Knows.src'; the system field is '@src'` | Put `@unique(@src)` inside the edge body; `src` means a declared user property |
| `omnigraph schema apply` / `init` on a cluster-managed graph | refused — bypasses the cluster ledger | Evolve cluster graphs via `omnigraph cluster apply --target ROOT --config .`; `schema apply`/`init` are for a non-cluster store |

Every known trap, by error message: `references/gotchas.md`.

## What to commit

Commit `schema.pg`, `queries/*.gq`, `cluster.yaml`, seed data, `README.md`,
`AGENTS.md` and a `CLAUDE.md` whose only line is `@AGENTS.md`. Ignore
`.env.omni` (credentials), `.claude/`, `*.omni/`, `__cluster/` and `graphs/`.
The project's `AGENTS.md` says where files live and which target holds what:
onboarding step 8 lists its sections.

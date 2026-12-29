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
| `.gq` reads, traversal, aggregates, mutations, grammar | `references/queries.md` |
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
       match { $j: Project  $p $w:worksOn $j }
       return { $j.slug, count($w.@id) as edges, sum($w.hours) as hours }
       order { $j.slug }
   }' --target ./graph.omni
   ```

   Add `--format json` to a read for machine output.

`--target ./graph.omni` addresses a local graph directly; a bare name resolves
from the operator config (`references/targets.md`). Pass values with `--params`; never
paste them into query text.

## Ask before you destroy

These remove data or history that no Omnigraph command brings back. Before
running one, show the user the target and exactly what goes, and wait for a
yes to that operation. A request that already named both is that yes; a request
to deploy, tidy up or fix an error is not.

| Operation | What goes | Look first |
|---|---|---|
| `cluster apply` when the plan deletes a graph | The graph's root: every branch, all history, managed Blobs. Renaming a graph ID in `cluster.yaml` does this too | `cluster plan --json`: a `changes` entry with `"operation": "delete"` and `delete_root` (managed target: under `data.native_plan`) |
| `cluster delete` | A managed cluster and its graphs, once the undo window closes (one day by default; `--retention-seconds 0` leaves none) | `cluster status` |
| `cleanup --confirm` | History outside `--keep` and `--older-than` | `cleanup` without `--confirm` prints the policy; `commit list` |
| `branch delete` of unmerged work | The commits only that branch reaches | `branch diff` |
| `commit drop` | An unpublished proposal, or a snapshot and every snapshot built on it | `commit show`, `commit list --unattached` |

- Ask too before `load --mode overwrite`, a broad `delete` on a shared branch,
  or an apply whose plan drops a type or property. History keeps the old data
  only until `cleanup`; for data, prefer a review branch (`references/data.md`).
- `--yes` and `--confirm` record consent; they are not the consent. Pass one
  when the user asked for that operation, or when nothing is lost (a merged or
  not-ready branch). Never add one only to get past a refusal. Most commands
  do not refuse on a local target, and `cluster apply` and `cluster delete`
  never do: the table applies there too.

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
- `@key(@src, @dst)` in an edge body lets `upsert` address the pair.
- Create a graph: `omnigraph init --schema schema.pg ./graph.omni`.

More: `references/schema.md`; for design choices, `references/schema-design.md`.

## Read queries (`.gq`)

```gq
query team_contributors($team: String) {
    match {
        $t: Team { slug: $team }      // inline property filter
        $t owns $proj                 // edge Owns, written lowerCamelCase
        $p worksOn $proj
        $p.level >= 3                 // other filters are lines in match
    }
    return distinct { $p.name }
    order { $p.name asc }
    limit 50
}
```

- Every block is a named `query`, even with no parameters: `query q() { … }`.
  A read has `match` and `return`; `order` and `limit` are optional, and
  `limit` takes a literal number.
- Filters: `=`, `!=`, `<`, `>`, `<=`, `>=`, `contains` (substring, or list
  membership), `starts_with`, `in` (a list parameter `$slugs: [String]` or
  literal), `is null`, `is not null`, combined with `and`, `or`, `not` and
  parentheses. A comparison with a null is null and drops the row, so keep
  nulls explicitly: `not ($p.level > 3) or $p.level is null`. There is no
  `null` literal.
- Traversal: reverse a direction by swapping the variables (`$p worksOn $j`
  finds a project's people from `$j`). Chain lines for more hops. Bounded hops
  `$m mentors{1,3} $p` and undirected `$a <mentors> $b` need the same node type
  at both ends. `$a (knows | likes) $b` follows either type.
- Edge properties: bind the edge with `$name:`, as in `$p $w:worksOn $j`, then
  use `$w.hours` in filters, `return`, `order` and aggregates. A bound traversal
  returns one row per edge.
- Blocks: `not { $p worksOn $_ }` (no match), `exists { … }`, and comparisons
  on a block's count or aggregate: `count { $p memberOf $t } >= $least`.
- Aggregates: `count`, `sum`, `avg`, `min`, `max`, grouped by the other
  returned fields: `return { $t.name, count($p) as members } order { members desc }`.
  Use `count(distinct $x)` or `return distinct { … }` for distinct rows.
- Output columns are named `p.name` unless aliased with `as`; names must be
  distinct.
- Identity is `$p.@id` (edges: `@src`, `@dst`); `$p.id` means a user property.
- Literals: `date("2026-04-29")`, `datetime("2026-04-29T10:00:00Z")`, `now()`.
  In `--params`, dates are ISO strings.
- Run a file's query: `omnigraph query <name> --query q.gq --params '{"team":"t-web"}' --target ./graph.omni`.
  Run an inline one: `omnigraph query -e 'query q() { … }' --target …`.

More: `references/queries.md` (traversal, blocks, grammar facts), `references/search.md`.

## Mutations

```gq
query add_member($slug: String, $name: String, $role: String, $joined: Date, $team: String) {
    insert Person { slug: $slug, name: $name, role: $role, joined: $joined }
    insert MemberOf { from: $slug, to: $team }       // edge: endpoint keys
}
query log_hours($p: String, $j: String, $h: I32) {
    insert WorksOn { from: $p, to: $j, hours: $h }   // edge properties inline
}
query set_level($slug: String, $level: I32) {
    update Person set { level: $level } where slug = $slug
}
query leave_teams($slug: String) {
    delete MemberOf where @src = $slug               // edges by endpoint
}
query remove_person($slug: String) {
    delete Person where slug = $slug                 // its edges go too
}
```

- There is no `mutation { }` wrapper: a write is a named `query` whose body is
  `insert`, `upsert`, `replace`, `update` or `delete`. Run it with `omnigraph mutate`, not `query`.
- Run deletes separately from inserts, upserts, replacements and updates. Lint
  does not catch a mix; `mutate` refuses it. Use two mutations.
- An `insert` gives every non-nullable property (lint error `T12`).
- `insert` creates only. A repeated key fails. An unkeyed edge inserted
  twice creates two edges.
- With `@key`, `upsert` changes only supplied properties on a match and
  `replace` writes the entire row, clearing omitted nullable properties
  including vectors and Blobs. Both create on a miss and then require every
  required property. Explicit null clears a nullable property.
- To change a keyed edge use `upsert`. Delete and reinsert an unkeyed edge.
  An `update` cannot change
  a `@key` value: insert the node under the new key with its edges, then
  delete the old node, as two mutations.

More: `references/queries.md` (Mutations), `references/data.md`.

## Loading data (JSONL)

```jsonl
{"type":"Person","data":{"slug":"ivan","name":"Ivan","role":"designer","joined":"2026-10-01"}}
{"edge":"WorksOn","from":"ivan","to":"p-site","data":{"hours":15}}
```

```bash
omnigraph load --data f.jsonl --mode replace --target ./graph.omni
```

- Choose a mode on every load or check. Use `append` for strict creation,
  `upsert` for partial keyed records, `replace` for complete records by id,
  and `overwrite` to rebuild the types present in the input. `merge` was
  retired. Use `replace` for its previous whole-row behavior.
- Keyed nodes get their identity from `@key`; `data` holds only declared
  properties. Re-running a `replace` file duplicates unkeyed edges unless each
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
- Rename with `@rename_from("title")` on the new name; that keeps the data.
- Applied in place: new nullable properties and types, `@index`, a node
  `@unique`, new enum values, wider `@card`, renames, drops, and `T?` → `T`
  once every row has a value.
- A required property on a populated type takes three steps: add it as `T?`
  and apply, fill it with `update` or a keyed `load --mode upsert`, then make it `T`
  and apply.
- Refused, and needing a rebuild: changing `@key`, narrowing enums, adding
  `@range`, `@check` or an edge `@unique` to an existing type.
- A cluster-managed graph changes through `omnigraph cluster apply`, not
  `schema apply`.

More: `references/schema.md`.

## Branches and history

```bash
omnigraph branch create review/x --target ./graph.omni
omnigraph load --data f.jsonl --mode append --branch review/x --target ./graph.omni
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

- Full text: `search($d.body, $q)` or `match_text($d.body, $q)` in `match`; the
  property needs `@index` (or a one-property `@key`). `fuzzy(…)` exists but
  matches nothing under the default tokenizer today, so do not use it to
  tolerate typos.
- Ranking goes in `order`: `bm25($d.body, $q)`, `nearest($d.embedding, $v)`
  or `rrf(…)`. `nearest` and `rrf` need `limit N`.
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
2. **Plan before apply** — never run `schema apply` without a successful `schema plan` first. Apply is destructive; plan is free. (Cluster mode has the same rule with different verbs: `cluster plan` before `cluster apply` — the plan embeds the engine's real migration steps. If it deletes a graph, stop: see [Ask before you destroy](#ask-before-you-destroy).)
3. **Branches are for data; apply is for schema** — review bulk data loads on a feature branch then merge. Schema changes go straight to `main`: in cluster mode edit the `.pg` and run `cluster apply` (a server target deploys without restart; a direct root target requires stopped serving; a direct `schema apply` **refuses** a cluster-managed graph); for the managed service commit, `cluster push --target managed`, `cluster plan --target managed --rev <rev>`, then `cluster apply --target managed --plan <preview-id>`; `schema plan`/`apply` is for a non-cluster store.
4. **Pick the right write command** — `mutate` for edits (typechecked, parameterized); `load` for bulk JSONL, local **or** remote, with a **required** `--mode` (`upsert` partial · `replace` whole row · `append` strict-insert · `overwrite` replaces only the node/edge types represented in the batch). `load --from <base>` forks a review branch in one shot; bare `load` needs an existing target branch.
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
| Data | `query`, `mutate`, `load --mode overwrite\|append\|upsert\|replace`, `branch`, `commit`, `snapshot`, `export`, `blob`, `diff`, `changes`; direct or served targets |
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
| `mutation { ... }` wrapper in `.gq` | `parse error: expected query_file` at line 1 | Use `query <name>(...) { insert T { ... } }`; there is no top-level `mutation` keyword |
| Mixing `delete` with another kind of write in one query | lint passes; `mutate` fails "mixes deletes with inserts, upserts, replacements or updates" | Split into two mutations (D₂ rule) |
| Missing required field in `insert` | ``T12: insert for `X` must provide non-nullable property `Y` `` | Accept the param in the mutation signature |
| `$p.id`, `{ id: $v }`, `where id =` for identity | ``T6``/``T2``/``T11``: ``type `Person` has no property `id`; the system identity is `$p.@id` `` (a failing stored-query registry quarantines its graph) | Use `$p.@id`, `$e.@src`/`@dst`, `where @id =`; `id` means a declared user property |
| `omnigraph load` without `--mode` | `the following required arguments were not provided: --mode <MODE>` | Pass `--mode upsert\|replace\|append\|overwrite` — there is no default (overwrite is destructive, so it is never implicit). Address direct storage or a served graph |
| Re-running a `--mode replace` load with unkeyed edges | duplicate edges | Supply stable top-level edge `id`s, or declare `@key(@src, @dst)` when creating the edge type |
| `schema apply` with feature branches open | `schema apply requires a graph with only main` | Delete them (`merge --delete-branch` or `branch delete`); a merge alone leaves the branch live |
| Adding non-nullable property without backfill | unsupported migration | Add it optional → backfill → promote `T?` → `T`; the promotion is refused, changing nothing, while a stored row holds a null (OG-MF-104) |
| `nearest(...)` / `rrf(...)` without `limit` | compile error | Add `limit N`; a BM25-only query may omit it, though bounded output is recommended |
| Bare `src`/`dst` in an edge constraint | offline `lint` passes; `init`/`schema plan` fail `unknown property reference 'Knows.src'; the system field is '@src'` | Put `@unique(@src)` inside the edge body; `src` means a declared user property |
| `omnigraph schema apply` / `init` on a cluster-managed graph | refused — bypasses the cluster ledger | Evolve cluster graphs via `omnigraph cluster apply --target ROOT --config .`; `schema apply`/`init` are for a non-cluster store |

Every known trap, by error message: `references/gotchas.md`.

## What to commit

Commit `schema.pg`, `queries/*.gq`, `cluster.yaml`, seed data, `README.md`,
`AGENTS.md` and a `CLAUDE.md` whose only line is `@AGENTS.md`. Ignore
`.env.omni` (credentials), `.claude/`, `*.omni/`, `__cluster/` and `graphs/`.
The project's `AGENTS.md` says where files live and which target holds what:
onboarding step 8 lists its sections.

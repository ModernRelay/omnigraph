---
name: omnigraph
description: Operate Omnigraph graphs and deployments. Use for first-time setup and onboarding, `.pg` schemas, `.gq` queries, Omnigraph CLI commands, `file://`/`s3://`/`az://`/`gs://` graph URIs, `cluster.yaml`, operator config, bearer-authenticated servers, graph-backed knowledge or memory, Blob values, embeddings, branches, commits, and change feeds. Apply especially before schema changes, bulk loads, and retries after uncertain remote outcomes.
license: MIT (see LICENSE at repo root)
compatibility: Covers the current Omnigraph CLI and server, using HTTP contract 0.14. Upgrade the CLI, server and HTTP integrations together; the storage formats `omnigraph version` reports are served, and a standalone v8, v9 or v13 graph is converted by the offline `omnigraph upgrade`, never on open.
metadata:
  author: ModernRelay
  version: "0.18.0"
  repository: https://github.com/ModernRelay/omnigraph
---

# Operating Omnigraph

Check `omnigraph version` before connecting a client or opening a graph.
Omnigraph 0.18 uses HTTP contract `0.14` and reports
`internal-schema 20 (serves v14 to v20)`. New graphs use format 20.
Before replacing a binary or opening a graph
outside that range, consult the [migration guide](references/migrations.md).

Use the skill that ships with the installed CLI.
`omnigraph skill show [<path>]` reads a file from that copy.
`omnigraph skill export <dir>` writes it to the directory you specify, such as
`~/.claude/skills/omnigraph`. Add `--force` to replace a previous copy.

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
4. **Pick the right write command** — `mutate` for edits (typechecked, parameterized); `load` for bulk JSONL, local **or** remote, with a **required** `--mode` (`merge` upsert · `append` strict-insert · `overwrite` replaces only the node/edge types represented in the batch). `load --from <base>` forks a review branch in one shot; bare `load` needs an existing target branch.
5. **Parameterize everything** — never string-interpolate values into `.gq` bodies or `--params`. Declare `$var: Type` and pass via `--params`.
6. **Expose agent reads as aliases** — aliases decouple a read operation name
   from its stored-query implementation. Aliases are read-only; invoke a served
   stored mutation with `omnigraph mutate <name> --target ...`.
7. **Treat a lost remote response as unknown** — an effectful data mutation or load returns its exact commit, but a proxy can return 504 after publication. Branch statements have different outcome/receipt semantics. On timeout, reconcile the intended effect and relevant history before replay. See `references/remote-ops.md`.

## Essentials: Queries, Mutations, Loads

Use `//` for comments in `.pg` and `.gq` files.

### Read query (`.gq`)

```gq
query get_signal($slug: String) {
    match {
        $s: Signal { slug: $slug }   // inline property filter goes in the match block
        $s formsPattern $p           // edge FormsPattern declared PascalCase, traversed lowerCamelCase
    }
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
- **List/sort** by appending `order { $s.stagingTimestamp desc } limit 50` after `return`. Without `order`, `limit n` may return any `n` valid rows (the subset can change between releases); order for stable pages.
- **`nearest` and `rrf` require a trailing `limit N`** — omitting it is a compile error. `bm25` does not require a limit, but use one to keep ranked output bounded. Ranking operators lead `order { }`, and still restrict rows (`bm25` keeps only text matches; `nearest` skips null vectors). Scope with `match`/filters first, then rank (`order { nearest($d.embedding, $q) } limit 10`). Project a score by repeating the leading key: `return { $d.slug, nearest($d.embedding, $q) as distance }`. A ranked read's JSON result carries a `ranking` object (`by`, `order`, `exhaustive`, `score_columns`); `exhaustive: false` means the `ann_nprobes` cap left vector partitions unsearched, so a nearer row may exist.

### Mutation (`.gq`)

There is **no top-level `mutation { }`** — every block is a named `query`; the verb (`insert`/`update`/`delete`) makes it a write. Dispatch with `omnigraph mutate` (not `query`). (A source may instead hold exactly one statement: `branch create|delete|merge` and `commit publish|drop` run through `mutate`; `branch list|diff|merge-base`, `branch merge … dry run` and `explain` through `query`; `load csv` through `mutate`; see [`references/queries.md`](references/queries.md#branch-statements).)

```gq
query add_signal($slug: String, $name: String, $brief: String, $createdAt: DateTime) {
    insert Signal { slug: $slug, name: $name, brief: $brief,
                    stagingTimestamp: $createdAt, createdAt: $createdAt, updatedAt: $createdAt }
}
query link($from: String, $to: String) { insert FormsPattern { from: $from, to: $to } }
query retitle($slug: String, $t: String) { update Signal set { name: $t } where slug = $slug }
query remove($slug: String)              { delete Signal where slug = $slug }
```

- **Every non-nullable property must be supplied.** Lint normally reports T12
  when one is missing. A non-null Vector target carrying `@embed`
  is a known exception: source-only insert can lint successfully even though
  execution still requires the vector. Supply it explicitly; writes never
  embed automatically.
- A single mutation is insert/update-only **or** delete-only — never both (D₂ rule, refused at execution before any effect; `lint` does not catch it); split them.
- Edge inserts give logical `from`/`to` endpoint IDs; a propertyless edge needs only those, and there is no nested `data` block in GQ. An unkeyed edge insert is strict (inserting twice creates two edges). An edge type may declare `@key(@src, @dst[, prop…])` in its body when created; inserts then upsert by the derived id, and identical inserts on two branches converge on merge. Edges cannot be `update`d (T16).

### Bulk load (JSONL)

```jsonl
{"type":"Signal","data":{"slug":"sig-foo","name":"Foo","brief":"…","stagingTimestamp":"2026-04-14T00:00:00Z","createdAt":"2026-04-14T00:00:00Z","updatedAt":"2026-04-14T00:00:00Z"}}
{"edge":"FormsPattern","from":"sig-foo","to":"pat-bar","data":{}}
```

```bash
omnigraph load --data seed.jsonl --mode merge --target $GRAPH                                  # --mode is REQUIRED (no default)
omnigraph load --data delta.jsonl --from main --branch review --mode merge --target $GRAPH     # fork a review branch in one shot
```

- `--mode`: `merge` (upsert by logical entity ID; keyed node and keyed edge IDs derive from their `@key` tuple — re-running a merge file duplicates unkeyed edges) · `append` (fails on ID collision) · `overwrite` (destructive, staged). `--from <base>` forks a missing `--branch`; bare `load` needs an existing branch. Works local **and** remote.
- **Date values**: use a calendar-day string (`YYYY-MM-DD`) for `Date` and an ISO timestamp to the millisecond for `DateTime` (`.123` or `.123000`; `.123456` is refused), in both `mutate --params` and JSONL. `load` also accepts integer epoch days for `Date`.
- **CSV** is a GQ statement, not an `omnigraph load` format (`load` reads JSONL only): `omnigraph mutate --target $GRAPH -e 'load csv "s3://imports/person.csv" into node:Person mode append header'`, with `mode` required, optional `delimiter "|"`, and `columns (a, b)` when there is no `header`. The source must lie under the graph's external Blob policy base (a direct run admits its own `file://` directory; a served run refuses `file://`) and within `load_source_max_bytes` (32 MiB default). See [CSV loading](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/mutations/index.md#csv-loading).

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

- **Scalar param types**: `String Bool I32 I64 U32 U64 F32 F64 DateTime Date Blob`. Modifiers: `T?` (optional), `[T]` (list), `Vector(N)`. There is **no `Int`** — use `I64`. An integer parameter takes its type's whole range (`U64` up to `18446744073709551615`); send a 64-bit value above 2^53 in `--params` as a decimal string so no client rounds it through a double.
- **A read query needs `match` *and* `return`** (`order`/`limit` optional); a mutation has neither — only `insert`/`update`/`delete`.
- **`limit` takes an integer literal, not a param** — `limit 50`, never `limit $n`.
- **Variable-hop traversal**: `$p knows{1,3} $f` — bounds are **required to be finite** (`{1,}` is rejected: "unbounded traversal is disabled"), and an edge whose endpoint types differ allows only one hop (`T5`). Hops are shortest-path distances; each `$_` is a distinct anonymous node; variables beginning `__` are reserved.
- **Undirected traversal**: `$p <knows> $f` matches the edge in either direction, deduplicated (a pair connected both ways appears once). Same-endpoint-type edges only (e.g. `Related: Issue -> Issue`) — asymmetric edges are rejected (T22). Composes with bounds (`$p <knows>{1,3} $f`) and correlated blocks (`not { }`, `exists { }`, `count { } > 2`).
- **Edge bindings**: an optional `$var:` prefix on the edge word — `$src $w:knows $dst`, undirected `$a $w:<related> $b` — binds the matched edge row, so edge properties work in filters (`$w.confidence = "asserted"`), projections (`return { $w.role }`), aggregates, and ordering. A bound traversal returns one row per edge (parallel edges stay distinct); binding a `{min,max}` multi-hop, rebinding a taken name, or projecting bare `$w` is rejected (T23).
- **Literals & calls**: numbers with an optional leading minus (`-1`, `-0.5`; an integer up to `18446744073709551615`), `now()`, `date("2026-04-29")`, `datetime("…T00:00:00Z")`, list `[…]`.
- **Filter operators**, the complete set: `starts_with`, `contains`, `in`, `>=`, `<=`, `!=`, `>`, `<`, `=`, `is null`, `is not null` (`$m.number in $numbers` tests membership in a list parameter or literal); conditions compose with `and`, `or`, `not`, parentheses and `is null` / `is not null`, and a filter keeps only rows whose expression is true (a comparison with a null operand is null). String predicates are exact and case-sensitive.
- **Aggregates** are `count/sum/avg/min/max` (`count($f) as n`, `count(distinct $f.city) as cities`); `min`/`max` also accept String, Bool, Date, and DateTime. Alias aggregates and order by the alias. `return distinct { … }` keeps one row per distinct projected tuple.
- **Result column names must be distinct** (`T25`): alias projections that would collide.
- **Stored-query metadata**: `@description("…")` / `@instruction("…")` may follow the param list.
- **Casing**: type names uppercase-initial (`Signal`); idents/edges lowercase-initial (`formsPattern`); variables `$`-prefixed. `//` and `/* */` comments only.

The compiler grammar in `crates/omnigraph-compiler/src/query/query.pest` is the
single source of truth.

## CLI Reference (condensed)

Choose the destination before running a command. The CLI prints the selected
target to stderr. Bare names select registered targets. Use `./` for a
relative storage path. `--config DIR` selects the source bundle for deployment.

| Destination | How to select it |
|---|---|
| Local standalone graph | `--target ./graph.omni` |
| Direct cluster root | `--target ./cluster --graph knowledge` |
| Registered server or managed cluster | `--target production --graph knowledge`. You can set `default_graph` on the target. |
| Managed account | `--profile work` for sign-in or organization commands. A managed cluster target uses its own pinned profile. |

A registered direct target is local. Some commands also accept an inline
`s3://` graph or cluster root. Check the [supported commands and lock recovery
steps](references/cluster.md#source-and-destination) before writing directly
to a stopped cluster. Register an HTTP server endpoint before using it.

On direct writes that accept `--as`, supply the actor whose permissions the
policy should check. On server targets, `--as` asserts the identity resolved
from the credential. A mismatch produces `actor_mismatch` (exit 4). Managed
targets refuse `--as`. In a script, pass `--yes` to confirm a destructive
operation on a non-local target.

| Task | Commands |
|---|---|
| Read or change data | `query`, `mutate`, `load`, `export`, `blob`, `embed` |
| Review history | `branch`, `commit`, `snapshot`, `diff`, `changes` |
| Define and maintain a graph | `init`, `schema`, `lint`, `index`, `optimize`, `cleanup`, `upgrade` |
| Operate a cluster | `cluster`, `graphs`, `queries`, `policy`, `organization` |
| Configure access | `config`, `target`, `login`, `logout`, `credentials`, `access`, `alias` |
| Connect tools and inspect the CLI | `mcp`, `studio`, `catalogue`, `skill`, `version` |

The [command reference](references/commands.md) gives syntax, selectors, and
output formats for each command. For a deployment interrupted
after submission, reconcile the original deployment ID or managed operation
before submitting another. [Cluster operations](references/cluster.md)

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
additions, nullable additions, enum widening, widening a `@card` range,
renames, drops, `T?` → `T` and a node `@unique` apply in place, the last two
only when the stored rows already satisfy them).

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

Commit the team’s `cluster.yaml`, schemas, queries and policies. Pass that
deployment directory with `--config DIR`. The operator’s `version: 1` file
lives at `~/.omnigraph/config.yaml` or under `OMNIGRAPH_HOME`.
`--operator-config FILE` selects one file without merging. It can be read-only
as long as `OMNIGRAPH_HOME` is writable for credential state.

Account commands use `--profile` or `defaults.profile`. Resource commands use
`--target` or `defaults.target`. A managed target always uses its pinned
profile, cluster ID and incarnation. Each profile binds one identity to its
API and organization. A standalone server target has its own endpoint and
authentication provider. Use separate profiles or server targets for different
identities. A registered direct target uses an absolute local `file://` URI.
`--graph` overrides a target’s `default_graph`. A direct graph rejects both.
[Managed registration](references/cluster.md#managed-clusters) · [Address a server](references/remote-ops.md#address-the-graph)

`omnigraph config validate` checks the entire operator file offline.
`omnigraph target inspect NAME --resolved --json` shows the selected target
offline. Credentials and discovery cannot supply a destination. To rename a
registration, use the [rename and recovery commands](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md#rename-registrations-and-profiles).

Keep secrets out of YAML. Only the configured credential provider is used.
For a stored static token, use `credentials set --stdin` with `--profile NAME`
for control access or `--target NAME` for a standalone server. Replacing a
stored token requires `--replace`. Credential status works offline. Export
writes only a bearer token to a pipe. Exporting a managed target gives data
access, while exporting its profile gives control access. Refresh tokens stay
private. [Credential handling](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md#manage-credentials) · [TLS and proxy settings](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md#transport-and-capability-boundaries)

### What to commit

**Commit:** `schema.pg`, `queries/*.gq`, `cluster.yaml`, `seed.md`, `seed.jsonl`, and the project's `README.md`, `AGENTS.md` and `CLAUDE.md`.

**Ignore:** `.env.omni` (credentials), `.claude/` (local agent state), `*.omni/` (local graph artifacts), `__cluster/` and `graphs/` (cluster state and per-creation graph roots).

### Give agents an `AGENTS.md`

A per-project `AGENTS.md` tells coding agents where files live, which graph target holds what, and what conventions matter; for Claude Code, add a `CLAUDE.md` whose only line is `@AGENTS.md`. Without it, agents re-discover the same things every session. [Onboarding step 8](references/onboarding.md#8-leave-the-project-ready-for-the-next-session) has the sections to write.

## Common Gotchas

These are the traps most likely to bite. Scan this table before debugging any parse or runtime error.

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
| `nearest(...)` / `rrf(...)` without `limit` | compile error | Add `limit N`; a BM25-only query may omit it, though bounded output is recommended |
| Adding non-nullable property without backfill | unsupported migration | Add it optional → backfill → promote `T?` → `T`; the promotion is refused, changing nothing, while a stored row holds a null (OG-MF-104) |
| `load csv "file://…"` with the file inside the graph's directory or, for a cluster graph, anywhere in the cluster's storage root | `external Blob base '…' overlaps an Omnigraph storage root`, code `bad_request`, `effects: none`, exit 1; nothing was written | Move the source outside the cluster's storage root (a standalone graph: outside its own root) |
| `omnigraph init --json` | `unexpected argument '--json' found` | `init` doesn't support `--json`; drop the flag |
| `omnigraph init` on an already-initialized URI | `graph already initialized or initialization metadata exists at '<uri>'` | Never overwrite it. `--force` only replaces orphan schema artifacts after proving there is no graph manifest |
| `--target` names a path with no graph (a typo, or before `init`) | `no graph at '<root>': it holds no __manifest`, code `not_found`, `effects: none`, exit 1; nothing was written. Under `--base` with a new clone root, `effects: unknown` and exit 2: the root keeps its `__clone/created` marker | Fix the path, or run `omnigraph init` first |
| `schema apply` dropping a property/type | nothing is reclaimed at apply; older commits still read the dropped data, and a dropped property's values stay in the current data files | a type: `cleanup` with a retention that excludes the pre-drop commits. A property: `optimize` first, delete branches and tags from before it, then that `cleanup`; the data is then unrecoverable |
| Committing `.env.omni` | credential leak | Add `.env*` to `.gitignore` |
| Non-parameterized query values | typecheck surprise, injection risk | Declare `$param: Type` and pass via `--params` |
| Missing required field in `insert` | ``T12: insert for `X` must provide non-nullable property `Y` `` | Accept the param in the mutation signature |
| Mixing `delete` with `insert`/`update` in one query | lint passes; `mutate` fails "mixes inserts/updates and deletes" | Split into two mutations (D₂ rule) |
| `$p.id`, `{ id: $v }`, `where id =` for identity | ``T6``/``T2``/``T11``: ``type `Person` has no property `id`; the system identity is `$p.@id` `` (a failing stored-query registry quarantines its graph) | Use `$p.@id`, `$e.@src`/`@dst`, `where @id =`; `id` means a declared user property |
| Long-lived feature branches | merge conflicts, schema apply blocked | Merge promptly; delete when done |
| Merging a branch whose delta since the merge base holds over 32 MiB of keys (ids, `@key`/`@unique` values, checked edge endpoints) | `resource limit exceeded for branch-merge retained validation key bytes`; nothing published | No setting raises it, and other property values do not count. Merge in stages: `omnigraph branch create <stage> --from-commit <id>` partway along the source, merge `<stage>`, then the source |
| `mutation { ... }` wrapper in `.gq` | `parse error: expected query_file` at line 1 | Use `query <name>(...) { insert T { ... } }`; there is no top-level `mutation` keyword |
| `--config` on a data/schema command | `unexpected argument '--config' found` | Use it only for source-taking cluster commands; select destinations with `--target` |
| `--as` names another actor than the served write's token | `actor_mismatch` (exit 4) | Use the token of that actor, or drop `--as`; the bearer token selects the actor |
| Reading a large schema via stdout-capped tool | Truncated, garbled, or duplicated output | `omnigraph schema show --target <name> --graph <id> > /tmp/schema.pg`, then read the file in chunks |
| `omnigraph load` without `--mode` | `the following required arguments were not provided: --mode <MODE>` | Pass `--mode merge\|append\|overwrite` — there is no default (overwrite is destructive, so it is never implicit). Address direct storage or a served graph |
| Blind retry after 504 | duplicate unkeyed nodes/edges or a repeated effect | compare the intended branch/entity state first; retry only after proving the attempt did not land |
| Review branch left after a timed-out `load --from` | uncertain load result | Inspect its content and history; matching `main`'s head alone is not proof of abandonment or authorization to delete it |
| `omnigraph schema apply` / `init` on a cluster-managed graph | refused — bypasses the cluster ledger | Evolve cluster graphs via `omnigraph cluster apply --target ROOT --config .`; `schema apply`/`init` are for a non-cluster store |
| Assuming Blob-bearing data cannot compact | unnecessary skipped maintenance | `optimize` compacts Blob-bearing data and preserves null, empty and non-empty values |
| `@unique`/`@index` on a Blob column, `@unique` on a list or vector | schema parse/validation rejection | Blob properties cannot be keys, unique, or indexed; list and vector properties cannot be keys or unique |
| Full-text search refused with `FullTextIndexRebuildRequired` | the index has no certified analyzer | Run `index rebuild --kind full-text --branch <b>` on every live branch that needs text search; `upgrade` does not rebuild indexes |
| Opening a graph at a format below v14 | refused: `this omnigraph reads only v14 to v20` | A standalone v8, v9 or v13 graph is converted by `upgrade` (next row); any other format is rebuilt by export with the binary that wrote it, then `init` and `load --mode overwrite` |
| Opening a v8, v9 or v13 graph | refused: normal open serves v14 to v20 only and names `omnigraph upgrade` | Stop every process using the graph, back up the whole root, then run `upgrade --target ./graph.omni --check --json` and `upgrade --target ./graph.omni --json` on a standalone graph; a cluster-managed graph below v14 is exported with the build that wrote it and rebuilt. The message's positional `<graph>` examples predate `--target`. See [converting a graph](references/migrations.md#convert-a-v8-v9-or-v13-graph) |
| `as commit`, `commit publish` or `as unattached branch` on a branch still at format v14 or v15 | refused at v14 (unattached also at v15) | Make one ordinary write on that branch, or run the offline `upgrade` stamp-only route on a standalone graph |
| Using `data.id` for identity on a new graph | `unknown input field 'id': move data.id to the top-level 'id' field` | Put identity in top-level JSONL `id`; `data` contains user properties |
| Re-running a `--mode merge` load with unkeyed edges | duplicate edges | Supply stable top-level edge `id`s, or declare `@key(@src, @dst)` when creating the edge type |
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
| [`references/queries.md`](references/queries.md) | Writing or linting `.gq` files, search functions, aggregations, multi-hop patterns |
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

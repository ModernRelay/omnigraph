# Data Changes & Branches

## Contents
- Choose the right write command
- `mutate` — single edits
- `load` — bulk JSONL (`--mode`, `--from`)
- Branches: review before merge
- Destructive ops go through a branch
- Branch commands
- Inspecting state after changes

How to modify data safely in Omnigraph.

## Choose the Right Write Command

`load` is the one bulk-JSONL command — local **or** remote, against any
existing branch, with a **required** `--mode`. `mutate` is for single typed
edits.

| Task | Command | Why |
|------|---------|-----|
| Add/update a single entity | `mutate` with a named mutation | typechecked, parameterized, auditable |
| Partial keyed records | `load --mode upsert` | Omitted values stay on a match. |
| Complete records by id | `load --mode replace` | Omitted nullable properties are cleared. |
| Additive-only bulk | `load --mode append` | fails on key collision |
| Replace complete batches by type | `load --mode overwrite` | **destructive for represented types**; absent types remain |
| Bulk load onto a fresh review branch | `load --from main --mode replace --branch <name>` | forks `<name>` from `main`, loads onto it, leaves it for review |
| Load one CSV object into one type | `mutate -e 'load csv "<uri>" into node:<Type> mode replace header'` | typed by the `.pg`; `omnigraph load` reads JSONL only; the source must sit under the graph's external Blob policy (a direct run admits its own `file://` directory, outside the cluster's storage root) and within `load_source_max_bytes` |

> **`--mode` is required** — there is no default. Overwrite is destructive, so
> the CLI never picks a mode for you.

> **Remote checks.** Use `POST /graphs/{graph_id}/load/ndjson/check` for raw NDJSON
> (the CLI route) or `POST /graphs/{graph_id}/load/check` for a JSON envelope.
> HTTP requests with a `check` flag are rejected. Servers through 0.18.1 refuse
> these routes. Upgrade both ends and never fall back to a write route.
> The 0.18.0 and 0.18.1 CLIs send `check=true` to a write route. Servers before
> 0.18.0 can ignore it and **publish the batch**, even under HTTP contract `0.14`.
> A health probe can reach a different backend.
>
> **Check, skip and the report.** `load --check` (MCP `load` with `check: true`) runs every
> validation and resolution (not staging or publication) and writes nothing, reporting what would
> load with `status: checked` and `commit: null`. Under policy it needs `change` on the target
> and, for a missing target with `--from`, `branch_create` from the base to that target.
> `load --on-error skip [--max-rejected N]`
> (`on_error=skip` on either NDJSON route) rejects each fault one record carries by line (a bad line, an
> unknown type or property, a missing required property or key, a value its type or `@range`,
> `@check` or an enum refuses) and each edge to a rejected node (`endpoint rejected at line N`),
> and loads the rest as one commit, refusing entirely past `N`. If a rejected node's explicit
> `id` and `@key` identify different nodes, edges to either ID are rejected, even when an
> older node exists. Each rejected record counts once. A load that rejects every record
> makes no commit (`status: nothing_published`): read `status`, not the exit code, to know data
> loaded. A fault of the set (duplicate key, an edge whose endpoint exists nowhere) is never
> skipped, and `skip` is refused with `--mode overwrite`. Every JSONL door answers one report:
> `status`, counts per type, `commit`, `rejected_count`/`rejected`, `indexes_not_current`,
> `timings`. A limit refusal names the setting, its environment variable, its `--set` spelling and a
> value that would pass. Out-of-the-box limits change with the planned resource-control redesign.

> **Per-load bounds.** One keyed load (`append`/`upsert`/`replace`)
> stages at most **8,192 entities and 32 MiB of Arrow memory per touched type**; a larger
> batch is refused up front (HTTP 413, typed `resource_limit`) with no durable
> effect — split it into chunks, each an atomic graph commit. Two further
> 32 MiB limits apply to the whole keyed load, summed over every touched type:
> the staged Arrow memory and the parsed-payload estimate. A vector cell counts
> its full width (dimension × 4 bytes) whether present or null, so about 2,600
> `Vector(3072)` rows fit one load. Separately, the ids
> an `overwrite` or a delete removes share one 32 MiB limit per operation (each
> id counts its UTF-8 length plus 24 bytes); an `overwrite` that removes more
> ids than that is refused and cannot be split. The strict NDJSON
> input path also limits its request body and decoded Arrow memory to 32 MiB,
> including `overwrite`; ordinary streamed overwrite can exceed the keyed
> envelope. Every JSON load still caps each vector column at `write_max_bytes`,
> even when all its cells are null.
> A JSONL source over `load_source_max_bytes` (default 32 MiB) is refused from
> its length before it is read or parsed, at every door (CLI file, HTTP load
> and check routes, MCP `load`), as `resource_limit` `load_source_bytes`;
> the message names the setting and the CSV path. For more than that, load CSV:
> `mutate -e 'load csv "<uri>" into node:<Type> mode overwrite header'`.
> Each 32 MiB allowance above, except the HTTP request body, is the
> `write_max_bytes` setting (default 32 MiB). Raise it for a direct load with
> `--set write_max_bytes=<bytes>` or `OMNIGRAPH_WRITE_MAX_BYTES`; a served JSONL
> load uses the server's value and refuses `--set`.
> These bounds apply per commit. A later `branch merge` validates every commit
> since its merge base together and keeps their keys (ids, `@key`/`@unique`
> values, checked edge endpoints, removed ids, not other property values) under
> a fixed 32 MiB limit that no setting raises: past it the merge fails with
> `branch-merge retained validation key bytes` and publishes nothing. Merge such a
> branch in stages: `branch create <stage> --from-commit <id>` at a commit partway
> along the source, merge `<stage>`, then merge the source.
> Against a non-local
> target, `--mode overwrite` (like `cleanup` and `branch delete`) requires
> explicit `--yes` consent in non-interactive runs.
>
> **Direct and served are one command.** `load` works against a graph store
> (writing storage directly) *and* an `omnigraph-server` endpoint (the
> server orchestrates the write and publishes one atomic commit). See
> [`references/remote-ops.md`](remote-ops.md) for remote-specific concerns
> (504 handling, write-verification ritual).

## `mutate` — Single Edits

Runs either directly or through a server, selected by `--target`:

```bash
omnigraph mutate add_signal \
  --query mutations.gq \
  --params '{"slug":"sig-foo","name":"Foo","brief":"...","stagingTimestamp":"2026-04-14T00:00:00Z","createdAt":"2026-04-14T00:00:00Z","updatedAt":"2026-04-14T00:00:00Z"}'
```

Or invoke a served stored mutation by name:

```bash
omnigraph mutate add_signal --target intel-dev --graph spike \
  --params '{"slug":"sig-foo","name":"Foo","brief":"...","stagingTimestamp":"2026-04-14T00:00:00Z","createdAt":"2026-04-14T00:00:00Z","updatedAt":"2026-04-14T00:00:00Z"}'
```

Prefer `mutate` for interactive edits, mutations called from agents, and anything you want typechecked at call time.

## `load` — Bulk JSONL

JSONL format:

```jsonl
{"type":"Signal","data":{"slug":"sig-foo","name":"Foo","brief":"...","stagingTimestamp":"2026-04-14T00:00:00Z","createdAt":"2026-04-14T00:00:00Z","updatedAt":"2026-04-14T00:00:00Z"}}
{"edge":"FormsPattern","from":"sig-foo","to":"pat-bar","data":{}}
```

- Nodes: `{"type":"<NodeType>","id":"<optional-id>","data":{...props...}}`.
  A keyed node derives identity from its complete typed key tuple; omit top-level
  `id` in hand-authored keyed input (a supplied `id` that differs from the
  derived value is refused). An unkeyed node gets a generated id unless
  top-level `id` supplies one.
- Edges: `{"edge":"<EdgeType>","id":"<optional-id>","from":"<src_id>","to":"<dst_id>","data":{...edge_props...}}`.
  An edge type declaring `@key(@src, @dst, …)` derives its id as a JSON array
  string such as `["alice","bob"]`; omit `id` or supply exactly that value. An
  unkeyed edge gets a generated id unless top-level `id` supplies one.

`data` holds user properties. Use `data.id` only for a declared property.
`data.__id` is refused. Load and export use top-level `id` for identity.
Use exact node ids in `from` and `to`. Imports never rewrite endpoints or
accept padded numeric ids for numeric keys. All modes reject duplicate
members, unknown fields and mistyped nullable values. Use explicit null to
clear a nullable property.

`Date` accepts integer day counts or calendar-date strings; a datetime string is
refused. `DateTime` accepts integer millisecond counts or datetime strings; a
string with a non-zero digit past the third fractional digit (`.123456`) is
refused, here and in `mutate --params`, and trailing zeros (`.123000`) are
accepted. Whole-number floats (`19723.0`), booleans, objects, and counts outside the
renderable calendar range are refused; `mutate --params` takes date strings
only. Rows stored with out-of-range counts by an earlier release fail reads and
exports of that column until corrected.
Query/export JSON uses date strings, renders `DateTime` without a trailing `Z`,
and omits null-valued property keys; change images keep explicit nulls.

Load command:

```bash
omnigraph load --data seed.jsonl --mode replace --target ./spike-intel.omni
```

`--from <base>` forks a missing `--branch` from `<base>` before loading (the
one-shot review-branch flow below). Without `--from`, the target `--branch`
(default `main`) must already exist.

### `--mode` semantics

- **`overwrite`** (destructive by represented type) — replaces each node or
  edge type present in the batch; types absent from the batch stay unchanged.
  The loader validates constraints and referential integrity before publication.
  Use a review branch for an established graph.
- **`upsert`** changes only supplied properties on an existing key. Omitted
  properties keep their values. Supplying null clears a nullable property.
  New rows need every required property. Each type needs a declared `@key`.
  If a whole-row rewrite cannot retain an omitted external Blob reference,
  the load fails before publication.
- **`replace`** writes complete rows by logical id. Omitted nullable values,
  including vectors and Blobs, are cleared. Use this mode for the old `merge`
  behavior and to replay complete records. An unkeyed edge without an
  explicit id creates another edge on replay.
- **`append`** (strict insert) — fails on entity-ID collision. Use when you're
  certain every row is new.

With `--json`, an effectful `mutate` or `load` returns the exact published
`commit`; a no-op mutation returns `commit: null`. An `update` that assigns only
values its rows already hold is a no-op and still counts them as affected; an
`upsert`, a `replace`, a load or an `update` that assigns a Blob publishes a
commit even if nothing changed. So keep four facts apart. The counts are
matches. `commit` is the content commit the mutation made, or `null`. Its `kind`
says whether the commit is on the branch: `as commit` and `as unattached branch`
make one that is not. `branch_created` says whether `--from` created the branch,
which can happen beside `commit: null`. Without `--json` the CLI prints
`<query> on <branch>: affected nodes=N, edges=M`, then `commit: none` or the
commit id. For compare-and-swap writes,
feeds, and diff inspection, see [`changes.md`](changes.md).

These are data-mutation receipts. A GQ branch statement through `mutate` instead
reports an `outcome`; zero affected counts and `commit: null` do not mean a
branch operation had no effect. See [branch outcome details](changes.md#branch-statements).

### Embeddings are explicit input

`@embed` does not populate vectors during a load. Supply
vectors in the JSONL, or run the offline `omnigraph embed` file transformation
and load its output. See [`search.md`](search.md).

### `overwrite` is scoped but destructive

It removes existing entities of every type represented in the batch. Use it
for a complete type replacement, preferably on a review branch. Do not assume
that it clears unrelated types or the whole branch.

## Branches: Review Before Merge

Branches exist for **data review**, not schema changes. Schema goes straight to `main` via `plan` + `apply`.

### The review loop

```bash
REPO=./spike-intel.omni

# 1. Create feature branch from main
omnigraph branch create --from main staging-2026-04-14 --target $REPO

# 2. Load delta onto the branch (choose the mode by input completeness)
omnigraph load --data delta.jsonl --branch staging-2026-04-14 --mode replace --target $REPO

# 3. Verify on the branch (reads can target --branch or --snapshot)
omnigraph query recent_signals --query queries/signals.gq --branch staging-2026-04-14 --target $REPO

# 3b. Review what changed and whether the merge would succeed (writes nothing)
omnigraph branch diff staging-2026-04-14 --into main --target $REPO --json
omnigraph branch merge staging-2026-04-14 --into main --dry-run --target $REPO --json

# 4. Merge to main and delete the source only after publication
omnigraph branch merge staging-2026-04-14 --into main --delete-branch --target $REPO
```

### Fork a branch in one shot with `--from`

- Bare `load` operates on an existing branch (default `main`).
- `load --from main --branch <name>` forks `<name>` from `main` if missing,
  then loads into it. If that fork is deleted before the load publishes,
  [check the branch before retrying](changes.md#a-branch-created-by-its-first-write).

Use `--from` for anything you want reviewed before it touches `main`.

### Keep branches short-lived

Long-lived branches compound merge risk. The usual flow is: create → load →
verify → `merge --delete-branch`, all in the same session. Source deletion only
happens after a successful merge publication, and keeps a branch that took a
write during the merge (`branch_deleted: false`, code `precondition_failed`).

Deleting a parent branch is supported while descendants remain. Logical deletion
retains the native history descendants need; only explicit `cleanup` reclaims
unretained table versions and retired graph branches' refs and trees.
Native Lance branches on individual tables stay intact.
`optimize` does not perform that collection.

### Merge conflicts

A conflicting merge publishes nothing and returns typed conflicts
(`divergent_insert`, `divergent_update`, `delete_vs_update`, `orphan_edge`,
`unique_violation`, `cardinality_violation`, `value_constraint_violation`;
HTTP `409`). The same edge inserted on both branches depends on its identity:
unkeyed edges are both kept; `@unique(@src, @dst)` reports `unique_violation`;
`@key(@src, @dst)` converges identical inserts to one row and reports
`divergent_insert` (with the derived id) when non-key properties differ —
upsert the agreed values on one branch, then merge again. A branch both
sides merged earlier stays their merge base after it is deleted, and `cleanup`
keeps the history that base needs.

### Schema apply blocks non-main branches

`omnigraph schema apply` rejects the request if any non-main branches exist. Delete them first (`branch merge … --delete-branch` or `branch delete`); a merge alone leaves the source branch live. This is enforced — it's not just a guideline.

## Destructive Ops Go Through a Branch

For any bulk load that could disrupt downstream queries (overwriting a
heavily-referenced node type, removing edges en masse, or reseeding a core
type), use a feature branch:

```bash
omnigraph load --data risky.jsonl --branch recovery-2026-04-14 \
  --from main --mode overwrite --target $REPO
# inspect, diff, verify reads
omnigraph branch merge recovery-2026-04-14 --into main --delete-branch --target $REPO
```

## Branch Commands (quick reference)

```bash
omnigraph branch create --from main <branch-name> --target $REPO
omnigraph branch create fix/import --from-commit <commit-id> --target $REPO
omnigraph branch list --target $REPO
omnigraph branch list --detailed --target $REPO          # head, start commit, created/updated times
omnigraph branch diff <branch-name> --into main --target $REPO --json
omnigraph branch merge <branch-name> --into main --dry-run --target $REPO --json
omnigraph branch merge <branch-name> --into main --delete-branch --target $REPO
omnigraph branch delete <branch-name> --target $REPO
```

All support `--json` for automation-friendly output. Address the graph with
`--target NAME|ADDRESS`; a named or inline root additionally requires a graph
selection.

## Inspecting State After Changes

```bash
omnigraph snapshot --target $REPO --branch main --json           # node/edge entity counts
omnigraph export --target $REPO --branch main > graph.jsonl      # full JSONL dump
omnigraph commit list --target $REPO --branch main --json        # history
```

`export` is the right tool for large-snapshot inspection — don't try to page through the whole graph with read queries.

> **Cluster note:** `cluster apply` owns schema/queries/policies; rows,
> loads and branches use the same data commands with a registered server or
> managed target and `--graph ID` (or its default graph). For direct local
> access, stop the server, select the cluster root with `--target ROOT --graph
> ID`, and before restarting the server release the lock the direct write
> keeps: once that write has finished and its I/O has settled, read its
> `lock_id` from `cluster status --target ROOT --json`, then
> `cluster force-unlock <LOCK_ID> --target ROOT`. An inline `s3://` graph (no
> `--graph`) serves the direct reads and `init`, `schema apply` and `load`; the
> reads and `load` also take an `s3://` cluster root with `--graph`, and such a
> `load` takes the cluster's admission lock and keeps it;
> `mutate`, `branch create|delete|merge`, `commit publish|drop`,
> `blob put|clear` and `changes` on cloud storage go through a server. A graph
> shallow clone, `--base s3://BASE` with an inline `s3://` clone root, also
> reaches graph reads and writes, and every reopen of the clone passes the
> same `--base`.

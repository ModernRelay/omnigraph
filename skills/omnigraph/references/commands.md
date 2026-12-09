# Reference Commands

## Contents
- Command index
- Version-matched skill (skill export, skill show)
- Inspect and copy state (snapshot, export)
- Branches · commits · changes · graphs
- Blob values (get, stat, put, clear)
- Schema · offline storage upgrade · lint · embed · init · cookbooks
- Load (bulk JSONL)
- Query / mutate
- Maintenance (optimize, index status, build and rebuild, cleanup)
- Stored queries
- Operator config & credentials
- MCP for agents (mcp)
- Open Studio (studio)
- Addressing a graph
- Output formats and positions · health check
- Organization administration (your organizations, members and invitations)
- Cluster control plane (direct and managed)

Commands you'll reach for but don't need best-practice rules around. Quick syntax reference.

## Command Index

Every public command of this CLI. `omnigraph <command> [<subcommand>] --help`
prints the exact flags of the installed binary.

| Command | Subcommands | Use |
|---|---|---|
| `catalogue` | — | Query this binary's engine registries with `-e` or `--query`, optionally `--json`; no store, operator config or credentials |
| `query` | — | Run a read query: a served stored query by name, or ad-hoc `--query`/`-e` source; also a branch read (`branch list`, `branch diff`, `branch merge-base`, `branch merge … dry run`), `show` or `explain` statement |
| `mutate` | — | Run a mutation, or a `branch create`/`delete`/`merge`, `commit publish`/`drop` or `load csv` statement |
| `alias` | — | Invoke an operator alias's stored read query |
| `load` | — | Bulk-load JSONL; `--mode` is required. CSV loads are `load csv` statements run through `mutate` |
| `branch` | `create` `list` `delete` `merge` `diff` `merge-base` | Manage graph branches; `diff` reviews what a branch changed since its merge base, `merge-base` prints that base |
| `snapshot` | — | Show one branch's types, entity counts and dataset versions |
| `export` | — | Stream a branch as JSONL, for backup or moving a graph |
| `diff` | — | Net entity changes between two read targets (branch heads or graph commit ids) |
| `blob` | `get` `stat` `put` `clear` | Read, inspect, replace or clear one Blob cell |
| `commit` | `list` `show` `changes` `publish` `drop` | Read history; publish or drop an unpublished commit |
| `changes` | `poll` `baseline` | Follow a branch's change feed |
| `schema` | `show` `plan` `apply` `upgrade-system-columns` | Read, plan or apply a schema; respell legacy system columns |
| `graphs` | `list` | List the graphs a multi-graph server serves |
| `init` | — | Create a graph from a `.pg` schema, or a working local graph from a cookbook with `--cookbook` |
| `cookbook` | `list` | List the cookbooks at the commit of the cookbooks repository this CLI pins |
| `upgrade` | — | Convert a standalone graph's storage offline |
| `optimize` | — | Compact data and reconcile declared indexes on `main` |
| `index` | `status` `build` `rebuild` | Report each declared index's state (a read, also served); build a branch's missing or lagging indexes; replace its full-text indexes |
| `cleanup` | — | Delete table versions no retained graph commit pins (destructive) |
| `lint` | — | Validate `.gq` source against a schema or a graph |
| `queries` | `validate` `list` | Check a cluster's stored queries; list a cluster's or a served graph's |
| `cluster` | `validate` `plan` `apply` `status` `observe` `force-unlock` `upgrade-ledger` `create` `list` `members list` `pull` `push` `delete` `undo-delete` `token` `operation` `history` `cancel` | Deploy and inspect a cluster; the target kind selects the backend |
| `organization` | `list` `members list` `members set` `members offboard` `invitations list` `invitations send` `invitations resend` `invitations revoke` `m2m-applications list` `m2m-applications create` `m2m-applications secret rotate` `m2m-applications delete` | List the organizations you belong to; manage the selected organization's members, invitations and M2M applications; requires a profile; `org` is an alias |
| `policy` | `validate` `test` `explain` | Validate or evaluate a cluster's applied policy |
| `embed` | — | Generate, clean or refresh seed embeddings |
| `login` | — | Create a profile with `--create-profile` (pass `--organization ID` when you belong to several), or sign in to its `omnigraph` auth provider |
| `logout` | — | Clear the selected platform session and report revocation |
| `target` | `list` `inspect` `add` `refresh` `remove` | Manage resource bindings |
| `credentials` | `set` `status` `remove` `export` | Explicit owner/profile custody and pipe-only access export |
| `config` | `validate` `rename-profile` `rename-target` `recover-rename` `recover-operations` | Validate/edit operator bindings or preserve legacy operation evidence |
| `access` | — | Say who you are at a target and which actions its policy grants, graph-wide and on a branch |
| `mcp` | — | Relay an agent's stdio MCP to an existing server or managed target's `/mcp`, bound to one graph; read-only tools unless `--write` |
| `studio` | — | Open Omnigraph Studio on a graph of a server or managed target through an `omnigraph-studio://graph` link, and print the link |
| `skill` | `export` `show` | Export or print this skill as built into the CLI |
| `version` | — | Print the CLI version, the HTTP contract it speaks and the storage formats it writes and serves; `--json` prints them as one object |

## Version-Matched Skill

The `omnigraph` binary carries this skill, written for its own commands and
HTTP contract. Export it where your agent loads skills:

```bash
omnigraph skill export ~/.claude/skills/omnigraph --force --json
omnigraph skill show                          # SKILL.md on stdout
omnigraph skill show references/queries.md    # any other skill file
```

The export refuses to replace existing files unless `--force`. It also writes
`.omnigraph-skill.json`, a record of each file it wrote; a later `--force`
export uses it to remove files this skill no longer has, but only while their
bytes are unchanged, and reports them under `removed` and `kept`. No other file
in the directory is touched. `--json` reports the `files` written,
`skill_version`, `cli_version` and `http_contract`. The command reads no
configuration and needs no graph, server or network.

## Inspect and Copy State

### `snapshot` — node/edge types and entity counts

```bash
omnigraph snapshot --target $REPO --branch main --json
```

Returns every node/edge type with entity counts and published dataset versions.
Use it to verify a load or inspect the graph shape.

### `export` — full JSONL copy

```bash
omnigraph export --target $REPO --branch main > graph.jsonl
```

Streams every node and edge as JSONL: a backup, or the input for loading the
graph elsewhere. Never export to answer a question or check a result, and never
read an export from the screen or a pipe: a graph can hold millions of records.
Query instead, and select, count and order in the query.

Filter by type:

```bash
omnigraph export --target $REPO --branch main --type Signal > signals.jsonl
```

Use repeatable `--type` to filter node or edge types.

Entity identity is top-level `id`; `data` holds user properties. Query/export
JSON omits null cells and renders dates as strings. See [data envelopes](data.md).

## Blob Values

```bash
omnigraph blob stat node Document manual content --target "$REPO" --json
omnigraph blob get node Document manual content --target "$REPO" --out manual.bin
omnigraph blob get node Document manual content --target "$REPO" --offset 0 --length 4096
omnigraph blob put node Document manual content --file manual.pdf --if-match '"<etag>"' --target "$REPO" --json
omnigraph blob clear node Document manual content --target "$REPO" --json
```

The selector is `<node|edge> <TYPE> <ID> <PROPERTY>`. Reads choose a branch or
snapshot; `get` streams managed bytes and `stat` inspects metadata. `put`
replaces one cell of an existing entity with raw bytes from `--file` or stdin
(at most 32 MiB and within `write_max_bytes`) and `clear` nulls it; each is one
graph commit on `--branch` (default `main`), needs `change`, and prints the
receipt. `--if-match` takes the ETag from `stat` (or `*`); a failed precondition
exits 4. Each write is sent once: after an unknown outcome, `stat` before
writing again. See [`blobs.md`](blobs.md) before handling external references,
ranged reads or HTTP `GET`/`HEAD`/`PUT`/`DELETE /graphs/{graph_id}/blob`.

## Branches

```bash
omnigraph branch create --from main <branch-name> --target $REPO
omnigraph branch list --target $REPO
omnigraph branch merge <branch-name> --into main --delete-branch --target $REPO
omnigraph branch delete <branch-name> --target $REPO
```

All support `--json`. `--from` and `--into` default to `main`. `branch create
--from-commit <commit-id>` starts the branch at a published commit instead.
`--delete-branch` removes the source only after a successful merge publication.
`branch merge --dry-run` reports the outcome or conflicts and writes nothing;
`--as-commit` leaves the merge unpublished until `commit publish`. Neither
combines with `--delete-branch`.
A served `branch delete --json` needs `--yes`. `branch list --detailed` adds
the branch's `writer_epoch`, whether the answering process holds it (`held`),
its head, and the branch (`from`) and commit (`from_commit_id`) it
started from, and `created_at`/`updated_at`, without reading commit history.

The same operations are GQ branch statements, useful when a client already
sends `.gq` source:

```bash
omnigraph mutate -e 'branch create "review/x" from main' --target <name> --graph <id>
omnigraph mutate -e 'branch merge "review/x" into main' --target <name> --graph <id>
omnigraph mutate -e 'branch delete "review/x"' --target <name> --graph <id>
omnigraph query  -e 'branch list' --target <name> --graph <id>
```

Quote names containing `/`, `-`, `.`, or a leading uppercase letter or digit.
Statements take no name, `--params`, `--branch`, `--snapshot`, or
`--if-commit`. Their `outcome` and optional `commit` have different meanings
from data-mutation receipts; see [branch statements](changes.md#branch-statements).

## Commits (History)

```bash
omnigraph commit list --target "$REPO" --branch main
omnigraph commit show <commit-id> --target "$REPO"
omnigraph commit changes <commit-id> --target "$REPO" --json
```

`commit list --limit N --json` returns the newest N commits, the
`head_commit_id` it resolved and a `next_page_token`; pass the token back as
`--page-token` with the same `--branch` for older commits. Later pages keep
that head even after the branch moves.

`commit changes` compares one commit with its first parent and can filter with
repeatable `--kind`, `--type`, and `--op`. For a durable branch feed and
baseline recovery, see [`changes.md`](changes.md).

## Graphs (multi-graph servers)

```bash
omnigraph graphs list --target <name> --json
```

Lists the graphs a multi-graph server serves, with each graph's `state`. Remote
servers only (rejects local URIs); a cluster-scoped policy bundle must grant
`graph_list`, on managed targets too. `--discovery` returns only graph ids and
names to an identity credential and needs no `graph_list`; pass it explicitly,
since the CLI never infers it from the target or credential. See
[`server-policy.md`](server-policy.md).

## Schema

```bash
omnigraph schema plan --schema next.pg --target $REPO --json
omnigraph schema apply --schema next.pg --target $REPO
```

Both commands require a direct target; server and managed targets refuse. Cluster-managed
graphs evolve through `cluster apply`. See `references/schema.md` for the full
workflow.

### Offline storage upgrade

```bash
omnigraph upgrade --target "$REPO" --check --json
omnigraph upgrade --target "$REPO" --json
omnigraph schema upgrade-system-columns --target "$REPO" --check --json
```

`omnigraph upgrade` converts a standalone v8, v9 or v13 graph in place to the storage format this binary writes, the first
number `omnigraph version` reports, keeping branches, commit ids and commit
history. A graph at an older format this binary serves is only stamped to it,
with one metadata-only commit per live branch. `--to-format` accepts only the
written format. `schema upgrade-system-columns` is a separate step on a graph
this binary serves: it respells the legacy
`id`/`src`/`dst` system columns and requires only `main` and no user property
starting with `_`. Both are standalone, offline operations: stop every process
using the graph and keep a verified whole-root backup; cluster-managed roots
refuse. Read
[converting a graph](migrations.md#convert-a-v8-v9-or-v13-graph) before
executing.

## Lint

```bash
omnigraph lint --schema schema.pg --query queries/foo.gq --json
# or against a live repo:
omnigraph lint --query queries/foo.gq --target $REPO --json
```

`lint` is the single query-validation command. See `references/queries.md`.

## Embed

```bash
omnigraph embed --input raw.jsonl --output embedded.jsonl --spec embeddings.json
omnigraph embed --input raw.jsonl --output embedded.jsonl --spec embeddings.json --reembed-all
omnigraph embed --seed embed-config.yaml --clean
omnigraph embed --seed embed-config.yaml --select "Type:field=value"
```

See `references/search.md`.

## Init

```bash
omnigraph init --schema schema.pg $REPO
```

Creates a new graph at `$REPO` with the given schema. Declare the deployment in a `cluster.yaml` (see `references/cluster.md`).

**Strict by default:** `init` refuses any initialized graph. `--force` only
replaces orphan schema artifacts after proving there is no `__manifest`; it
never overwrites an initialized graph or purges Lance datasets.

**Note:** `init --schema` does not accept `--json`. Drop the flag if you see `unexpected argument --json`.

### From a cookbook

A cookbook is a complete example graph: a cluster source, a seed and the
featured questions it answers. Its one source is
[ModernRelay/omnigraph-cookbooks](https://github.com/ModernRelay/omnigraph-cookbooks);
the CLI reads it at the one commit it pins.

```bash
omnigraph cookbook list [--json]                     # name, graph, category, blurb, questions
omnigraph init --cookbook second-brain [DIR] [--json] # DIR defaults to ./second-brain
omnigraph init --cookbook ./my-cookbook [DIR]         # a local folder, read as it is
```

A value with a `/` (or `.`, `..`) is a local folder; any other value names a
cookbook at the pinned commit, which is fetched over HTTPS (`cookbook list`
fetches too). A name not there is refused with `cookbook_unknown` and the list
of names.

`init --cookbook` writes `DIR`, which must be absent or empty
(`init_destination_not_empty`, `effects: none`): the cookbook's `cluster.yaml`
without its policies (one person on one computer), its schema, queries and
seed, a `.gitignore` for the cluster's storage, and that storage, with the
seed loaded once (`--mode append`) under the same admission as the apply. No
admission lock is left behind, so the server starts without an unlock. It
registers no target and starts no server. Its output gives each featured
question as a command (`omnigraph query <name> --query DIR/queries/<file>.gq
--target DIR --graph <id>`), the server command on `127.0.0.1:8080` with
`--unauthenticated`, and the `target add` and `studio` commands that open it
in Studio. A failed apply or load keeps its own code with `effects: partial`
and the `directory` to delete; it keeps the admission lock too, so delete the
directory rather than repairing it. A cookbook that breaks the layout (one
graph with relative schema and query paths, no `embedding_provider`,
`seed.jsonl` beside `cluster.yaml`, a `site.json` with `name`, `category` and
`blurb`) is refused with `cookbook_invalid` before anything is written.

## Load (bulk JSONL)

```bash
# bare load: operates on an existing branch (default main); --mode is required
omnigraph load --data seed.jsonl --mode merge --target $REPO

# --from forks a missing branch from <base>, then loads onto it (one-shot review branch)
omnigraph load --data delta.jsonl --branch feature-x --from main --mode merge --target $REPO
```

`--mode` is **required** (no default): `merge`, `append`, or `overwrite`.
Address either direct storage or a served graph. See [`data.md`](data.md).

`omnigraph load` reads JSONL only. Load one CSV object into one type with a
`load csv` statement: `omnigraph mutate --target $REPO -e 'load csv
"file:///data/person.csv" into node:Person mode append header'` (optional
`delimiter "|"`, `columns (…)`, `--branch`). A served graph reads only `s3://`
sources its external Blob policy admits. See
[CSV loading](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/mutations/index.md#csv-loading).

## Query / Mutate

```bash
omnigraph query  get_signal --query queries/signals.gq --params '{"slug":"sig-foo"}'    # ad-hoc file; <name> is positional
omnigraph query  get_signal --target intel-dev --params '{"slug":"sig-foo"}'            # served stored query by name
omnigraph mutate add_signal --query queries/mutations.gq --params '{"slug":"sig-foo","name":"Foo","brief":"Example","createdAt":"2026-04-14T00:00:00Z"}'
```

With a read alias:

```bash
omnigraph alias signal --params '{"slug":"sig-foo"}'
```

Aliases are read-only. Invoke a served stored mutation with `omnigraph mutate
<name> --target ...`.

> `query` and `mutate` also accept inline source via `-e/--query-string '<gq>'` instead of `--query <file>`.

## Maintenance

### `optimize` — compaction and index reconciliation

```bash
omnigraph optimize --target $REPO --json
```

Compacts fragments and reconciles declared scalar/vector index coverage without
deleting retained versions. Lance 13 supports compaction of Blob-bearing data;
null,
valid-empty, and non-empty Blob values remain distinct. Existing full-text
indexes are preserved and any uncovered tail is scanned; use the explicit
rebuild command when full-text coverage or analyzer compatibility must change.
`optimize` also persists the derived traversal adjacency used to speed up
traversal startup; it does not collect unused forks (that is `cleanup`). It
works on `main`; use `index build` for another branch. Writes running beside
it are not refused by its publication: a write it overtook commits over the
compaction, or prepares again once, holding writes off, when it changes a row
the run moved. None returns `read_set_conflict` for it. Writes to `main` wait
while it holds main's writer gates: `--max-gate-hold 30s` starts no table after
that long except the first, so a write waits about the bound plus one table,
and `--datasets node:Person,edge:Knows` runs only those tables, in that order.
Each table reports `optimized`, `unchanged`, `deferred` or `failed`; one
table's failure does not stop the others, so read the report. Against a server
target it runs as a recorded operation: it prints an operation id, waits for
the operation's record (`--no-wait`, `--timeout`), and `--operation <id>`
observes one; after a lost response it looks the id up and never resubmits.
`--datasets` runs only the listed tables and `--max-gate-hold 30s` bounds how
long writers wait: the tables it did not reach are `deferred` and `resume_at`
names the first. On a direct target copy the printed `--start-at <key>`
argument into the next run (a server keeps the position and refuses the flag;
`--datasets` and `--max-gate-hold` are refused beside `--operation`). Exit 0
means the run finished, not that every table was optimized: read each
dataset's `outcome` (`optimized`, `unchanged`, `deferred`, `failed` with
`error`) and `reason`. With `index_failed`, the run published completed
table work and the error identifies the index maintenance step that failed.
On a direct target, `pending_indexes` also lists indexes already known to need work.

### `index build` — a branch's missing and lagging indexes

```bash
omnigraph index build --target "$REPO" --branch review --json
```

Builds every declared index a table on the branch lacks (a type whose first rows
landed there) and rebuilds each BTREE or vector index that leaves the branch's
rows uncovered, in one graph commit on that branch; a second run is a no-op with
a null `graph_commit_id`. Read `indexes` (`kind`, `action`: `built` or
`refreshed`) and `pending_indexes`: full-text coverage stays pending with the
`index rebuild --kind full-text` remedy, as do vector properties with no vectors.
Only those are pending: a rebuild that fails for another reason, a storage
failure for one, fails the command.
The remedy for `FullTextIndexRequired` on any branch.

### `index status` - the state of every declared index

```bash
omnigraph index status --target "$REPO" --branch main --json   # direct or served
curl "$SERVER/graphs/$GRAPH/index-status?branch=main"          # the same report, a read
```

A read: it builds nothing. Each declared index of a branch is `current`, `missing`
(declared, never built), `lagging` (built, but entities written since are not covered, a vector
index is split, or coverage is unknown), `incompatible` (a full-text index this binary must refuse
until `index rebuild --kind full-text`, decided by the verifier a search uses), `unbuildable` (a
vector property with no vectors yet) or `unsupported` (a multi-property `@index` or a list
property: a standing declaration fact no command clears), with a `reason` token, a `remedy` token (`index_build`, `full_text_rebuild`, `load_vectors`, `schema_change`, `none`), a `message`, and `entities_indexed` / `entities_unindexed`. A load builds no index, so a
loaded type reports `missing` until `index build` (a served cluster: its `optimize` operation,
which builds missing declared indexes). The same state is reported by a load receipt (`load
--json`, `POST /load`, `POST /load/ndjson`, a `load csv` statement's change output) as
`indexes_not_current` (or `index_check_error` when the check itself failed), by `GET /readyz` as
counts by state in `index_counts` (no names; a background probe at most about a minute old; alert
on every count but `unsupported`), and by `upgrade --check` in its `indexes` section, one entry
per branch.

### `index rebuild` — explicit analyzer upgrade

```bash
omnigraph index rebuild --kind full-text --target "$REPO" --branch main --json
```

`--kind` is required.

Direct storage only; `--target <root> --graph <id>` also works. Stop overlapping
writers, preserve a verified whole-store backup, and rebuild every live branch
that needs search when the selected index is uncertified or uses an older
analyzer generation. Full-text indexes built on Lance 11 or 13 require a rebuild
on Lance 15, whose English analyzer keeps negation. Do not mix fleets across an incompatible analyzer
transition. Rebuilds use default English analysis, replacing custom tokenizer
settings; JSON `warnings` reports this for actual work. Check the selected
`branch`, `graph_commit_id`, and `rebuilt_indexes`; an empty list/null commit is
a no-op, not a migration of other branches or historical snapshots. On a
cluster graph the cluster's applied graph policy judges `--as` (`maintain` on
the branch); a standalone graph has no policy.

### `cleanup` — destructive version GC

```bash
omnigraph cleanup --target $REPO --keep 5 --older-than 7d --confirm
```

Deletes table versions that no retained graph commit pins, dropping
time-travel reachability for anything pruned. **Destructive** — requires
`--confirm`. At least one of `--keep` and `--older-than` is required; with
both, a graph commit must be outside both windows. Duration units: `s`, `m`,
`h`, `d`, `w`.

`--keep N` retains the newest `N` graph commits of every live branch and every
table version they pin; it counts graph commits, not Lance versions of a
dataset. Each live branch's head, a named branch's starting commit, selected
merge bases and natively tagged snapshots are always retained. `--keep` alone
reads only the commits it keeps and the merge bases, so an unreadable commit it
drops does not stop it; `--older-than` reads every other commit's time and
stops on one it cannot read. Without `--confirm`, cleanup only echoes the
policy and exits 0; it lists no candidates. Cleanup also reclaims table forks
and deleted branches' refs once nothing needs them. Branch
deletion and `optimize` leave this reclamation to `cleanup`. On a cluster
graph the applied policy judges the `--as` actor: `reclaim` for `cleanup`,
`maintain` for `optimize` and `index`.
On a graph with a claimed `main`, confirmed cleanup checks that this handle
still owns the claim before inventory and before the sweep, even when nothing can be reclaimed.
For direct cleanup on a stopped cluster, pass `--confirm --claim` together and
use an actor with both `branch_claim` and `reclaim`. If the claim succeeded and
cleanup was denied, retry with both permissions and `--claim`. Keep writers
stopped until cleanup finishes. On a fresh v20 graph, rerunning the same
cleanup after taking the writer claim finishes the pending release or resumes
its sweep. A fork or merge that returns `snapshot_released` needs a retained
snapshot.

## Stored Queries

```bash
omnigraph queries validate --target .              # type-check every applied registry
omnigraph queries list --target . --graph knowledge # list names and typed params
omnigraph queries list --target prod --graph knowledge --json # a server's catalog
```

`validate` operates on applied cluster state, not a graph URI, and checks every
registry against its applied schema. `list` reads a direct cluster root, where
`--graph` may select one graph, or one served graph, which a server or
managed target selects with `--graph` or its `default_graph`; there `--json` prints the body of
`GET /graphs/{graph_id}/queries`.
Distinct from `lint`, which validates authoring source. See
[`stored-queries.md`](stored-queries.md).

## Operator Config & Credentials

Use the primary [operator reference](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md).
The format is `version: 1`.
`--operator-config FILE` replaces the default operator file without merging.
Secrets never belong in YAML. Login/logout are platform-session operations;
static tokens use explicit owner/profile commands:

```bash
omnigraph credentials set --target production --stdin < /secure/token-input
omnigraph credentials status --target production --json
omnigraph credentials remove --target production
omnigraph credentials export --target production | consumer
omnigraph target list --json
omnigraph target inspect production --resolved --json
omnigraph config validate --json
omnigraph access --target production --branch main --json
```

`access` reports the server-resolved actor and allowed graph actions; it is the
identity check, with no separate `whoami` command. Direct targets use `--as`
or no actor. JSON uses `protocol: 2` and `actor_id`, null without an actor;
update scripts that read protocol 1's `actor`. Managed targets use their issued resource identity. See
[access scope and policy semantics](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md#what-you-may-do-at-a-target).

Set/remove require `token`/`store`; an existing entry needs `--replace`.
Status never calls network/helpers or prompts; secure-store availability and
identity remain unknown without reading secrets. Export requires a
pipe, not terminal/file output, and never exports refresh credentials.
`target add NAME` reads JSON on stdin; `target add NAME --profile work
--cluster ID` uses authenticated discovery. `target refresh NAME` explicitly
refreshes a managed endpoint without changing its incarnation. `target remove
NAME` keeps credentials/journals and requires remaining references to be valid.
Onboarding requires `login --create-profile NAME`, with optional `--organization ID`
and `--api URL` (default `https://platform.omnigraph.dev`). A profile belongs to
one organization. Without `--organization`, a person in one organization gets
it. With several, interactive login asks which one to use. Pass
`--organization ID` in automation. With `--json`, a required choice returns
`organization_required` and an `organizations` array on stdout.
Bare login uses
`defaults.profile`; `login --profile NAME` selects an existing profile. Missing
profiles never cause implicit creation, and creation refuses existing names.
A refused sign-in names its check: `provider_response_invalid` means the
identity provider's tokens do not fit the API's published sign-in
configuration, which signing in again does not fix; `credential_invalid` means
a session saved on this machine fails a check, which `logout` then `login`
replaces.
Managed target add uses `--profile NAME` or `defaults.profile`.
`config recover-operations --source DIR --profile NAME [--json]`
preserves matching legacy folder evidence; it neither converts config nor submits
operations. See the [upgrade reference](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md#upgrade-from-the-old-format).

Rename commands preserve custody and update references/defaults:

```bash
omnigraph config rename-profile work company
omnigraph config rename-target production live
omnigraph config recover-rename --operator-config /path/to/config.yaml
omnigraph login --profile company --replace-principal NEW_PRINCIPAL_ID
```

Rename/recover-rename have no `--json`. Recover an interrupted rename against the
same operator file; a conflicting later edit refuses. Principal replacement
requires an existing profile or managed target, verifies the
**new** principal ID, and invalidates derived credentials. It conflicts with
onboarding `--create-profile`, `--api` and `--organization`.

## MCP for Agents

```json
{"command": "omnigraph", "args": ["mcp", "--target", "staging", "--graph", "knowledge"]}
```

`omnigraph mcp` speaks MCP on stdio for an agent that starts its tools as a
child process, relaying every message to an existing server or managed target's `/mcp`
with the target's credential, which the agent never sees. Managed targets
exchange their pinned profile's credential for a resource identity. It is bound to one
graph (`--graph` or `default_graph`): calls that omit `graph` get it, and calls
or resource URIs naming another graph are refused. Without `--write` only tools
the server annotates read-only are listed and admitted. On server targets, `--as` asserts the actor
on every request; managed targets refuse `--as`. Direct targets refuse with
`target_kind_unsupported`; the
bridge never starts a server. A lost answer is never resent: an
`outcome_unknown` error means read the target and reconcile before replaying.

## Open Studio

```bash
omnigraph studio --target staging --graph knowledge --json
```

`omnigraph studio` opens Omnigraph Studio on a graph of a server or managed
target, prints the link and exits. The graph is `--graph`, else the target's
`default_graph`; with neither it refuses with `graph_required`. The
`omnigraph-studio://graph` link names the graph by its address, so it opens on
any computer whose Studio can reach it:
`server=URL&graph=G` for a server target, and
`api=URL&organization=ORG&cluster=ID&incarnation=ID&graph=G` for a managed
target, whose profile gives the control plane's `api` (any route) and the
organization. URLs are canonical: lower-case host, no default port, no
trailing `/`. It sends no request,
reads no credential and carries no secret. A control-only managed target (no
`endpoint`) refuses with `target_incompatible`; direct targets refuse with
`target_kind_unsupported`. Where nothing opens Studio's links it prints the
link and refuses with `studio_unavailable`; it never opens a browser. See
[Open Studio](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/studio.md).

## Addressing a Graph

Use `--target NAME` or `defaults.target` for resource operations and
`--profile NAME` or `defaults.profile` for account operations; selectors
are mutually exclusive. Managed targets use their pinned profile; global/default
profiles cannot override it. Standalone targets own one auth provider; different
identities use different targets. There is no `--auth` selector or last-used identity.
`--config DIR` supplies deployment source and never routes a command.

Direct graph/root targets use local files, except an inline `s3://` cluster root
for stopped-writer `cluster plan/apply/status/force-unlock/upgrade-ledger` and
`optimize`/`index build`/`index rebuild`/`cleanup --graph`, an inline `s3://`
graph for the direct reads and `init`/`schema apply`/`load`, both with region
and endpoint captured from the environment
([S3 cluster roots](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/s3-cluster-roots.md)),
and a graph shallow clone: `--base URI` opens a direct graph target over the
graph at `URI` (reads fall through to the base, writes land in the target, the
base is never written) for `query`, `mutate`, `load`, `branch`, `commit`,
`changes`, `diff`, `snapshot`, `export`, `blob` and `schema show`; an inline
`s3://` clone root with an `s3://` base is admitted there. Every `s3://` root,
clone, base or cluster, needs a path free of empty inner segments, queries and
percent escapes (a space, a brace or a non-ASCII letter is written as one), and
must be the one spelling `s3://<bucket>/<key>` (no dot segment, port, user
information or trailing space); any other path is refused before any request,
and the refusal names a replacement only when one names the same objects. Nothing in the target
records its base, so every reopen passes the same `--base`; a clone root opened
without it is refused. `--stats PATH` writes one JSON document per invocation
with the logical object-store calls, the exit code and the peak resident set.
For direct writer admission, including release after a converged local or S3
apply and exact-ID lock recovery, see [direct bootstrap](cluster.md#direct-bootstrap). Inline local paths and `file://`
URIs are accepted; remote endpoints must be registered. Server targets own auth;
managed targets reference a profile and pin cluster identity/incarnation.
Graph operations need `--graph` or target `default_graph`; direct graphs reject
`--graph`. `init --schema schema.pg ./graph.omni` retains its creation shorthand.
Other cloud-direct, catalogue and Unix targets are unsupported. `--as` attributes direct
operations or asserts a served actor. Diagnostics use stderr.

For query source (`query`/`mutate`):

1. **`--query <file>`** or **`-e/--query-string '<gq>'`** — at most one; omit both to invoke a served stored query or mutation by its positional `<name>`. Either source may instead hold one branch statement. (Operator aliases are invoked via the separate `alias` subcommand.)
2. Relative `--query` paths resolve from the current working directory

For params:

1. **Explicit `--params '{...}'`** wins on key conflict
2. Alias `params` supplies defaults; no positional alias binding exists
3. Alias `--params` and `--params-file` require a JSON object; arrays, scalars and null refuse before query execution

## Output Formats and Positions

`--format <fmt>` on read queries and aliases:

- `table` (default) — human-readable
- `toon` — the same document as `json`, in TOON (specification 4.4). Uniform rows declare their fields once. Numbers are canonical (`1`, not `1.0`). A refusal is that document on stdout. The HTTP API still returns JSON
- `kv` — `key: value` per line; good for single rows
- `csv` — comma-separated; a null is an empty field and an empty string is `""`. `load csv` reads both back as null and skips an empty line, so a one-column result loses its null rows
- `jsonl` — NDJSON, one per line, with metadata line first
- `json` — pretty `ReadOutput` envelope (metadata, columns, and rows); the `rows` array is printed compact and verbatim

`query --format arrow` writes the result's columns and rows to stdout as one
Arrow IPC stream (pyarrow `ipc.open_stream`, Polars `read_ipc_stream`), with
each column's declared type and real nulls. The stream carries no
`graph_commit_id`, target or `ranking`; take those from `--json`. Only a query
run on a direct target (an `explain` statement included) has batches to write.
It refuses before the read runs, exit 1: on a served or managed target (its server
answers JSON), for a control statement (`branch list`, `show`), and when stdout
is a terminal, so redirect it (`> result.arrow`). `alias` and `defaults.output`
do not offer `arrow`; for a whole branch use `export` (JSONL).

Mutations do not take `--format`; use `--json`. Successful `mutate --json` and
`load --json` include the exact published `commit` (`null` for a no-op
mutation). `load --json` prints the HTTP load route's body on direct, served and
managed targets alike: `actor_id` is the write's actor and `base_branch` is `null`
without `--from`; it carries no `uri`. `query --json` includes `graph_commit_id` when the read snapshot has
an effective graph head (a fresh pre-commit graph can omit it). When returned,
use that position with `mutate --if-commit`; see [`changes.md`](changes.md).

For admin commands that advertise it (branch, commit, schema): use `--json` for
structured output, otherwise human text. Policy subcommands do not offer JSON.

## Health Check

```bash
curl http://127.0.0.1:8080/healthz
```

`/healthz` is process health. Use `GET /readyz` for rollout readiness: it reports
its `status`, the booted applied digest, ledger revision/CAS, the registered,
ready, loading and blocked graph counts and shutdown grace. It returns `503`
while a graph is still loading, when a nonempty inventory has no ready graph,
and once draining starts. Readiness is not proof that every configured graph
is healthy; authorized `graphs list --target NAME --json` on a registered target returns one
`graphs` list with each graph's `state` and `action`, blocked graphs included.

## Organization Administration

Use a profile for `organization` (`org`):

```bash
omnigraph organization list --profile work
omnigraph organization members list --profile work --json
omnigraph organization invitations send person@example.com --role member --profile work --idempotency-key invite-person
omnigraph organization members set person@example.com --profile work --role member --idempotency-key role-person
omnigraph organization members offboard person@example.com --profile work --idempotency-key offboard-person --json
omnigraph organization m2m-applications create ci-sync --profile work --permission status --client-secret-file ~/.omnigraph/ci-sync.secret --create-profile ci-sync --idempotency-key create-ci-sync
omnigraph organization m2m-applications secret rotate --profile work --application-profile ci-sync --idempotency-key rotate-ci-sync
omnigraph organization m2m-applications delete ci-sync --profile work --idempotency-key delete-ci-sync --yes
```

M2M applications are organization-owned client applications for unattended
work. `m2m-applications list` shows each one's client ID, permissions and actor
ID (`principal:ID`). `m2m-applications create` writes the one-time client
secret only to `--client-secret-file` (0600, atomic; an existing file needs
`--replace-client-secret-file`) and never prints it; `--create-profile NAME`
adds an `oauth_client_credentials` profile with a `{file: PATH}` client secret
(an existing name needs `--replace-profile`). An M2M application has no graph
access until a cluster's policy names its actor ID. `secret rotate` writes a
new client secret to the application profile's file, proves a token exchange,
then revokes the one earlier client secret; with several, pass
`--revoke SECRET_ID` for each. A failed exchange revokes nothing; repeat with
the same key; a repeat refuses, revoking nothing, if the file no longer holds
the new client secret. Writing a client secret works on Linux and macOS only,
keeps a replaced file's owner, and refuses a path any other output (such as
`--stats`) writes. `m2m-applications delete` deletes by name or client ID and needs
`--yes` without a terminal. A client secret whose one disclosure was lost
cannot be recovered: revoke its ID and generate another, as the command's
message says.

`organization list` shows the organizations the signed-in person is an active
member of, with names and IDs, and marks the profile's; it needs no service
permission, and its `--json` is the API envelope (`data.organizations`).
Use an ID from it with `login --create-profile NAME --organization ID` to work
in another organization. The member and invitation commands need current
provider `members_manage` permission. The identity provider owns
organization membership and service roles; applied cluster configuration owns
graph and deployment permissions. No local enrollment or member-patch command
is required. Member operations accept an email or exact user ID. `members set`
replaces the member's whole service-role set: repeat `--role` for every role
they should keep. It requires an existing active member and configured
service-role slugs; every new invitation needs one `--role`. Invitation
resend/revoke accepts email or exact invitation ID. Optional
`--expected-membership` asserts an exact offboarding membership,
or `absent` with an exact user ID only to finish cleanup after that membership is gone. Deploy Cedar
revocation before offboarding and verify denial with an existing data credential.
Writes require exact idempotency keys and uncertain outcomes must be reconciled;
a partial offboard stays partial on replay. Keep the same operator home and profile:
the CLI retains the resolved request before sending and never resolves its
subject again on a same-key retry. See [team administration](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/managed-team.md).

## Cluster Control Plane

```bash
omnigraph cluster validate --config ./source
omnigraph cluster plan --target ./cluster --config ./source
omnigraph cluster apply --target production-server --config ./source --json
omnigraph cluster status --target production-server --deployment-id ID --wait --json
omnigraph cluster apply --target ./cluster --deployment-id ID --writers-stopped --json
```

Source directories and destinations are independent. A fresh source apply with a
caller ID requires explicit `--config`; reusing an existing ID observes the
existing attempt. The final command is source-free recovery with an explicit
writer-stop attestation. Only direct-root targets support it. Status and
force-unlock take a target, never source configuration.

Managed lifecycle uses profiles for create/list and managed targets for
resource operations:

```bash
omnigraph cluster create demo --profile work --no-wait --json
omnigraph cluster list --profile work --json
omnigraph cluster pull --target managed-production --out fresh-source --json
omnigraph cluster push --target managed-production --config ./source --expected-revision COMMIT --message "Update schema" --json
omnigraph cluster plan --target managed-production --rev COMMIT --json
omnigraph cluster apply --target managed-production --plan PREVIEW_ID --json
```

Creation and pull never switch targets or bind folders. Managed plan/apply use
pushed revisions and reject `--config`. `plan` waits until `--timeout`
(default 300 s, at most 3600) for its preview to be ready and prints
`data.preview_id`; `--no-wait` returns the accepted record without cancelling
it. A local timeout exits 5 and cancels nothing: rerun the same
`plan --rev REV` with the `--idempotency-key` it printed to resume. A `failed`
or `expired` preview needs a fresh plan with a new key. Cluster identity and incarnation are
pinned; data requests additionally require the target endpoint. Auth providers never fall back to each other. Retain
operator-home lifecycle custody after an uncertain request; reconcile old work
with compatible tooling before retiring its configuration. See [managed clusters](cluster.md#managed-clusters).

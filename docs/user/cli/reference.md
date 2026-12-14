# CLI reference

Use `omnigraph --help` or `omnigraph <command> --help` for exact installed flags.
Top-level help opens with how to answer a question: `schema show`, `query`, `skill show`.

## Addressing a graph

Resource commands resolve one target from `--target NAME|LOCAL_PATH` or
`defaults.target`. Account commands use `--profile NAME` or
`defaults.profile`; see [selection rules](targets.md#selection-and-defaults). An unknown, incomplete or unsupported
target refuses; it never falls back to another backend. Folder context and
source configuration do not select destinations. Every backend invocation prints
its resolved target to stderr, including its kind, scope and selection source.
Machine results remain on stdout.

| Target | Example |
|---|---|
| Registered direct graph | `omnigraph query --target local -e 'branch list'` |
| Inline direct graph | `omnigraph query --target ./graph.omni -e 'branch list'` |
| Direct cluster root and graph | `omnigraph query --target ./cluster --graph knowledge -e 'branch list'` |
| Server | `omnigraph query --target standalone --graph knowledge find_person` |
| Managed cluster | `omnigraph query --target production --graph knowledge find_person` |

A registered direct target declares `scope: graph` or `scope: root`; a root or
server requires `--graph` or its own `default_graph` for graph operations. No
request discovers a graph to select automatically. Inline addresses are local paths or `file://` URIs, plus
an `s3://` address in two cases: a [cluster root](../operations/s3-cluster-roots.md) for the deployment, recovery and maintenance commands, and a [graph](../operations/s3-cluster-roots.md#inline-s3-graphs) for the direct reads and for `init`, `schema apply` and `load`.
Register remote endpoints; every other cloud-direct address, `az://` included, and catalogue targets are unsupported. Use `./name` for a
relative filesystem address; a bare name selects a registered target.
`init --schema graph.pg` takes the graph URI positionally (`./graph.omni`) or with `--target`, and refuses both together.

`--base URI` opens a direct graph target as a graph shallow clone of the graph
at `URI`: a read falls through to the base where the target has no object of its
own, every write lands in the target, and the base is never written. Both are
local directories or `s3://` prefixes of one endpoint (an S3 pair reads the
standard `AWS_*` environment, and the clone's `s3://` prefix is named inline as
the target); a target that contains
its base, or lies inside it, is refused, also when the two `s3://` bucket names
address one bucket or the target's bucket holds a copy of the base under the
base's key. An `s3://` target or base must name one object key in one
spelling, as every `s3://` root must ([storage](../clusters/config.md#storage)).
The option applies to `query`, `mutate`, `load`, `branch`, `commit`, `changes`,
`diff`, `snapshot`, `export`, `blob` and `schema show`; maintenance and schema
changes keep the one root they are given. A fresh target directory or prefix is
a new clone; the same target again shows the clone's own state. Nothing in the
target records its base, so pass the same `--base` on every open of that target;
a clone root opened without `--base` is refused, since its marker names no base.
A target holding objects but no clone marker, such as an ordinary graph, is
refused under `--base` before anything is written.

`--as ACTOR` attributes supported direct operations; on a cluster graph the
applied graph policy judges them by it ([direct writes](../operations/policy.md#actor-identity)).
A served target derives its actor from its credential and sends `--as` as the
`Omnigraph-If-Actor` assertion, exiting 4 on a mismatch ([Assert the actor](../operations/server.md#assert-the-actor));
a managed target refuses it. `--yes` supplies noninteractive consent for destructive
operations on nonlocal storage. The retired `--quiet` cannot hide the destination.

## Commands

| Command | Purpose | Scope |
|---|---|---|
| `init` | Create an empty graph from a `.pg` schema | direct |
| `catalogue` | Query this binary's engine registries with `-e` or `--query`; optional `--json` | local, no operator config or graph storage |
| `query` | Run a read query, or a branch read (`branch list`, `diff`, `merge-base`, `merge … dry run`), `show`, or `explain` statement | direct or served |
| `mutate` | Run an insert/update/delete query (`as commit` leaves it unpublished; `as unattached branch [on "<id>"]` records a snapshot that never publishes), or a `branch create` (refused with `branch_exists` when a branch holds the name), `branch delete` (also removes a [not-ready branch](../branching/index.md#branch-workflow) and finishes a pending retirement), `branch merge`, `commit publish`, `commit drop`, or [`load csv`](../mutations/index.md#csv-loading) statement | direct or served |
| `load` | Load graph JSONL in `insert`, `upsert`, `replace` or `overwrite` mode | direct or served |
| `blob get/stat/put/clear` | Read, inspect, replace or clear one Blob cell | direct or served |
| `branch create/list/delete/merge/diff/merge-base` | Manage graph branches; `create --from-commit` starts a branch at a commit, `list --detailed` adds each branch's head, start, times, writer epoch and whether the process holds it, `merge --as-commit` leaves the merge unpublished, `merge --dry-run` reports the outcome or conflicts and writes nothing, `diff` reviews what a branch changed since its merge base, `merge-base` prints that base | direct or served |
| `snapshot` | Show a branch snapshot: `internal_schema_version`, `graph_manifest_version`, and the datasets of one captured graph version | direct or served |
| `commit list/show/changes/publish/drop` | Inspect history (`list --limit`/`--page-token` for one page of it, `list --unpublished` for a branch's unpublished commits, `list --unattached` for its live unattached snapshots; the two flags exclude each other and paging) or one commit's entity changes; publish an unpublished commit onto its recorded target branch (an unattached snapshot refuses with `unattached_cannot_publish`), or drop it (an unattached snapshot takes every descendant with it); `publish` and `drop` take `--as`, the reads refuse it | direct or served |
| `diff` | Net entity changes between two points: branches or commit ids (`--from`, `--to`) | direct or served |
| `changes poll/baseline` | Consume a branch change feed or establish a new baseline | direct or served |
| `export` | Stream a branch as JSONL, for backup or moving a graph; query to answer a question | direct or served |
| `schema show` | Read the accepted schema | direct or served |
| `schema apply` | Apply a schema to a standalone graph; a plan with no step publishes nothing, and `one_way_constructs` names each stored construct an earlier binary cannot read back, with the first release that reads it ([Schemas](../queries/upgrading-queries.md#schemas)) | direct |
| `schema plan` | Preview a schema migration, with its `one_way_constructs` | direct |
| `schema upgrade-system-columns` | Respell a graph's system columns in place; needs a graph that normal open accepts and keeps its storage format | direct |
| `lint` | Validate `.gq` source; `--json` gives each refusal and canonical form its `fix` and byte-range `suggestion.edits`, the edits `--fix` applies to a file, a directory or a configuration's stored-query files ([Lint](../queries/lint.md#fix)) | local schema, direct graph or configuration directory |
| `upgrade` | Convert a v8, v9 or v13 graph's storage to the format this binary serves, offline; `--check` writes nothing | direct standalone |
| `optimize` | Compact data and reconcile declared indexes on `main`; a server target runs it as a [recorded operation](../operations/recorded-operations.md), waiting for its record unless `--no-wait` | direct or served |
| `index build` | Build a branch's missing declared indexes and refresh lagging scalar and vector coverage ([Maintenance](../operations/maintenance.md#build-indexes)) | direct |
| `index rebuild --kind full-text` | Replace full-text indexes on one branch, after which a binary before Omnigraph 0.19.0 refuses full-text reads until its own rebuild; `rebuild-full-text-indexes` is its deprecated spelling | direct |
| `cleanup` | Delete table versions that no retained graph commit pins, under an explicit retention policy ([Maintenance](../operations/maintenance.md#cleanup)) | direct |
| `graphs list` | List graph metadata or minimal identity discovery | served |
| `queries list` | List stored queries: a cluster root's registry (`--graph` narrows it to one graph), or one served graph's catalog, whose `--json` is the body of `GET /graphs/{id}/queries` | cluster or served |
| `queries validate` | Type-check a cluster's applied query registry | cluster |
| `cluster validate/plan/apply/...` | Operate self-hosted declarative state; [deployment/recovery flags](../clusters/index.md) | config, server, explicit root |
| `cluster create/list/members/pull/push/delete/undo-delete/token/operation/history/cancel` | Operate a managed cluster | profile or managed target |
| `policy validate/test/explain` | Validate or evaluate applied policy | cluster |
| `embed` | Generate, clean, or refresh seed embeddings | local tooling |
| `login`, `logout` | Create a profile with `login --create-profile NAME` or manage an existing `omnigraph` profile session | managed profile |
| `target list/inspect/add/refresh/remove` | Inspect/edit targets; managed add/refresh uses discovery | local or managed API |
| `credentials set/status/remove/export` | Manage static custody or export access to a pipe; explicit profile or standalone target required | profile or server; managed target for export |
| `config validate` | Validate the whole operator file offline | local |
| `config rename-profile/rename-target/recover-rename` | Rename local bindings while preserving custody, or finish an interrupted rename ([syntax](targets.md#rename-registrations-and-profiles)) | local |
| `config recover-operations --source DIR` | Preserve legacy folder lifecycle evidence; no operation submission | profile, local evidence |
| `access` | Say who you are at a target and which actions its policy grants, graph-wide and on a branch ([access](targets.md#what-you-may-do-at-a-target)) | direct, server or managed |
| `mcp` | Relay an agent's stdio MCP to the target's `/mcp` with its resource credential, bound to one graph; write tools need `--write` ([stdio agents](../operations/mcp.md#connect-a-stdio-agent)) | server or managed |
| `studio` | Open Omnigraph Studio on a graph of a server or managed target through an `omnigraph-studio://graph` link that names the graph by its address, and print it; no request or credential; `--json` adds the target and graph ([Open Studio](studio.md)) | server or managed |
| `alias` | Invoke a personal stored-query alias bound to one target | served |
| `organization list` | List the organizations you are an active member of, marking the profile's ([your organizations](managed-team.md#find-your-organizations)) | profile |
| `organization members/invitations` | List members, set service roles, offboard and manage invitations; see [team access](managed-team.md) | profile |
| `organization m2m-applications list/create/secret rotate/delete` | List, create and delete M2M applications; deliver and rotate their client secrets only to a file ([M2M applications](managed-m2m-applications.md)) | profile |
| `skill export/show` | Export the agent skill built into this binary, or print one of its files ([matching skill](index.md#give-an-agent-the-matching-skill)) | local |
| `version` | Print the package version, HTTP contract, GQ language version and storage formats; `--json` includes `version`, `http_contract`, `gq_language` (`major.minor`, `3.0`), `protocols` (`studio: 2`, `target: 2`, `credential: 2`, `access: 2`) and `internal_schema` (`writes`, `serves`) ([Verify](../install.md#verify)) | local |

## Query inputs and output

For ad-hoc source, pass `--query <FILE>` or `-e/--query-string <GQ>`; with
multiple declarations the positional name selects one. A stored server query is
its registry name alone. Parameters come inline, `--params '{"name":"Ada"}'`,
or from a file, `--params-file params.json`. `--set NAME=VALUE`, repeatable,
gives a [session setting](index.md#session-settings) a value for the run of
`query`, `mutate`, `branch merge`, `commit changes`, `changes poll`, and `load`.
The source may instead be one branch statement, `mutate -e
'branch create b0'` or `query -e 'branch list'` (writes through `mutate`, the
listing through `query`; no `--branch`, `--snapshot`, `--if-commit`, name, or
params; see [Work with branches](index.md#work-with-branches)), or one
`explain` statement, `query -e 'explain query q() { … }'`, answering the plan
as rows under the query's own target and params; see [Explain](../queries/explain.md).

Read output supports `table`, `json`, `jsonl`, `csv`, `kv`, `toon`, and, for
`query`, `arrow`. With no `--format`, no `--json`, and no `defaults.output`, a
read prints a table. `--json` is the stable machine-readable form for commands
that do not use `--format`. Result cells use the [JSON result
spelling](../queries/index.md#json-result-spelling); `table` and `kv` print
strings unquoted. CSV writes a null as an empty field and an empty string as
`""`, and quotes fields containing a comma, double quote, or line break, so
[`load csv`](../mutations/index.md#csv-loading) reads a null back as null and
the string `null` as that string. `load csv` also reads `""` as null, because it
has no spelling for an empty string, and it skips empty lines, so a null row of
a one-column result is not loaded back. `--format json` prints the envelope
pretty and the `rows` array compact. `--format toon` encodes that same document
as [TOON](https://github.com/toon-format/spec) (specification 4.4, comma
delimiter, two-space indent). `rows` declares its fields once when every row has
the same keys. A null cell omits its key, so one null makes the rows non-uniform
and TOON repeats every key. Numbers use TOON's canonical spelling, so an
integral value is `1` where the JSON writer may spell `1.0`. The CLI ends the
TOON document with a newline. The HTTP API returns JSON. A refusal follows
[Diagnostics](../queries/diagnostics.md).

`query --format arrow` writes the result's columns and rows to stdout as one
[Arrow IPC stream](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format),
which Arrow readers such as pyarrow and Polars read. Each column keeps its
declared Arrow type, and a null stays a null. The stream holds the result
alone: the `graph_commit_id`, target and `ranking` of the JSON document are not
in it. Only a query that this process runs on a direct target, including an
`explain` statement, has result batches to write. Three cases refuse `arrow`
before the read runs, and exit 1: a served target, whose server answers JSON
(refused before its credential is read); a control statement such as
`branch list` or `show`; and a stdout that is a terminal, so redirect it, for
example `> result.arrow`. Stdout therefore holds the whole stream, or, when a
write to it fails, part of one and a nonzero exit. `alias` and
`defaults.output` do not offer `arrow`. To stream a whole branch, use
[`export`](#commands), which writes JSONL.

### Invocation statistics

`--stats PATH` writes one JSON document when the invocation ends, a refusal
before the command dispatches included: `stats_version` (`1`), `elapsed_ms`
(the invocation from target resolution to its last byte of output), `exit_code`
(the code the process exits with), `storage` with the logical object-store
calls the engine issued on the `manifest` and `table` planes of a direct target
(`get`, `put`, `put_part`, `head`, `list`, `delete`, `copy`, `rename`,
`multipart_complete`, `multipart_abort`; every direct target counts, a local
directory included; a served target issues none in this process, so both planes
read zero there), and `peak_rss_bytes` where the platform reports it. One
logical call may fan out into several requests below the engine, so these are
never request or cost counts. The document is the whole invocation, not one
statement, and a document that cannot be written fails the command after it
ran, so a write it carried has committed.

### Machine-readable read and write positions

`query --json` and `query --format toon` return `graph_commit_id` when the read snapshot has a graph head. The id and
rows share one pinned snapshot; use that id for a later conditional mutation. A ranked read also
returns `ranking` on that document, and in the `--format jsonl` metadata line too
([what a ranked read reports](../search/index.md#what-a-ranked-read-reports)).

For `mutate --json` and `load --json`, a published `commit` includes `graph_commit_id`,
`graph_manifest_version`, `created_at` in Unix microseconds and optional `graph_branch`,
parent and merged-parent ids and `actor_id`. No-op mutations, checks and loads that reject
every record return `"commit": null`. The [load report](../mutations/load-check-and-report.md#the-load-report)
includes `actor_id` and `base_branch` (`null` without `--from`) on all targets.

`--json`, read `--format json`, and read `--format toon` preserve structured errors on stdout. `--format toon` encodes the same error document as `--format json`. Data-write and read failures
report [whole-command outcomes and exits](../operations/troubleshooting.md#failed-data-write-commands); a refused command line exits 64.

### Conditional mutations

```bash
omnigraph query find_person --query queries.gq --target ./graph.omni --json
omnigraph mutate update_person --query queries.gq --target ./graph.omni \
  --if-commit <graph_commit_id> --json
```

`--if-commit` runs the mutation only while the target branch is still at that
commit. Any intervening commit on the branch invalidates the condition, even
when it changed unrelated data. A mismatch skips the mutation and exits 4 if the command had no earlier effects.
If a direct `--claim` advanced the writer epoch first, the command reports `effects: partial` and exits 2.
JSON output includes `precondition_failure` with `expected` and optional `actual` commit ids. Re-read the branch before choosing a new condition.

## Storage upgrade

```bash
omnigraph upgrade --target ./graph.omni --check --json
omnigraph upgrade --target ./graph.omni --json
omnigraph schema upgrade-system-columns --target ./graph.omni --check --json
```

`omnigraph upgrade --target ADDRESS` converts a standalone v8, v9 (release
0.11.x) or v13 graph to v19 offline, preserving branches and commit history.
For v14 through v18 it stamps each live branch below v19 in one metadata-only
commit. When crossing v18, `main` records the branch catalog before the command
keeps the native refs that address those branches. Stop every process using the graph and retain a
verified whole-root backup first. `--check` writes nothing. In-place conversion targets 19. A freshly created v20 graph also accepts an explicit target of 20.

`check_passed`, `already_current` (a fresh v20 graph, or a fully stamped v19 graph)
and `completed` exit 0. `check_failed` exits 1 for `unsupported_source`
(other formats below 14), `newer_than_binary` (above 20) or `unsupported_target`.
`recovery_required` also exits 1. Follow `recovery.action` for a pending attempt
or leftover recovery files. The report includes the formats, route, `work`
counts, findings and recovery action. Upgrade requires a standalone graph
address. See [storage upgrade](../operations/upgrade.md#storage-upgrade).
`schema upgrade-system-columns` is a separate operation on a supported standalone graph: [system-column upgrade](../operations/upgrade.md#system-column-upgrade-legacy-spellings).

## Load modes

`load --mode` is required; each mode is the [write statement](../mutations/index.md#statements) of its name:

| Mode | Existing entities | Typical use |
|---|---|---|
| `insert` | Kept; an existing ID fails the load with `key_conflict` and nothing publishes | Strict batch insertion |
| `upsert` | Sets the properties a record names; an absent property key keeps its value, an explicit `null` clears | Idempotent patching from partial records |
| `replace` | Replaced whole by ID; a property a record omits becomes null | Idempotent synchronization of complete records |
| `overwrite` | Each node or edge type represented in the batch is replaced; other types remain | Initial load or import of a complete export |

The earlier modes `append` and `merge` are refused before anything is read with `Q004`
and the fix `--mode insert` or `--mode replace`, as [`load csv`](../mutations/index.md#csv-loading)
and HTTP refuse them. A load retried after an uncertain outcome uses `upsert` or `replace`.

`--branch <NAME>` selects a branch. Add `--from <BASE>` to create it if missing.
Overwrite is destructive and may require `--yes` for non-local storage.

**Upgrade the CLI and server before [checking a remote load](../mutations/load-check-and-report.md#check-a-load-without-writing).**
The 0.18.0 and 0.18.1 CLIs can publish the batch on servers older than 0.18.0.
The updated CLI sends remote `--check` requests only to `POST /graphs/{graph_id}/load/ndjson/check`; servers through 0.18.1 refuse this route without writing.

[Managed loads](managed-data.md#bulk-loading) use the cached data credential and require
`change`, plus `branch_create` when `--from` would create a branch. Limits are 32 MiB of
input, 8 MiB of response and 300 seconds per request. The CLI never retries uncertain writes.

Diffs, branch review and change feeds: [Changes, Diffs and Change Feeds](../branching/changes.md).

## Blob commands

```text
omnigraph blob get|stat|put|clear <node|edge> <TYPE> <ID> <PROPERTY> --target NAME|ADDRESS [options]
```

`get` accepts `--branch` or `--snapshot`, `--offset`, `--length`, and
`--out <PATH>`. `stat` accepts `--branch` or `--snapshot` and `--json`. `put`
reads `--file <PATH>` or stdin; `put` and `clear` accept `--branch`,
`--if-match <TAG>`, `--json` and `--as` (on a served target, an assertion). See [Blob values](../blobs.md).

## Operator configuration

[Operator configuration](targets.md) owns the version-1 grammar, defaults,
provider protocols, transport limits, credential custody and upgrade procedure.
Use `--operator-config FILE` to select one file; `--config DIR` selects source.
There is no backward compatibility or `target import`. No secrets belong in YAML.

## Managed cluster commands

Account operations use a profile. Resource operations use a managed target
referencing it; see [registration](targets.md#login-and-registration).

```bash
omnigraph login --create-profile work
omnigraph cluster list --profile work --json
omnigraph target add production --profile work --cluster CLUSTER_ID
```

The target pins cluster ID/incarnation and an optional service-attested endpoint.
Data operations require that endpoint. Refresh is explicit; token issuance cannot
retarget an invocation.

| Managed command | Target and behavior |
|---|---|
| `login` / `logout` | Selected `omnigraph` profile (also via a managed target) |
| `cluster create NAME`, `cluster list` | Profile; create returns identity without binding a folder |
| `cluster members list` | Cluster target; list active organization members and identity eligibility |
| `cluster pull --out NEW_DIR [--rev REVISION]` | Download configuration into a new directory |
| `cluster push --config DIR --expected-revision REVISION --message TEXT` | Upload source using an exact revision |
| `cluster plan [--rev REVISION]` | Preview pushed source |
| `cluster apply --plan PREVIEW_ID` | Submit that exact preview |
| `cluster status [DEPLOYMENT_ID] [--wait]` | Observe the cluster or one exact delivery |
| `cluster history`, `cluster cancel DEPLOYMENT_ID` | Observe or cancel managed deliveries |
| `cluster delete --incarnation ID`, `cluster undo-delete --incarnation ID --deletion-id ID` | Assert the target incarnation before lifecycle submission |
| `cluster operation OPERATION_ID [--wait]` | Observe a lifecycle operation using its matching profile or managed target |

Pass `--profile NAME` for account operations and `--target NAME` for resource
operations, or set the corresponding independent default.
`--config DIR` names source files only: managed push accepts it, while managed
plan/apply read pushed source and refuse it. Managed operations never fall back
to direct storage. Self-hosted `validate`, `observe`, `force-unlock`, and
`upgrade-ledger` are unavailable for managed targets.

Authentication uses only the selected owner-local provider. It never falls back
to another profile, source or interactive login. Control-session renewal preserves
the principal and organization and never replays a submitted graph mutation.
Token and helper sources do not establish qualified workload federation.

Managed plan/apply use `--idempotency-key KEY`, `--no-wait`, and
`--timeout SECONDS`. Keep the key and exact request after an uncertain outcome;
replay retrieves the same reservation and changed input refuses. Once an ID is
known, observe it. Polling uses a two-second interval and a default 300-second
local deadline (allowed range 1–3600); a timeout stops the local wait, not the
remote operation. `--no-wait` confirms a reservation, not native acceptance or
activation. Requests refuse redirects and bound their responses.

| Managed deployment result | Exit code |
|---|---|
| Prepared preview, valid observation, confirmed cancellation, or explicit no-wait reservation | 0 |
| Waited result with fresh convergence, active runtime and archived evidence | 0 |
| Native failure, nonconverged result, transport or protocol error | 1 |
| Explicit refusal | 2 |
| Local deadline or unresolved preview replay | 5 |

See [managed lifecycle](managed-lifecycle.md), [team administration](managed-team.md)
and [managed data access](managed-data.md) for custody, permission and bounded
request details. JSON emits one response on stdout; the resolved target,
progress and idempotency information go to stderr.

## Managed data access

A managed target uses the common served graph client, including schema reads,
access introspection, stored-query catalogs, the stdio MCP bridge, branches,
snapshots, history, exports, Blob operations and change feeds. Select a graph
explicitly or use its configured `default_graph`; discovery only lists available
IDs. A separate identity credential authenticates the data endpoint, and applied
Cedar policy decides permissions. Direct-only maintenance, schema changes and
root administration remain unavailable through a managed data endpoint.

## Confirmation rules

`cleanup` changes nothing until `--confirm` is present. Destructive operations
against non-local storage also require interactive confirmation or `--yes`; in
non-interactive and JSON modes they fail closed. The same non-local consent
rule applies to overwrite loads and branch deletion, verb or statement.

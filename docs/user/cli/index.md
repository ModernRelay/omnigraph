# CLI guide

Use `--target` to choose a graph, cluster root or registered server. Use
`--profile` for managed account commands. On commands that need a destination,
choose the applicable selector or configure `defaults.target` or `defaults.profile`.
A schema, query file or deployment bundle supplies input to that destination.

```bash
# Open a graph directly; no registration needed.
omnigraph query sources_for_claim --query queries.gq \
  --params '{"claim":"lower-latency"}' --target ./graph.omni

# Run a stored query through a registered server target.
omnigraph query sources_for_claim --target prod --graph knowledge \
  --params '{"claim":"lower-latency"}'
```

A bare word is a registered name. Write `./local` for a relative path named
`local`. A direct root or server needs `--graph ID` for graph operations unless
its registered target has `default_graph`. A direct graph already identifies
the graph and rejects `--graph`. Commands reject incompatible backend kinds
before making a request.

The CLI prints its resolved destination to stderr before mutations. An invalid
explicit target fails; it never falls back to the default. Folder context,
credentials and discovery responses cannot change the destination.

See the [CLI reference](reference.md) for commands, [operator configuration](targets.md)
for profiles, targets and credentials, or run `omnigraph <command> --help`.
Follow the [upgrade guide](../operations/upgrade.md) when changing versions.

## Create, load, and query a graph

```bash
omnigraph init ./graph.omni --schema schema.pg
omnigraph load --target ./graph.omni --data evidence.jsonl --mode overwrite
omnigraph query sources_for_claim --target ./graph.omni \
  --query queries.gq --params '{"claim":"lower-latency"}' --format table
omnigraph mutate add_source --target ./graph.omni --query mutations.gq \
  --params '{"slug":"incident-review","title":"Incident review"}'
```

`init URI` is the positional shorthand for an inline direct graph target.
Other graph commands take their destination through `--target`.

`load` requires a mode:

- `overwrite` replaces each node or edge type represented in the batch. Types
  absent from the batch are unchanged.
- `append` inserts new entities and rejects duplicate IDs.
- `merge` inserts new IDs and updates existing IDs.

With a server or managed target, omit `--query` to run a stored query by name.
With direct storage, supply the source using `--query FILE` or `-e`.

## Work with branches

```bash
omnigraph branch create review/new-data --from main --target ./graph.omni
omnigraph load --target ./graph.omni --data batch.jsonl --mode merge \
  --branch review/new-data
omnigraph query inspect --target ./graph.omni --query review.gq \
  --branch review/new-data
omnigraph branch merge review/new-data --into main --target ./graph.omni
```

Branch operations are also GQ statements. Statements name their branches
internally and take no `--branch`:

```bash
omnigraph mutate -e 'branch create "review/new-data" from main' --target ./graph.omni
omnigraph query -e 'branch list' --target ./graph.omni --format table
omnigraph mutate -e 'branch merge "review/new-data" into main' --target ./graph.omni
```

See [Branches and commits](../branching/index.md).

## Session settings

`--set NAME=VALUE`, repeatable, gives a [session
setting](../queries/index.md#session-settings) a value for one invocation. A
`set` line in source applies afterward, so the file wins.

```bash
omnigraph query reports --query queries.gq --set merge_lineage=off --target ./graph.omni
omnigraph branch merge review/new-data --into main --set merge_lineage=verify --target ./graph.omni
```

`query`, `mutate` and `branch merge` apply settings to their operation.
`commit changes` and `changes poll` apply them to their change reads, for
example `change_lineage`. Direct `load` applies settings to its staged write; served `load`
refuses `--set` because its HTTP contract has no settings field.

A direct invocation accepts process settings from `--set`, source and the
environment. A server or managed invocation refuses process settings in a
request; those belong to the serving process. A stored query without `-e` or
`--query` takes no `--set` and uses process defaults.

## Read and write Blob values

```bash
omnigraph blob get node Document doc-42 body --target ./graph.omni --out body.bin
omnigraph blob stat node Document doc-42 body --target ./graph.omni --json
omnigraph blob put node Document doc-42 body --target ./graph.omni --file body.bin
```

`blob get` writes bytes to stdout when `--out` is omitted; `--offset` and
`--length` select a range. The CLI reports external references without
following them. `blob put` reads stdin when `--file` is omitted; `blob clear`
sets a nullable cell to null. Both accept `--if-match`. See
[Blob values](../blobs.md).

## Inspect and maintain a graph

```bash
omnigraph snapshot --target ./graph.omni --json
omnigraph commit list --target ./graph.omni --json
omnigraph schema show --target ./graph.omni
omnigraph optimize --target ./graph.omni
omnigraph cleanup --target ./graph.omni --keep 10 --older-than 7d
omnigraph cleanup --target ./graph.omni --keep 10 --older-than 7d --confirm
```

On a running cluster, submit `optimize` through the server as a
[recorded operation](../operations/recorded-operations.md). For direct
maintenance on a cluster graph, stop the server and follow the
[maintenance guide](../operations/maintenance.md) before taking ownership.
Select the root and graph explicitly with `--target ./cluster-root --graph knowledge`.

## Use a server

Configure a server target with `auth: {provider: token, source: {store: {}}}` as shown
in [operator configuration](targets.md), then install its token explicitly:

```bash
printf '%s\n' "$SERVER_TOKEN" | omnigraph credentials set --target standalone --stdin
omnigraph graphs list --target standalone
omnigraph query sources_for_claim --target standalone --graph knowledge \
  --params '{"claim":"lower-latency"}'
omnigraph credentials status --target standalone --json
```

The server target's declared `auth` is the only credential source. There is no
implicit environment override or plaintext credential fallback. `login` and `logout`
manage platform sessions; static tokens use `credentials set/remove`.
The server resolves the actor from authentication; on a served write `--as`
only asserts it. Register remote endpoints before using them.

### Use a server through a Unix socket

Register an HTTPS endpoint for CLI access. The CLI cannot connect to a
`unix://` target. Clients that support Unix sockets can use a
[TCP relay gateway](../deployment.md#unix-socket-access).

## Manage a cluster

For a cluster you operate, `--config DIR` selects the folder containing
`cluster.yaml`. Validate the bundle locally, then preview and apply it against
the same destination:

```bash
omnigraph cluster validate --config ./company-brain
omnigraph cluster plan --config ./company-brain --target ./cluster-root
omnigraph cluster apply --config ./company-brain --target ./cluster-root
omnigraph cluster status --target ./cluster-root
```

These examples bootstrap a local root. To update a running cluster, use its
registered server target. Review the plan before applying: removing a graph
declaration deletes its managed data and history. Keep the deployment ID for
[status or recovery](../clusters/index.md#inspect-and-recover-a-deployment).

For a service-managed cluster, sign in, register its ID as a target, and
preview the configuration already pushed to the service:

```bash
omnigraph login --create-profile work
omnigraph cluster list --profile work --json
omnigraph target add cloud --profile work --cluster CLUSTER_ID
omnigraph cluster plan --target cloud --json > plan.json
omnigraph cluster apply --target cloud --plan "$(jq -r .data.preview_id plan.json)" --json
omnigraph cluster status --target cloud --json
```

Managed planning uses pushed configuration. It takes no local `--config`;
`cluster push --config DIR` uploads the declared sources. See
[managed data access](managed-data.md), [team administration](managed-team.md), [M2M applications](managed-m2m-applications.md)
and the [managed command reference](reference.md#managed-cluster-commands).

## Output and errors

For `query` and `alias`, output selection follows `--json`, then `--format`,
then operator `defaults.output`, then `table`. Aliases have no format field.
Structured execution errors use the selected JSON, JSONL, or TOON format. Mutations
require explicit `--json` for structured errors. Target diagnostics go to
stderr and cannot be suppressed by a quiet flag.

Each invocation reads operator configuration once when needed. Edits cannot
change its destination or presentation defaults during execution. Unknown
fields, duplicate YAML keys and legacy routing sections are errors. Local
commands such as help, version, source validation and skill export do not load
operator configuration.

Output failures return nonzero without undoing completed work or automatically
repeating it. An accepted managed operation retains its recovery identity even
if its normal report cannot be delivered. See
[output formats](reference.md#query-inputs-and-output) and
[diagnostics](../queries/diagnostics.md).

## Give an agent the matching skill

```bash
omnigraph skill export ~/.claude/skills/omnigraph --force --json
omnigraph skill show references/queries.md
```

The binary includes the skill for its CLI version. For a first setup, run
`omnigraph skill show references/onboarding.md` to walk an agent through
creating, querying, branching and merging a local graph.
Export refuses existing files unless `--force`; a later forced export removes
obsolete recorded files only while their bytes remain unchanged. Neither
command reads operator configuration or contacts a server.

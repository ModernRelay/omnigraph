# Upgrading Omnigraph

Check `omnigraph version --json` and `omnigraph-server --version` before
pointing a new binary at existing data. Compare the graph format with
`internal_schema_version` from `snapshot --json` using the source binary.
Plan to move the CLI, server and integrations together.

## Storage upgrade

**Only graphs created fresh at format v20 can open.** Omnigraph 0.18.0
and 0.18.1 created new graphs at v20, but their `omnigraph upgrade`
command converted older standalone graphs to **v19**. Even if the command
succeeded, use the original build to [export and rebuild](#rebuild).
Export each branch you need separately. Each import starts a new graph
without the original commits, snapshots or shared branch ancestry.

A v20 graph must also have schema IR v5 with the current system columns.
A cluster needs ledger v5 and current deployment and operation records.
A matching HTTP contract alone says nothing about these records.

There is no in-place conversion, including offline conversion. On a format
refusal, leave the source intact. Use the build that wrote it to export the
data and [rebuild](#rebuild) at a fresh root. A cluster with an unsupported
ledger requires a [separate cluster](#cluster-cutover), even if some graphs
already use v20. Changing a version number by hand can make an incompatible
record look valid.

Before switching binaries, complete outstanding deployments and reconcile
uncertain operations with the originating build. Quiesce writers, verify a
backup of the entire root, and keep the source executables and operator home.
For local credentials and journals see [operator configuration](../cli/targets.md#upgrade-from-the-old-format).

## Rust compiler API

If you use `omnigraph-compiler`, replace `error::NanoError` with
`error::CompilerError`. Replace `SchemaIR::system_columns()` with
`catalog.system_columns` after calling `build_catalog_from_ir(&ir)`.
The compiler no longer exports `SYSTEM_COLUMNS_LEGACY`. Use
`SYSTEM_COLUMNS_V3` for physical column names and `SYSTEM_COLUMNS_META`
for query references such as `@id`. Bare `id`, `src` and `dst` name
user properties. Replace `NodeType::key_property()` with
`node.key.as_deref()` to read every property of a composite key in order.
`InsertMutation`, `UpdateMutation` and `DeleteMutation` carry
`kind: Option<MutationKind>`, the `node:` or `edge:` a statement wrote; set
`None` for a bare name.

## Stored queries a new release refuses

A release can refuse a query that an earlier release accepted. The sections
after this one name each case. A server type-checks every applied stored query
when it starts. One refused query quarantines its whole graph: reads and the
graph's other queries answer `503` and `GET /graphs` reports it `blocked`,
while healthy graphs serve. The server does not start when no graph is healthy
or `--require-all-graphs` is set ([readiness](../deployment.md#binary)).

`omnigraph queries validate` makes the same check, so correct the queries
before you start the new server:

1. With the new CLI, run `omnigraph queries validate --target <cluster-root>`.
   It reads the queries and schemas the cluster has applied, not your source
   files, and reports each refused query with its code; `--json` carries the
   diagnostic. It needs the cluster's storage root, not a server address. It
   takes no lock and writes nothing, so it can run while the earlier server
   serves.
2. Correct each reported query in the bundle. With the new CLI, check the
   bundle with `omnigraph cluster validate --config <bundle>` and other `.gq`
   files with `omnigraph lint`.
3. Deploy the corrected bundle with a release that accepts it. Where the
   earlier release accepts the correction, deploy it through the server that
   is running, with that release's CLI. Otherwise stop the earlier server and
   apply the bundle to the cluster root with the new CLI
   ([direct deployment](../clusters/index.md#direct-deployments-and-conversion)).
4. Run step 1 again. Start the new server when it reports no refused query.

If the new server already runs with a graph blocked, apply the corrected
bundle to it ([deploy without restarting](../clusters/index.md#deploy-without-restarting));
the graph becomes ready without a restart. `cluster plan` through that server
is refused until then. If the new server exited at startup over a refused
query, the cluster's lock stays held. Transfer ownership as
[writer topology](../deployment.md#writer-topology) describes before you apply
the correction or start a server of either release.

A cluster this release cannot open refuses step 1. It moves by
[cluster cutover](#cluster-cutover), where step 2 checks the bundle before its
first apply.

## Mutations on a shared type name

A mutation that names a type both a node type and an edge type declare must
say `node:Name` or `edge:Name`; the bare name is refused with `T62`. Earlier
releases ran it on the node type. Find the affected stored queries with the
new CLI before you start the new server: see
[before you upgrade](../mutations/shared-type-names.md#before-you-upgrade).

## Mutations that omit a required `@embed` vector

An `insert` or `replace` that assigns the source of a required `@embed` vector
but not the vector is refused with `T12`. Earlier releases accepted the query and
refused every run of it with `missing required property`. Assign the vector
from a parameter, or remove the query. Earlier releases accept the corrected
query, so deploy it before you switch binaries: follow
[stored queries a new release refuses](#stored-queries-a-new-release-refuses).

## Rust storage API

The engine and control plane use the same `omnigraph_storage::StorageAdapter`.
Custom adapters must return `StorageResult<T>` and implement
`read_text_versioned_if_exists_bounded` with one bounded read of the value
and its version. Forward the captured binding, I/O scope and read-through
mount when wrapping an adapter. The engine re-exports the trait,
`StorageResult` and `StorageError` in `omnigraph::storage`.
Use `?` to convert a storage error to `OmniError` at the engine boundary.

## Full-text index upgrade

On a graph this build can open, check each branch with [index status](index-status.md).
Lance 15 retains English negation. A query for `not` now matches “not once seen”.
On each live branch that uses full-text search, rebuild indexes built with the previous analyzer:

```bash
omnigraph index rebuild --kind full-text --target ./graph.omni --branch main --as operator --json
```

Follow the [full-text maintenance procedure](maintenance.md#rebuild-full-text-indexes)
for authorization, tokenizer changes and result checks. A rebuild publishes one
graph commit. Earlier snapshots keep their original indexes and may refuse full-text search.
Running `optimize` preserves their analyzer generation.

### Unsupported index inventory

A missing physical index kind or unsupported index format makes the rebuild
refuse before publication. Use compatible old tooling for a controlled
[export/import rebuild](#rebuild), or restore a trusted backup with supported
inventory. Keep the source intact; do not guess an index kind or edit metadata
to bypass the refusal.

### Cluster state and rollback

Keep the original cluster and application configuration until the replacement
has passed verification. Before sending writes to the new cluster, rollback
means routing clients back to the original fleet and root. After writes begin,
reconcile them before switching back. Never run old and new fleets against
the same root.

## S3 roots that name two keys

If the refusal names two keys for an `s3://` root, an earlier release split the root’s objects between them.
Export each graph with that release and [rebuild](#rebuild) it under a plain prefix.
If the refusal names another spelling, finish any outstanding deployment with the earlier release, then use that spelling.
If it gives no replacement, choose a plain prefix.

## What an export/import rebuild preserves

This table describes rebuilding a graph at a new URI for a graph-format change,
not the full-text index rebuild above. An index rebuild retains the existing
graph's entities, branches, and history.

| Preserved | Starts fresh |
|---|---|
| Nodes and edges in the exported branch | Commit history |
| IDs and property values | Branch topology |
| Stored vectors | Old snapshots |
| Managed Blob values | Physical indexes and layout |

Export each branch you need separately. Each import becomes an independent
main branch in a new graph; shared ancestry is not reconstructed.

## Choose the export binary

For a known older format the refusal names a release or development build
to look for. A stamp can persist across releases, so prefer the executable
that last wrote the graph. For a graph converted to v19 by Omnigraph
0.18.1, use 0.18.1 to export it.
Consult that build’s help for target syntax, branch selection and authentication.
If an older binary refuses newer data, use the build that wrote the newer data.
Keep its private credentials and outstanding requests with that build.

## System-column upgrade (legacy spellings)

The current graph uses physical `__id`, `__src` and `__dst` columns. In schema
constraints use `@src` and `@dst` for edge endpoints, for example
`@unique(@src, @dst)`. Update your exported schema and queries before loading
data. Check properties starting with `_` against the [reserved names](../schema/index.md).

## Rebuild

Stop all writers, including embedded and direct CLI writers. Export the schema
and the JSON Lines data for each branch you need with the source binary.
For example, if `./old/omnigraph` is the 0.18.1 executable that converted a
local graph to v19, export its main branch with these commands.

```bash
./old/omnigraph schema show --target ./graph-old.omni > schema.pg
./old/omnigraph export --target ./graph-old.omni --branch main > graph.jsonl
```

Check where the source export stores identity. If it uses `data.id` for
identity, move that field to the top level. Only run this rewrite for such
exports. A current export already uses top-level `id` and may also have a
user property named `id` inside `data`.

```bash
jq -c 'if has("id") then . elif (.data | has("id")) then .id = .data.id | del(.data.id) else error("missing identity") end' \
  graph.jsonl > graph-current.jsonl
```

Check keyed ids against the destination schema. For example, a numeric key
of `42` needs `"42"` as its id, and a Date key of `2024-01-01` needs `"19723"`
(the day count). Composite keys use the full tuple. If ids change, update
every affected edge endpoint by node type and recalculate or omit ids on
keyed edges. Resolve any ambiguous references at the source. The loader
never rewrites ids or endpoints.

Review the [batch format](../mutations/index.md#bulk-loading) and edited
schema. Initialize a fresh destination. Use the original `graph.jsonl` in
both commands below if the export already has current identities.

```bash
omnigraph init --schema schema.pg ./graph-new.omni
omnigraph load --check --mode overwrite --data graph-current.jsonl --target ./graph-new.omni
omnigraph load --mode overwrite --data graph-current.jsonl --target ./graph-new.omni
omnigraph snapshot --target ./graph-new.omni --json
omnigraph schema show --target ./graph-new.omni
```

Repeat with a separate destination for each branch. For a cluster-managed
graph, create the destination through [cluster cutover](#cluster-cutover)
and load through its server.

## Rust loader API

Replace `Session::ingest` and `ingest_as` with `load_as`. For files use
`load_file_as`. Pass `Some("main")` as the base to fork a missing branch
from main. With `None`, the destination must exist. Read counts from
`LoadResult.nodes_loaded` and `edges_loaded`. In every mode, check for
duplicate members, unknown fields and mistyped values before sending JSON.

## Verify before cutover

At minimum:

- compare entity counts by type;
- run representative queries and mutations in a staging copy;
- sample IDs, vectors, null values, and Blob values;
- rebuild or reconcile declared indexes with `optimize`;
- verify server policy, stored queries, and external Blob access in the target
  cluster;
- keep the old graph read-only until the new fleet is serving successfully.

Embeddings are copied as stored vectors; they are not regenerated. If the model
changed, re-embed after the import.

External Blob references require the target graph's allow-list to admit the
same sources. A direct-store CLI has no cluster allow-list and therefore cannot
admit new external references. Rebuild such data through a configured cluster
server or an embedded host that installs the policy. See
[Blob values](../blobs.md).

## Cluster cutover

The cluster ledger assigns each new graph a root under
`<cluster-root>/graphs/<graph-id>.<incarnation>.omni`. Removing and declaring
the same ID again creates an empty graph at a new root. Choose a cutover below.

- **New graph ID in a compatible cluster.** This option requires a current
  cluster with readable graphs and records. Add (for example)
  `knowledge-next` with the desired schema, query, provider, and policy
  bindings. Validate, plan, and submit `cluster apply --target <server-target>
  --config <bundle>` so the running
  owner creates and activates its recorded root. Load through that server, verify
  the new ID, back up what you need, and move clients. Removing the old declaration
  and applying deletes its managed storage and all retained history.
- **Separate cluster root.** Use this route for incompatible data. Keep the
  same graph ID if desired. Review a copy of the source bundle and keep
  the original cluster untouched. Bootstrap a separate root following
  [cluster bootstrap and ownership transfer](../clusters/index.md#bootstrap-a-cluster).
  Validate the bundle, then for a local root plan and apply with
  `--target ./cluster-new --config ./new-bundle`; any `storage:` assertion must
  match that selected root, and changing `storage:` alone never selects it. After direct apply, establish
  that its owner and accepted I/O have settled, then release its exact retained
  lock as that procedure requires. Start the new server against the new root,
  load through its server target, verify, and move clients to it. This preserves
  the public graph ID while changing the whole deployment artifact.

In either case, quiesce writers before export and cutover. External Blob
references must be loaded through a policy-aware server or embedded host after
the target allow-list is applied.

Do not run a mixed fleet of binaries that disagree on the storage format. Do
not edit internal metadata, overwrite the source root with `init --force`, or
copy files or backing datasets between graph roots.

# Targets, Storage and Credentials

How a command picks its destination, where graph bytes live, who owns which
configuration, and how credentials are held. Command shapes are in
[`commands.md`](commands.md); cluster deployment is in [`cluster.md`](cluster.md).

## Selecting a destination

Select one complete destination with `--target NAME|ADDRESS` or the operator
file's `defaults.target`. Every backend invocation prints the resolved target to
stderr; machine results remain on stdout. An unknown or unsupported target
refuses without fallback. Source files and current directories never select a
backend. `--config DIR` is source input only.

- Direct graph: `--target ./graph.omni` or a registered `kind: direct, scope: graph` entry.
- Direct cluster root: `--target ./cluster --graph knowledge`; registered root targets can set `default_graph`.
- Server: `--target production --graph knowledge`; the registered target owns endpoint and one auth provider.
- Managed: `--profile work` for account operations; a managed target references that profile and pins cluster ID/incarnation. Graph operations need its endpoint and `--graph` or `default_graph`.
- Direct targets support local files, plus an inline `s3://` cluster root for `cluster plan/apply/status/force-unlock` and `optimize`/`index build`/`index rebuild`/`cleanup --graph` while the server is stopped. Each direct writer on the root takes the admission lock. A converged local or S3 `cluster apply` releases it after its writes settle. Maintenance and an unconverged writable apply retain admission. If release is unconfirmed, compare the apply's admission ID with the current `lock_id` in `cluster status --json`. Only force-unlock a matching lock after its writer has stopped and its I/O has settled. An inline `s3://` graph (no `--graph`) also serves the direct reads (`query`, `export`, `snapshot`, `diff`, `schema show`, `branch list|diff|merge-base`, `commit list|show|changes`, `blob get|stat`) and the writes that create and fill a graph nobody serves (`init`, `schema apply`, `load`); `mutate`, `branch create|delete|merge`, `commit publish|drop`, `blob put|clear` and `changes` on cloud storage go through a server. Other cloud-direct, catalogue and Unix socket targets are unsupported. Remote inline URLs must be registered.

Bare target names resolve from the operator file; use `./` for relative inline
paths. `init --schema schema.pg ./graph.omni` is the sole positional backend
address convenience. `--as ACTOR` attributes supported direct operations, is
the actor a cluster graph's applied policy judges them by, and
names the actor `access` reports for direct storage;
served targets derive their actor from credentials and send `--as` as the
`Omnigraph-If-Actor` assertion, refusing a mismatch with `actor_mismatch` and
exit 4; managed targets refuse it. `--yes` supplies explicit
consent for destructive nonlocal operations. There is no quiet switch for the
destination line.

## Output, receipts and managed changes

`query` and `mutate` invoke stored queries by positional name, or accept
`--query FILE` / `-e SOURCE`. Use `--params` or `--params-file`, never interpolate
values into query source. Reads support `--format table|json|jsonl|csv|kv|toon`;
`--format toon` encodes the same document as `--format json` in TOON;
`query --format arrow` writes an Arrow IPC stream from a direct target to a
redirected stdout ([`commands.md`](commands.md#output-formats-and-positions));
`--json` preserves exact receipt/error structure. Inspect `commit` and
`graph_commit_id` after uncertain writes; do not infer safe retry from a timeout.

Managed source changes use `cluster push --config DIR --expected-revision REV
--message MSG`, then `cluster plan --rev REV`, then `cluster apply --plan
PREVIEW_ID`, all with the same cluster target. Managed plan/apply reject local
`--config`, wait until `--timeout` (default 300 seconds), and return on acceptance
with `--no-wait`. A timeout cancels nothing and submits nothing new: resume
by repeating `plan` with the same `--rev` and the printed `--idempotency-key`. Creation
returns identity; it does not select a new target or bind a folder. Providers never
fall back to each other. Preserve unresolved folder lifecycle evidence and
reconcile it with the CLI that recorded it, using the original principal and
operation ID or idempotency key.
Even a retired pending file can represent unresolved work. Only after confirming
the final outcome, move the records named by `legacy_lifecycle_custody` intact to
a private archive outside the project. Retain accepted history. When it requires
`--idempotency-key` for managed create, delete or undo-delete, use the original
key for an exact retry and a new key only for a distinct request.

For direct recovery, `cluster apply --target ROOT --deployment-id ID
--writers-stopped` has no `--config`: it reconciles an existing attempt. A fresh
apply with a caller ID requires explicit `--config`, and reusing an existing ID
only observes that attempt. Full command shapes and bounds live in
[commands](commands.md) and [cluster operations](cluster.md).

## Storage

A graph's bytes live in one of four URI families, two of them previews:

- **Local filesystem** — a path or `file://` URI. The target selects the graph or cluster root explicitly; a source directory does not select storage. Local development needs no object store.
- **S3-compatible object storage** — AWS, Railway, Tigris, etc. (`s3://bucket/prefix`). Authenticate with the standard `AWS_*` environment contract.
- **Azure Blob storage preview** — `az://container/prefix`. Reads and Azurite qualification are available, but Azure is not production-supported; every write or maintenance process must be launched through the root-scoped `omnigraph-azure-admission` wrapper.
- **Google Cloud Storage preview** — `gs://bucket/prefix`, through the embedded Rust API only: cluster roots, CLI targets and servers refuse it. Configure with `GOOGLE_*` variables only; an unprefixed Google option name such as `BEARER_TOKEN` or `SERVICE_ACCOUNT` is refused.

Direct CLI targets are local, with two exceptions: a stopped S3 cluster accepts
an inline `s3://` cluster root for `cluster plan/apply/status/force-unlock`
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

## Deployment and access

- **Cluster deployment — the only way to serve.** A `cluster.yaml` declares the
  whole deployment (graphs, schemas, stored queries, policies, optional S3/Azure
  `storage:` root); `omnigraph cluster apply` converges it and
  `omnigraph-server --cluster .` (or `--cluster s3://bucket/prefix`,
  config-free) serves it. A successful, converged local or S3 direct apply
  releases admission. For a retained lock or an unconfirmed release, follow the
  exact-ID recovery steps in [`cluster.md`](cluster.md) before starting the server. Send later
  changes with `cluster apply --target NAME --config DIR` using a registered server target.
  See [`cluster.md`](cluster.md).
- **Direct / embedded access — no server.** Address a graph's storage directly
  with a local path or `--target file:///absolute/path/graph.omni`; `init` also accepts its creation URI positionally.
  There is **no single-graph server mode** — the server is cluster-only.
- **Agents — one path per place.** In a terminal, an agent runs CLI commands
  with `--target`, or connects its MCP client to an existing server target with
  `omnigraph mcp --target NAME` (see [`commands.md`](commands.md), MCP for agents);
  in Studio's agent panel it uses Studio's gateway. No path starts a server.

## The two config surfaces

The team owns `cluster.yaml` and referenced schemas, queries and policies.
The operator owns the `version: 1` document at `~/.omnigraph/config.yaml`.
`OMNIGRAPH_HOME` changes the operator directory; `--operator-config FILE`
selects one replacement file without merging. `--config DIR` is deployment source.
The primary [operator reference](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md) owns the complete
schema, providers, transport, defaults and upgrade procedure.

All operators with version 1 credential bindings, including those using environment
tokens, need a fresh `OMNIGRAPH_HOME`. Resolve old work and interrupted renames
with the original CLI first. Preserve the old home, copy only the operator YAML,
then sign in again or restore the token source. `config validate` checks the YAML
and can pass even when version 2 bindings are required for credential resolution.

Profiles pin API/organization and own one auth provider for one identity. Managed targets
reference a profile and pin cluster ID/incarnation; standalone server targets
own endpoint/auth. Direct graph/root targets use absolute local `file://` URIs.
Every standalone target owns a single auth provider; use separate targets for
different identities at the same endpoint. Managed
targets use their pinned profile; default/global profiles cannot override it. `defaults.profile` and `defaults.target` apply only to their command
classes. A graph selector overrides target `default_graph`; direct graphs reject
it. Read output defaults to `table`. Whole-document validation is offline.

```bash
omnigraph config validate
omnigraph login --create-profile work
omnigraph cluster list --profile work --json
omnigraph target add production --profile work --cluster CLUSTER_ID
omnigraph target inspect production --resolved --json
omnigraph credentials status --profile work --json
```

Never put secrets in configuration. Providers are `omnigraph` (managed device
login), `token` (exactly one `store`, `env` or `file` source), `exec` (absolute
argv, bounded JSON protocol), managed-only `oauth_client_credentials` (explicit
HTTPS token endpoint, client ID and env/file client secret; `organization
m2m-applications create --create-profile` writes one), and standalone-only
`anonymous`. No fallback is allowed. Static installation uses
`credentials set --stdin`, not login; existing
entries require `--replace`. Managed credentials require `--profile NAME`; standalone
credentials require `--target NAME`. Status never uses network/helpers or prompts; secure-store availability
and identity remain unknown without reading secrets. Export is raw bearer-plus-newline to a pipe
only, never terminal/file output; managed-target export releases data access; `--profile` exports control access.
Neither exports refresh tokens. Read the reference before using credential commands.

Use `config rename-profile FROM TO` or `config rename-target FROM TO` to preserve custody and update
references/defaults. An interrupted rename needs `config recover-rename` against
the same operator file; conflicting edits refuse. These commands have no `--json`.
Changing a profile's principal requires `login --profile NAME
--replace-principal NEW_PRINCIPAL_ID`, matching the verified new identity and
invalidating old derived credentials. See the primary operator reference.

`login --create-profile NAME` explicitly creates a new profile, defaulting its API
to `https://platform.omnigraph.dev`. Pass `--organization ID` when the person
belongs to several organizations. An interactive login offers a choice.
With `--json` or nonterminal input, it returns `organization_required` and
the available organizations. `organization list --profile
NAME` shows the IDs. Bare login uses `defaults.profile`; it never
creates a missing profile. Neither form changes routing defaults. Operator YAML
may be read-only; credential metadata stays in writable `OMNIGRAPH_HOME`.
Credentials retain their expiry through discovery and are checked before dispatch.
Transport defaults to verified system TLS and direct routing, ignoring proxy
variables unless opted in. Custom CA plus HTTPS proxy is refused. This model
qualifies neither BYOC private routing nor workload federation. Direct aliases
cannot execute the server-owned stored-query registry. Credentials and
discovery never supply a missing destination.

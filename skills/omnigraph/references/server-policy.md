# HTTP Server and Cedar Policy

Use this reference for a cluster-served graph. The server is cluster-only; CLI
commands can instead open local graph storage directly when their help permits it.

## Start a server

```bash
export OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-alice":"replace-with-a-secret"}'
omnigraph-server --cluster file:///absolute/company-data --bind 127.0.0.1:8080
omnigraph-server --cluster s3://bucket/prefix --bind 0.0.0.0:8080
```

A scheme-qualified `--cluster` (`file://`, `s3://`, `az://`) is the storage
root `cluster apply` wrote. A bare path boots as a config directory, using its
`cluster.yaml` `storage:` root, or the directory itself when none is declared.

The server loads the cluster's applied revision and serves each graph under
`/graphs/{graph_id}`. `cluster apply --target <server>` activates schema,
stored-query, policy, provider and Blob-rule changes, new graphs and graph
removals without a restart; a direct `cluster apply` needs the server stopped.
There is no single-graph server mode. On local and S3 roots a clean shutdown
releases the server's cluster lock, and on S3 a restarted server takes over a
crashed predecessor's lock through its lease. A local server that exited
uncertainly, any Azure server, and every direct CLI writer on the cluster
root (`load`, maintenance, a `cluster apply` that fails or does not
converge, and any `cluster apply` on Azure; a standalone graph takes no
cluster lock) keep the lock: once that
owner's writes have settled,
clear it with `cluster force-unlock <LOCK_ID>` before the next start (see
[cluster mode](cluster.md)).

`--base <URI>` beside a URI `--cluster` starts the server on an empty root as
a graph shallow clone of the cluster at the base: it serves the base's graphs,
policies and stored queries, writes only under `--cluster`, and never writes
the base. Keep the base at rest (no server on it, no `cluster apply` to it)
while a clone exists, run no other process on the clone root, and pass the same
`--base` on every restart; a root that was served this way is refused without
it. Such a server refuses `cluster plan` and `cluster apply` through it, and
`--base` excludes `--bootstrap-handoff`, `--data-token-trust` and
`--oidc-identity-trust`. It has no test on S3 yet.

Shutdown is bounded by `--shutdown-grace-seconds` (else
`OMNIGRAPH_SHUTDOWN_GRACE_SECONDS`, default 25; `0` cuts off immediately). At
SIGTERM readiness turns off and in-flight requests drain; a clean drain exits
0 and reaching the deadline exits 2. Give the orchestrator a longer
termination grace. Check rollout readiness with `GET /readyz`, not `/healthz`.

## Route families

| Route family | Purpose |
|---|---|
| `GET /healthz`, `/openapi.json` | Process metadata |
| `GET /readyz` | Replica readiness, applied revision and served/ready/loading/blocked counts |
| `GET /graphs` | List graphs with their availability (`graph_list`) |
| `POST /cluster/plan`, `POST /cluster/deployments`, `GET /cluster/deployments` | Plan, submit and inspect current deployment status (`config_manage` or delegated `deploy`) |
| `GET /cluster/deployments/{id}` | Poll with current deployment permission. Only the owner or authenticated initiator can read the retained receipt |
| `/graphs/{graph_id}/query`, `/mutate` | Inline GQ reads and writes |
| `/graphs/{graph_id}/mutate/if-graph-commit` | Conditional inline mutation (header `Omnigraph-If-Graph-Commit`) |
| `/graphs/{graph_id}/queries` | List/invoke stored queries; `/queries/{query_name}/if-graph-commit` for conditional writes |
| `/graphs/{graph_id}/load`, `/load/ndjson` | Bounded atomic loads |
| `/graphs/{graph_id}/load/check`, `/load/ndjson/check` | [Validate without writing](data.md) with the same permissions |
| `/graphs/{graph_id}/blob` | GET/HEAD one Blob cell; PUT/DELETE replace or clear it (`change`) |
| `/graphs/{graph_id}/branches` | Create, list (`?detailed=true` adds head, start and times), delete and merge (`dry_run: true` previews); `GET /branches/diff` and `/branches/merge-base` review a branch |
| `/graphs/{graph_id}/snapshot`, `/commits` | Snapshot and paged history; `GET /commits?listing=unpublished\|unattached`, `POST /commits/{commit_id}/publish`, `DELETE /commits/{commit_id}` |
| `/graphs/{graph_id}/commits/{commit}/changes`, `GET /graphs/{graph_id}/diff` | One first-parent commit diff; net change between two branches or commit ids |
| `GET /graphs/{graph_id}/changes`, `POST /graphs/{graph_id}/changes/baseline` | Poll a feed or capture a baseline |
| `GET /graphs/discovery` | Graph ids and names for any valid identity credential |
| `/mcp` | MCP endpoint; see [MCP, OIDC sign-in and logs](#mcp-oidc-sign-in-and-logs) |
| `/graphs/{graph_id}/schema` | Read the accepted schema |
| `/graphs/{graph_id}/export` | Stream a branch snapshot |
| `GET /graphs/{graph_id}/access` | The caller's actor and allowed actions (`?branch=`, `&target_branch=`); check before a write instead of learning from a 403 |

Use only documented keys. Put `branch` in the body for JSON loads, mutations
and stored queries, and in the URL for raw NDJSON loads. For a merge preview
send `"dry_run": true` in the JSON body. Unknown JSON request fields and
branch selectors return `400`. Older servers can ignore them and write to `main`.

Every request to a graph, registry or deployment route must carry exactly one
`Omnigraph-Http-Api: 1` header; a missing, repeated or other value is
refused with `400 api_contract_mismatch` before graph access. Responses carry
the same header. `/healthz`, `/readyz` and `/openapi.json` need none. Upgrade
the CLI, server and HTTP clients together.

There is no schema-apply route: change a served graph's schema with
`cluster plan`/`cluster apply`.

Canonical `/query` JSON reports `columns` in projection order and includes the graph commit
pinned with its rows when the read snapshot has an effective graph head. The CLI rejects
responses with a mismatched `row_count` or row fields outside `columns`. Null fields may
be omitted. Exact write receipts and conditional semantics are summarized in
[commit changes and feeds](changes.md). Blob delivery is in [Blob values](blobs.md).

Canonical `/query` accepts `branch list` and the branch reads `branch diff`,
`branch merge-base` and `branch merge … dry run`; `/mutate` accepts `branch
create`, `branch delete`, `branch merge`, `commit publish` and `commit drop`
with no request target, name or params, and `load csv` with the request
`branch` as its target. Branch and commit statements return branch outcomes, not ordinary data-mutation receipts; see
[branch statements](changes.md#branch-statements). `/schema` reports `schema_source`,
physical `system_columns` and read-only `catalogue_source`. GQ uses `@id`/`@src`/`@dst`.

`/readyz` is unauthenticated and contains no graph names. It identifies the
applied revision this process booted from, reports `ready: false`/HTTP 503 while
a graph is loading, when a nonempty inventory has no ready graph, and while
draining, and includes `served_graph_count`, `ready_graph_count`,
`loading_graph_count` and `blocked_graph_count`, plus, once its background probe has run,
`index_counts` (declared indexes of `main` counted by state: current, missing, lagging, incompatible, unbuildable; counts only). `GET /graphs/{id}/index-status` names them, gated like a read. Authorized `GET /graphs`
returns one `graphs` list with each graph's `state`, availability, `action`
and, when blocked, `failure`; a request to a blocked graph answers
`503 graph_unavailable`, not `404`, to an identity credential and to a caller
holding any permission on the graph or `graph_list`. Healthy graphs keep serving unless startup
uses `--require-all-graphs`; an applied empty cluster can be ready, while a
nonempty cluster with every graph failed refuses startup. A readiness request
never activates a revision.

## Authentication and actor identity

Bearer tokens map actors at the server boundary. Request headers and bodies
cannot choose another actor. Configure token sources on the server process;
clients configure `auth: {provider: token, source: {store: {}}}` on `production`
using the [operator reference](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md), then install it:

```bash
printf '%s\n' "$TOKEN" | omnigraph credentials set --target production --stdin
omnigraph query get_person --target production --graph knowledge
```

A server with no credential source (static tokens or signed-token trust) and no
policy refuses to start unless explicitly
given `--unauthenticated` (or `OMNIGRAPH_UNAUTHENTICATED=1`). Use that only on a
trusted development network. A graph without a policy denies every action to
every token, reads included, because tokens are not scoped to graphs; apply a
policy to each graph. `OMNIGRAPH_ALLOW_READS_WITHOUT_POLICY=1` in the server's
environment lets every static token `read` every graph without a policy, as
before.

Managed signed data credentials are a separate token source, enabled with
`--data-token-trust <file>`. The trust file binds keys to the exact deployment;
tokens select an immutable principal actor. The server accepts only
version-2 identity credentials, which carry no permissions; version-1
restricted credentials are not accepted.
That actor (`principal:<immutable-id>`) must itself be permitted by the applied
Cedar policy, or every graph request is denied; an identity credential can
still list graph ids through `GET /graphs/discovery`. Trust changes need a
restart.
Control-plane login does not grant data access. See
[managed data credentials](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/managed-data.md).

## MCP, OIDC sign-in and logs

`/mcp` is mounted whenever the server has a credential source (static tokens,
`--data-token-trust` or `--oidc-identity-trust`). It lists a tool for every
non-streaming graph operation, writes included, and each call runs its HTTP
route under the caller's actor and that route's Cedar action: narrow an
agent's policy to keep it read-only. The `query` tool takes GQ source or a
stored read's `name`. No server flag narrows the tool list; policy alone
decides. List every non-loopback `Host` with `--mcp-allowed-host`. `/mcp`
needs no `Omnigraph-Http-Api` header. A successful MCP read over the fixed 96 KiB
read budget is refused with `result_too_large`, naming it: narrow the read with
filters, a lower `limit` or fewer properties. `--mcp-setup-url` returns a
`setup` link with a successful, empty `graphs` list.

`--oidc-identity-trust <file>` admits OIDC access tokens (for example an MCP
client's OAuth sign-in) as `principal:<id>` actors and serves the
protected-resource metadata. Tokens carry no permissions; applied Cedar
decides. An unadmitted identity gets `403 not_admitted`, and an expired
admission snapshot `503` with `Retry-After`; signing in again fixes neither.
`GET /graphs/{graph_id}/access` also reports the token's OAuth `client_id`.

Logs go to stdout (`OMNIGRAPH_LOG_FORMAT=json` for JSON, level from
`RUST_LOG`). OTLP trace export is off unless `OTEL_EXPORTER_OTLP_ENDPOINT` is
set; JSON logs carry `trace_id`/`span_id`. Even on HTTP 200, check
`event=mcp_tool_completed` for `mcp_tool`, `outcome` and `error_type`.
Reconcile an uncertain write before retrying. A publication with an unknown
outcome is logged with its graph commit in a `publication` field. See
[MCP](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/mcp.md) and
[logs and traces](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/observability.md).

## Cedar actions

Graph-scoped actions are:

| Action | Covers |
|---|---|
| `read` | Queries, snapshots, branches, commits, Blob reads, and change polling |
| `export` | Export and change-feed baseline capture |
| `change` | Mutations, loads, `load csv` (and its `explain` source probe), and Blob put/clear |
| `schema_apply` | Schema changes: `cluster apply --target` needs it on each existing graph whose schema changes |
| `branch_create`, `branch_delete`, `branch_merge` | Corresponding branch operation |
| `branch_claim` | Explicit claim of a branch's writer epoch by the direct CLI or embedded engine |
| `commit_publish`, `commit_drop` | Publish or drop an unpublished commit; drop an unattached commit |
| `maintain` | Optimize, index builds and the full-text rebuild; `change` admits none of them |
| `reclaim` | Cleanup, which permanently removes unretained history |
| `invoke_query` | Entry to a stored query |
| `admin` | Reserved; no current public operation |

`graph_list` controls `GET /graphs`. Keep it in a separate rule.
`config_manage` gives full cluster management. To delegate deployments,
grant `deploy`, adding `policy_manage` for graph policies and
`infrastructure_manage` for graph lifecycles, embedding providers and
external Blob access. The latter requires trust with the host's credentials.
Only `config_manage` may change cluster policy. Review `policy_admin_escalation`
for actors who can give themselves graph or cluster permissions, and
`policy_infrastructure_trust` for actors trusted with provider credentials.
Validation lists all such actors. Plans warn on new authority.
A stored read needs
`invoke_query` plus `read`; a stored mutation needs `invoke_query` plus
`change`. A denied and unknown stored-query name both appear as `404` to a
caller lacking `invoke_query`. A load needs `change` on the destination. For
a missing destination, `from` also requires `branch_create` from the base to
the new branch, even for `--check`. A mutation that names `from` requires
`branch_create` from the base to its branch whether or not the branch exists,
unless that branch is `main`. A merge with `delete_branch` needs
`branch_delete` for cleanup (a denied deletion leaves the merge successful).

## Declare and test policy

Bind one bundle to graph ids and another, if needed, to the cluster scope:

```yaml
# cluster.yaml
policies:
  graph-access:
    file: graph.policy.yaml
    applies_to: [knowledge]
  server-access:
    file: server.policy.yaml
    applies_to: [cluster]
```

Policies are allow-only; omit a grant to deny it:

```yaml
version: 1
groups:
  readers: [act-alice, act-bob]
rules:
  - id: readers-can-read
    allow:
      actors: { group: readers }
      actions: [read]
      branch_scope: any
  - id: readers-can-invoke
    allow:
      actors: { group: readers }
      actions: [invoke_query]
```

Use `branch_scope` for `read`, `export`, `change` and `maintain`. Use
`target_branch_scope` for `branch_delete`, `branch_claim`, `schema_apply`,
`commit_publish` and `commit_drop`. Only `branch_create` and `branch_merge`
accept either scope or both. All other actions take no branch scope.

For creation or merge, set `branch_scope` on the source and
`target_branch_scope` on the destination in **one rule** to require both.
Separate rules grant independently. Omitting a scope means `any`. The other
values are `protected` and `unprotected`, decided by exact membership in
`protected_branches`, including for `main`. A start at a commit checks the
branch that wrote it. Neither operation requires or grants source `read`.
`policy validate` warns if one end is restricted and the other omitted.
Set the omitted scope to `any` if intentional. Split transfers from `change`
to set a destination scope.

```bash
omnigraph policy validate --target ./company-data --graph knowledge
omnigraph policy test --target ./company-data --graph knowledge --tests policy.tests.yaml
omnigraph policy explain --target ./company-data --graph knowledge \
  --actor act-alice --action read --branch main
```

The `policy` commands evaluate the cluster's **applied** bundles, not draft
files: run `cluster validate` on the draft, then `cluster apply`. A live apply
can update existing bundles and their bindings; the server drains affected
requests before activating the new permissions. Current applied permissions
authorize the deployment, so a newly granted administrator cannot authorize
that grant.
Each action is answered by the bundle the server asks for it: a graph action
by the bundle bound to `--graph <id>`, `graph_list` and management actions by the
bundle bound to `cluster`. `validate` checks both, each as its own kind, and
`test` runs each case against its action's bundle. There is no fallback
between the two: an action whose scope has no applied bundle is refused.

Check `policy_implicit_transfer_scope` warnings for unintentionally open
transfer sources or destinations. Review each `policy_indirect_read` warning in `cluster validate` or
`cluster plan` before deployment. `policy validate` reports the applied
bundle's warnings on stderr. Check all named rules and groups together. The actor can use
`branch_create` or `branch_merge` and can query or export the destination
but can do neither on the source. The check reports all such transfers,
including future branches, without changing permissions. If the warnings
exceed 16 MiB, cluster commands flag the incomplete report with
`policy_analysis_failed`. Review the rules before deployment.
Run `cluster plan` to compare current and proposed grants. Check gains,
losses, surviving groups and changed branch protection. Graph-wide read
can omit a name. Branch creation and merge check both names. Inspect
`policy_inherited_access` and `policy_fork_access_retained` by branch
lifetime and starting commit. Save repeated `cluster plan --json` outputs
and compare graph and lifetime IDs in the warning messages. A reused name
can refer to a different fork. Losing creation or source access leaves
existing forks readable under their own grants. If `policy_fork_review_incomplete`
appears, have an operator with current read access review the forks.

Use the cluster policy's optional `invariants` list to require checks.
`no_indirect_reads` rejects single-policy transfers into visible branches
from hidden sources. After bootstrap, `no_new_graph_permissions` freezes
graph and catalogue grants and `no_new_cluster_permissions` freezes cluster
and inventory grants. Validate the source, then plan against the target.
Applied and proposed constraints both bind the deployment. Inspect
`policy_invariant_violation` before proceeding. Relaxing a constraint
requires a separate authorized policy change.

After an interrupted first deployment, reconcile the original ID. To
finish creating a missing graph under the freeze, use a new ID, current
authority and the exact original input while every incomplete receipt is
retained. A management-only `bootstrap_serving` cannot set the graph
freeze. Deploy graph grants before enabling it.

## Direct access is a separate trust boundary

Served requests always use the server's policy engine. Embedded engine hosts
can also install a policy engine, and every mutating engine entry point then
enforces it.

A direct CLI write or maintenance command on a cluster graph (a root
target with `--graph`, or the graph's own store) installs the policy the
cluster applied to that graph, the one `omnigraph access` reports. It refuses
an actor the policy does not admit, or no `--as`, with `forbidden` before any
effect, as the server would. A standalone graph has no policy. The direct actor
is self-declared, so this is not authentication: protect raw graph storage with
object store IAM/ACLs. Served writes reject client-supplied actor identity
because only the token may select it.

Canonical contracts: [server operations](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/server.md)
and [authorization](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/policy.md).

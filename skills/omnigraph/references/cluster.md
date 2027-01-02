# Cluster deployments

A cluster declares graphs, schemas, stored queries, Cedar policy and runtime
bindings in a directory containing `cluster.yaml`. One `--target` selects where
commands execute. Target kind determines which operations are available.
`--config DIR` supplies source files; it never selects a destination.

## Source and destination

```text
company-brain/                 # declared source, safe to version in Git
├── cluster.yaml
├── schema.pg
├── queries/people.gq
└── graph.policy.yaml

company-data/                  # selected direct root, never version in Git
├── graphs/<id>.<incarnation>.omni            # created by apply
└── __cluster/                 # deployment authority
```

```yaml
# company-brain/cluster.yaml
version: 1
state: { backend: cluster, lock: true }
graphs:
  knowledge:
    schema: schema.pg
    queries: queries/
```

Referenced source paths are relative to the configuration directory. Query
folders discover immediate `.gq` files; malformed sources and duplicate names
refuse. A declared `storage:` is an optional equality assertion against the
selected root. Direct commands resolve a relative assertion against the source
directory. Server submission requires an absolute assertion or no `storage:`.
Omitting `storage:` never sends writes to the source directory.

Registered direct targets pin a local `file://` URI. Inline direct targets
accept local paths and `file://` URIs and, with the server stopped, an inline
`s3://` cluster root for `cluster plan`, `apply`, `status`, and `force-unlock`
and for direct maintenance with `--graph` (region from
`AWS_REGION` or `AWS_DEFAULT_REGION`; see
[S3 cluster roots](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/s3-cluster-roots.md)); an
inline `s3://` graph, without `--graph`, serves the direct reads and `init`,
`schema apply` and `load` for a graph nobody serves.
Every direct writer on the root (`cluster apply`, maintenance) takes the
cluster's admission lock. Maintenance keeps it after it finishes; `cluster
apply` releases it after convergence and settlement on local storage and S3.
If release is unconfirmed, compare the apply's admission ID with the current
holder before taking any recovery action. Reading a recorded deployment ID
leaves the lock unchanged. `cluster plan` and
`cluster status` only observe the lock, and `cluster status --json` reports the
current holder's `lock_id`. If inspection reports `unsupported_state_lock_version`,
leave the lock in place and find a compatible build. Treat `invalid_state_lock`
as unreadable lock data. Neither result establishes that the owner stopped.
Before the next writer or the server starts,
establish that the holder has stopped and its I/O has settled, then release
that exact ID with `cluster force-unlock`. Never release a lock you only
observed. Every other command (`mutate`, `branch create|delete|merge`, `commit
publish|drop`, `blob put|clear`, `changes`, `cluster observe`, `policy`) and
any `az://` address refuses an inline cloud target: select a registered server
or managed target, whose host holds the cloud storage settings and
credentials.

## Direct bootstrap

```bash
mkdir -p ./company-data
omnigraph cluster validate --config ./company-brain
omnigraph cluster plan --target ./company-data --config ./company-brain --json
omnigraph cluster apply --target ./company-data --config ./company-brain --as act-alice --json
# Start the server after apply confirms success.
omnigraph-server --cluster file:///absolute/company-data --bind 127.0.0.1:8080 --unauthenticated
```

`validate` is source-only and takes no target. Every backend command needs an
explicit target or the configured `defaults.target`; there is no folder fallback.
The CLI prints the resolved target on stderr before execution. `.` in
`--config .` means the current source directory. Source-bearing direct/server
plan and apply default that source path to `.`.

Direct apply creates graphs, not rows; use `load` or `mutate` for data. It
releases its admission lock after convergence and settlement on local storage
and S3. An unconverged writable apply or a writable apply on Azure retains admission. Before an
exact-ID unlock of a kept lock, exclude other writers and establish prior I/O
settlement. A lock is cooperative exclusion,
not fencing for older binaries or raw storage tools. Azure writers also require
`omnigraph-azure-admission` and remain a qualification preview.

## Live server deployment

Configure `production` as a server target with `auth: {provider: token, source: {store: {}}}`;
see [operator configuration](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md).

```bash
printf '%s' "$TOKEN" | omnigraph credentials set --target production --stdin
omnigraph cluster plan --target production --config . --json
omnigraph cluster apply --target production --config . --timeout 1800 --json
omnigraph cluster status --target production --deployment-id ID --wait --timeout 1800 --json
omnigraph query find_person --target production --params '{"name":"Alice"}' --json
```

A named server target uses only its declared auth provider. Remote
inline URLs and Unix socket targets are unsupported.
The server derives the actor from authentication;
`--as` on a server `plan` or `apply` only asserts it, and another actor is
refused with `actor_mismatch` and exit 4 before anything is submitted. The
applied policy must grant `config_manage` or `deploy` with the appropriate
extra grants for graph policies and infrastructure, plus graph
permissions required by schema changes or deletion. Proposed permissions cannot
authorize their own installation. Edits to `metadata.name` or local source
paths alone need only `deploy` if contents, resource names and bindings stay
the same.

Live apply keeps the process and writer owner, drains affected requests, applies
schemas and installs matching queries/policies/runtime bindings. Other graphs
keep serving. Across graphs this is not one transaction. Schema changes remain
main-only and require one live branch; query-only changes create no graph commit.
Removing a graph declaration, or renaming its ID, deletes its managed root:
every branch, all retained history and managed Blob bytes. `apply` does not ask
for confirmation. In `cluster plan --json` such a change has
`"operation": "delete"` on `graph.<id>` and names the root in `delete_root`; a
managed target lists it under `data.native_plan.changes`. A failed plan lists no
changes, so rely only on one with `"ok": true`, and apply the same source. If
the plan deletes a graph, stop. Tell the user which one goes, offer to `export`
the branches worth keeping (an export keeps no history), and apply only after
they agree to delete that graph. A graph missing from the source by mistake
looks the same as an intended removal. External Blob source objects are not
deleted; provider version retention may keep older bytes.

Apply reports its original deployment ID before submission. It normally waits
for convergence and activation; `--no-wait` returns after acceptance. A timeout
(default 300 seconds, maximum 3600) stops local waiting, not execution. Observe
the same ID instead of creating a new attempt. A poll during preparation
can return `not_recorded` with `in_progress: true`. Keep polling that ID.
`active` describes this runtime;
a durable completion receipt alone does not prove activation. Wait for
`in_progress: false` before another deployment. An initiating actor can observe
its retained receipt after losing management permission; aggregate status and
new deployments still require current permission.

## Source-free inspection and recovery

```bash
omnigraph cluster status --target file:///srv/company-data --deployment-id ID --json
# Only after prior-owner and native/control-I/O quiescence:
omnigraph cluster force-unlock LOCK_ID --target file:///srv/company-data
omnigraph cluster apply --target file:///srv/company-data --deployment-id ID --writers-stopped --json
```

On a direct root, an ID-bearing apply without `--config` uses captured deployment
evidence. It observes completed results and needs explicit `--target` plus
`--writers-stopped` for recovery effects. An ID-bearing fresh source submission
requires `--config DIR`; it cannot also carry the recovery attestation. Reusing
an existing ID with identical captured source only observes; it never executes
again. Different input refuses. Server ID-only apply refuses: use status.
When a started schema change or a deletion touches a graph with an applied
policy, add `--as <ACTOR>`: an actor with `schema_apply`, and also `read` for a
deletion. A caller the policy refuses, or no `--as`, gets `policy_denied`
before recovery takes the lock.

Reconciliation never replays uncertain schema execution or graph creation.
Unknown results stay outstanding. Accepted deletion can continue removing only
its originally recorded root. Declaring the graph ID again allocates a fresh root.
Select the current graph with the cluster target and `--graph <id>`. A settled partial result permits a corrective
successor from achieved state; it does not roll back completed graphs. Output
failure also leaves outcome uncertain, so retain the ID, root and lock.
On `deployment_root_mismatch`, run `cluster status --deployment-id ID` at the
original root named in the error. Reconcile the same ID there if it is still
outstanding. If the original root is missing, stop writers, settle prior I/O,
and restore the backup at the original path before checking the ID.

Cluster inspection, deployment and serving require ledger v5. On
`unsupported_state_version`, preserve the root and use its originating build.
There is no in-place conversion. Use a fresh root for a new deployment.
If an existing ledger has a missing or zero `state_revision`, stop writers,
settle prior I/O and restore the ledger from a trusted copy. Never guess the
revision or use `apply` to repair it.
Retired `__cluster/recoveries/*.json` evidence blocks serving and writer admission
for the whole cluster. Resolve it with the original build. Never remove evidence
to force startup.
On `recovery_sidecar_read_error`, restore access to list `__cluster/recoveries/`
and check again. Whether any records exist is still unknown.
The current release stamps
`state.json` for every writer admission and `operations.json` before serving.
Managed graphs require storage v20 and schema IR v5. The serving admission
claims each graph's `main` before accepting writes.
To publish directly on a stopped cluster's claimed `main`, pass `--claim`
to the direct command and supply an actor permitted `branch_claim` when
policy is installed. A direct command reuses its admission on subsequent
opens of that root. Use `--claim` with `commit publish` when taking ownership
to publish a proposal. Creating a proposal with `as commit` refuses the flag.
On a cluster graph the flag claims `main` only. For a `load --from` or a
`mutate --from` that creates a branch, the actor needs `change` on the destination and
`branch_create` from the source to the destination before the claim.
A merge that retires a named source with `--delete-branch` also publishes on
`main`. A command that writes only to a named branch refuses `--claim`,
including a merge from `main`, which cannot be retired.
After stamp contention inspect the current lock and status before retrying.
A server that observes a replaced lock or stamp closes admission on every graph.
Look up prior work by its original ID with the current owner. Finish outstanding
work with its originating build before upgrading. Missing graph roots and schema
drift require authoritative repair or backup restoration.

## Managed clusters

A profile pins API, organization and one auth provider for one identity. A managed
target references it and pins cluster ID/incarnation plus an optional endpoint.
Graph work needs that endpoint and an explicit/default graph. See
[registration](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md#login-and-registration).

```bash
omnigraph login --profile work
omnigraph cluster list --profile work --json
omnigraph cluster create demo --profile work --no-wait --json
omnigraph target add production --profile work --cluster CLUSTER_ID
omnigraph cluster pull --target production --out source --json
omnigraph cluster push --target production --config source --expected-revision REV --message 'Update schema'
omnigraph cluster plan --target production --rev NEW_REV --json
omnigraph cluster apply --target production --plan PREVIEW_ID --json
omnigraph cluster status DELIVERY_ID --target production --json
omnigraph cluster operation OPERATION_ID --profile work --wait --json
```

Managed plan/apply use pushed source revisions/previews and reject local
`--config`. Only push captures local source. Pull creates a new directory with
source files and no destination metadata. Create returns identity without
changing any target or directory. Delete/undo require the selected cluster;
`--incarnation` is an equality attestation, never an override.

Lifecycle pending and accepted identities live under the operator home's
`lifecycle/`, partitioned by API and organization. Retry an uncertain request
with the same principal, exact arguments and key. Accepted history is bounded;
full custody refuses instead of evicting evidence. Preserve old journals.
Reconcile unresolved requests with the original CLI, principal and key.
This CLI does not import old folder records.

Managed graph commands acquire missing identity credentials without replaying
submitted mutations. Credential issuance grants connectivity, not graph
permissions; applied Cedar policy remains authoritative. `cluster token --target
production` administers the cached credential explicitly; `--ttl` requests a
lifetime the service may shorten, and `expires_at` reports the one it issued.

## Serving and references

The server binary keeps its independent `--cluster DIR|URI` boot contract. A URI
boots from applied resources without a source checkout. It never reads the CLI
operator target file. Boot errors attributable to one graph quarantine that graph
unless `--require-all-graphs` is set; global failures refuse startup. `/readyz`
reports graph counts and `/graphs` requires `graph_list`. The bounded shutdown
uses `--shutdown-grace-seconds` (default 25) and exits 2 if drain expires.
After an ordinary bind or settings refusal before graph opens, correct the
problem and restart if the server confirmed release or never took the lock.
A failed bootstrap handoff retains its claim.

See [clusters](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/clusters/index.md) for deployment and recovery,
[cluster configuration](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/clusters/config.md) for configuration and limits, and
[managed lifecycle](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/managed-lifecycle.md) for service operations and custody.

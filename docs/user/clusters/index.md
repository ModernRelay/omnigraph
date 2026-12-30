# Operating a cluster

An Omnigraph cluster is a declarative bundle of graphs, schemas, stored queries
and authorization policies. Apply converges graph inventory, schemas, queries,
policies and provider/Blob settings. Submit to the running server to activate
changes without a restart.

Use a cluster for a multi-graph server or shared operational configuration. For
one local graph, the [quickstart](../quickstart.md) is simpler.

## Create a bundle

```text
company-brain/
├── cluster.yaml
├── knowledge.pg
├── queries/
│   └── people.gq
├── cluster.policy.yaml
└── graph.policy.yaml
```

```yaml
version: 1
metadata:
  name: company-brain
graphs:
  knowledge:
    schema: knowledge.pg
    queries: queries/
policies:
  cluster-access:
    file: cluster.policy.yaml
    applies_to: [cluster]
  graph-access:
    file: graph.policy.yaml
    applies_to: [knowledge]
```

Paths are relative to `cluster.yaml`. Its configuration version is independent
of the deployment ledger version. A declared `storage:` is an equality assertion:
it must match the selected root, and never redirects the command. For direct
operations, relative storage paths resolve against the source directory;
server submission requires an absolute assertion or no `storage:`. Omitting
`--config` on source-bearing direct/server plan or apply uses the current
directory (`.`). `cluster validate` reads source only and needs no target. The [configuration reference](config.md)
covers storage roots, embedding providers, external Blob policy and limits.

For server-owned deployment, grant `config_manage` or
[delegate specific changes](../operations/deployment-permissions.md).
Schema changes and graph deletions additionally
require `read` and `schema_apply` on the affected graphs. Direct deletion also
enforces an installed graph policy and requires an authorized `--as` actor.
Aggregate deployment status requires `deploy` or `config_manage`. New
graphs need suitable declared policies too.
The server derives the actor from its bearer token; there `--as` only asserts it.

## Bootstrap a cluster

```bash
mkdir -p ./company-data
omnigraph cluster validate --config ./company-brain
omnigraph cluster plan --target ./company-data --config ./company-brain
omnigraph cluster apply --target ./company-data --config ./company-brain --as act-alice --json
```

`--config` names the source directory containing `cluster.yaml`; `--target`
selects the destination independently. Here `./company-data` is an inline direct
root target. A configured target name or `defaults.target` works too. No folder
file or `storage:` declaration selects a target. Every backend command reports
its resolved target on stderr before execution.

Fresh apply creates the ledger and declared graphs in the selected root, captures
source bytes before execution and prints the original `Deployment-ID` with exact
outcomes. Use `load` or `mutate` for rows.

A writable direct apply on local storage or S3 releases admission after convergence and write settlement.
If release is unconfirmed, compare the diagnostic's admission ID with the current `lock_id`
from `cluster status --json` on the same root. Only a matching ID belongs to that apply. Reading the receipt again leaves the lock unchanged.
A writable apply retains admission on Azure, on failure to converge, or with unsettled writes.
For a retained lock, follow [ownership transfer](../deployment.md#writer-topology) before starting the server.

```bash
OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-alice":"secret"}' \
  omnigraph-server --cluster "file://$PWD/company-data" --bind 0.0.0.0:8080
```

Use the actual root printed by apply. A directory boot resolves its storage root
through `cluster.yaml`; a root URI boots directly from applied resources. Editing
local files alone never changes serving behavior. See
[HTTP server](../operations/server.md) for authentication and routes.

### First boot from a bootstrap receipt

For fresh S3 clusters, `omnigraph_cluster::bootstrap_serving` installs only management policy.
It rejects `no_new_graph_permissions`. [Freeze grants](../operations/policy-changes.md#block-unwanted-changes) after deploying them.

If a timeout or dropped connection interrupts an S3 listing while the
initializer checks that the root is fresh, it repeats the read once.
If the check still fails, initialization stops and keeps any lock it acquired.

After initialization succeeds and the initializer stops, supply its exact receipt at first boot.

```bash
OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-alice":"secret"}' \
  omnigraph-server --cluster s3://company-data/company-brain \
  --bootstrap-handoff /run/omnigraph/bootstrap-receipt.json
```

The receipt must be a regular strict-JSON file of at most 16 KiB matching the
root and completed empty bootstrap. The server claims ownership once before
listening. Replay, mismatched state and uncertain claims refuse. Failure after
claiming retains ownership; investigate that attempt before any ownership change.

The receipt grants no user permission; configure authentication normally. Protect
both receipt and boot configuration. Only fresh S3 first boot is supported, with
all other writers excluded; it is not a restart, recovery or fencing mechanism.

## Deploy without restarting

Edit and validate the bundle, then submit it to the running owner:

```bash
omnigraph cluster validate --config ./company-brain
omnigraph cluster apply \
  --target production --config ./company-brain --json
```

`production` names a server target with its own `auth` provider.
Configure it and install a token or declare an external source using the
[operator reference](../cli/targets.md). No implicit token environment override
or static-token login remains.

With a server target, omitted `storage` binds the bundle to the selected server’s
canonical root. An explicit absolute `storage` must match that root; relative
storage paths refuse. The CLI reads only local source files and needs no local
mount or storage credentials for the server’s root.

Preview the same local configuration through the server before applying:

```bash
omnigraph cluster plan --target production --config . --json
omnigraph cluster apply --target production --config . --timeout 1800 --json
```

The served plan lists resource changes and schema migrations, including the exact
managed root and history that a graph removal deletes. It writes nothing and keeps
serving admission open. Its ledger CAS and input digest identify an observation;
apply rechecks current authority and physical execution eligibility.

The CLI prints the deployment ID before submission. The server keeps its PID,
listener and writer ownership. It closes admission on affected graphs,
finishes their admitted requests, publishes schema changes, and activates
matching schemas, queries and runtime permissions together. Unaffected graphs
keep serving.
Graph additions and removals use the same deployment; see
[deletion semantics](#deployment-boundaries) before removing a declaration.

The response separates the durable deployment result from `active`, which means
that result's affected bindings are installed in this process. An unrelated
blocked graph does not invalidate that activation. Default apply waits for
convergence and activation by polling the original ID. `--no-wait` instead returns
after durable acceptance; drain and preparation may precede that acknowledgment.
`--timeout SECONDS` bounds caller waiting, including acceptance (default 300,
maximum 3600). Expiry exits 5 with the original ID and last observation; it does
not cancel execution or prove failure. After reporting expiry, the CLI does not
wait for an unfinished background DNS lookup before exiting. A failed recovery
hint also preserves the server's original refusal, including an outstanding
deployment ID. Resume observation with:

```bash
omnigraph cluster status --target production --deployment-id ID --wait --timeout 1800 --json
```

The exact response contains `deployment`, `active` and `in_progress`. Default
apply and status `--wait` return at activation, which can precede release of
deployment admission. Repeat exact-ID status reads until `in_progress: false`
before submitting another deployment; this confirms the observed deployment has
released its admission. General cluster status retains its aggregate `status` object. An authenticated submitter
can read its own durable receipt even after its deployment removes its management
permission; general status and later deployments still require current permission.
Lost submission responses are followed only by original-ID reads, never automatic
resubmission. While waiting, observation retries transient HTTP 429/503 responses
and interrupted response bodies within the same budget; malformed receipts fail immediately.
Expired receipts and unknown outcomes require investigation.

Each graph publishes atomically; deployment
across multiple graphs is not one transaction. Query-only changes create no graph
commit and also work with multiple branches. Schema changes remain main-only
and require a single live branch.

Policies, provider definitions and graph bindings, and external-Blob rules can
change on existing graphs. Current permissions authorize the deployment; proposed
permissions cannot authorize themselves. Provider changes do not re-embed stored
vectors. Roots, format and credential/trust configuration stay fixed.
A refusal before effects restores unchanged serving views, including after a
drain timeout. That timeout bounds draining admitted requests; once drained,
the server owns preparation, completion and activation through the existing
shutdown boundary. There is one deployment protocol and no legacy execution fallback.

Upgrade the CLI, server and cluster tools together. Finish outstanding deployments
with the build that accepted their exact inputs before upgrading.

## Direct deployments and conversion

Direct apply requires the serving owner to stop and hand off its lock. Start the
server after apply settles to activate the applied revision.

The ledger names each graph's root. Reusing a removed ID creates a new graph with its own files
and history. Select it by cluster and graph ID. A whole root can [move to another location](../operations/move-a-root.md).

On `deployment_root_mismatch`, run `cluster status --deployment-id ID` at the original root
named in the error. Reconcile outstanding work there. If the root is missing, stop writers,
settle prior I/O and restore the backup at that path before checking the ID.

All ledger access requires v5, including `plan`, `status` and `observe`. On `unsupported_state_version`,
preserve the root and use its original build. There is no in-place conversion. Deploy to a fresh root.
Every ledger requires a positive `state_revision`, even for an empty cluster. If it is missing
(`invalid_state_json`) or zero (`invalid_state`), stop writers, settle prior I/O and restore the
ledger from a trusted copy. Do not guess a revision or rerun `apply` to repair it.

Serving stamps `state.json` and then `operations.json`, even with recorded operations disabled.
A successor preserves operation updates between stamps. Direct graph commands stamp the ledger once
per cluster root. Stamping preserves `state_revision`.

On `cluster_stamp_contention` or `cluster_stamp_outcome_unknown`, inspect cluster
status and the retained lock. Settle outstanding I/O before transferring an unleased
lock by exact ID. A serving process that observes its lock or stamp has been replaced
closes admission for all graphs, including when a preview or operation lookup detects
the change. Look up prior work by its original ID with the current owner.

A completed read-only preflight refusal releases a newly acquired direct lock.
Accepted work, cancellation and uncertain effects retain it for reconciliation.
`--as` labels a storage-owning operator; installed graph policies still govern
schema effects. It is not remote authentication.

## Inspect and recover a deployment

A lost connection does not mean failure. Observe the original ID:

```bash
omnigraph cluster status \
  --target production --deployment-id '<DEPLOYMENT_ID>' --json
```

An output failure also returns nonzero without proving that deployment failed.
Served apply must write and flush its deployment ID before submitting. Direct
apply finishes its one deployment attempt even if its identity diagnostic cannot
be written, then returns the output error with the original ID, root and lock
information. Observe that identity before taking further action; failed output
does not cause automatic resubmission.

Status never reads source files. `cluster apply --deployment-id ID` without
`--config` is also source-free: on a direct root it observes the recorded ID,
and `--writers-stopped` permits reconciliation only with an explicit `--target`.
For a new source-bearing submission with a caller-chosen ID, provide both
`--config DIR` and `--deployment-id ID`. Build the ID as `<ledger_id>:<next_sequence>:<ULID>`: the first two come from
`cluster status --json`, and the ULID is new. Nothing is reserved, so an ID is refused once another deployment is accepted. The writer attestation cannot accompany source input. On a server target, use `cluster status --deployment-id ID` for
observation; an ID-bearing apply requires explicit `--config`.

Status is read-only. `active` is false for an older result after a newer revision
activates. Only the current runtime can prove activation; a durable completion
receipt alone cannot. Repeating apply with the same ID and identical captured input
returns its recorded outcome; it never executes again. Different input refuses.

If the server stopped with an outstanding deployment, inspect the storage root:

```bash
omnigraph --target file:///srv/company-brain \
  cluster status --deployment-id '<DEPLOYMENT_ID>' --json
```

Establish prior-owner and accepted-I/O quiescence, exclude concurrent admissions
and unlocks, then reconcile that exact ID:

```bash
omnigraph --target file:///srv/company-brain cluster force-unlock '<LOCK_ID>'
omnigraph --target file:///srv/company-brain \
  cluster apply --deployment-id '<DEPLOYMENT_ID>' --writers-stopped --json
```

Recovery on a graph with an applied policy runs as an actor that the policy
must permit: settling a started schema change needs `schema_apply`, and a graph
deletion needs `read` and `schema_apply`. Add `--as <ACTOR>` with such an
actor. When the policy refuses the caller, including a recovery with no `--as`,
reconciliation refuses with `policy_denied` before it takes the lock and
changes nothing.

An S3 root works the same way inline, for example
`--target s3://bucket/company-brain`; see
[S3 cluster roots](../operations/s3-cluster-roots.md).

Reconciliation uses captured input and exact publication evidence; it never
replays an uncertain schema or graph-creation invocation. Unstarted schema or
graph-creation work can be recorded as not attempted. A partial graph birth can
be abandoned only when its exact unpublished, empty artifacts belong to that
attempt. A foreign or committed graph is never reset. Unknown outcomes stay
outstanding and block new writes. A later creation may reuse an empty local
directory tree left by that cleanup; files, symlinks and cloud markers still refuse.

A settled partial result permits a corrective successor from achieved state;
it does not roll back graphs that committed. Recovery retains a new admission
lock, so perform ownership transfer before starting another owner. Never
allocate a new ID to retry an unknown outcome. Result eviction reports acceptance
and outcome as unknown; it never authorizes replay. See [limits](config.md#limits).

## Deployment boundaries

`cluster apply` creates graphs, deletes removed graphs, and updates schemas,
stored queries, policies, providers and Blob rules. Removing a graph declaration
and applying is destructive: it deletes that graph's managed storage, including
all branches, retained history and managed Blob bytes. Review the deletion in
`cluster plan` and keep any required backup before applying. There is no separate
delete flag or unregister mode. External Blob source objects are not deleted.
On object stores, deletion removes the active namespace; provider version history
and retention policies may keep older objects. This is not secure erasure.

Live apply closes the affected graph to new requests and waits for its admitted
work and response bodies before deletion. Other graphs continue serving. If
deletion is interrupted, reconcile the original deployment ID; the recorded
operation resumes removal of the exact root. Editing the desired configuration
does not cancel accepted deletion, and absence during recovery does not create a
replacement graph.

Importing an existing root, recreating a missing managed graph, accepting schema
drift and repairing catalog payloads are not apply modes. Restore missing or
damaged authoritative data from a verified backup before deploying changes to
that graph.

Every present affected root is checked against its achieved schema identity,
even when source text changes. Removing an already-absent graph still records a
completed deletion; it never recreates the root. An out-of-band replacement or schema change refuses with
`applied_schema_drift`; matching text cannot authorize a different graph identity.

Plan always observes without taking the cluster writer lock. It reports the
existing owner and runs the same effect-free preparation used by apply, with
the intended actor. Its migration steps come from that preparation, not a second
schema-file read. Apply prepares again under writer admission because a preview
reserves nothing. Unavailable affected graphs, schema drift and migration
restrictions are errors, except that deletion accepts an already-absent root. An unavailable unrelated graph does not block an
independent change. Live apply also validates provider secrets and serving
settings on the server.

## Operational boundaries

- One mutation-capable process owns a cluster. Online deployment runs inside it,
  and so can `optimize`, as a [recorded operation](../operations/recorded-operations.md);
  other direct maintenance requires an ownership handoff.
- Object-storage clusters may boot directly from `s3://bucket/prefix` or
  `az://container/prefix`; source files are not needed for serving or recovery.
- Azure remains a qualification preview. Its running server retains the
  mandatory [admission wrapper](../deployment.md#azure-blob-preview) during HTTP
  deployment; submission does not acquire a second storage-writer lease.
- A schema drop removes data from the branch head without reclaiming storage.
  Retained historical commits remain readable until cleanup removes them.

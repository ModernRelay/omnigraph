# Operating a cluster

Use a cluster to serve several graphs or manage their schemas, stored queries
and policies together. Start here to bootstrap a storage root and deploy to
the server you run. For a service-managed target, follow
[the managed cluster guide](../cli/managed-lifecycle.md). For a single local
graph, start with [the quickstart](../quickstart.md).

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

Paths in the bundle are relative to `cluster.yaml`. `--config DIR` selects
the source directory (default `.`), and `--target` selects the destination.
If you include `storage:`, it must match the selected root. Use an absolute
value or omit it when deploying through the server. See the
[configuration reference](config.md) for storage, providers, Blob policy and limits.

For server-owned deployment, the applied policy must grant the operator
`config_manage` at cluster scope. Schema changes and graph deletions additionally
require `read` and `schema_apply` on the affected graphs. Direct deletion also
enforces an installed graph policy and requires an authorized `--as` actor.
Deployment status requires `config_manage`, not unrelated data access. New graphs
need suitable declared policies too.
The server derives the actor from its bearer token; there `--as` only asserts it.

## Bootstrap a cluster

```bash
mkdir -p ./company-data
omnigraph cluster validate --config ./company-brain
omnigraph cluster plan --target ./company-data --config ./company-brain
omnigraph cluster apply --target ./company-data --config ./company-brain --as act-alice --json
```

In this example, `./company-data` is the new cluster root. A registered
direct-root target also works. Check the destination printed on stderr.
Keep the `Deployment-ID` printed by apply to look up its result. Use `load`
or `mutate` to add data to the new graphs.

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

Administrators using the `omnigraph-cluster` library can prepare a fresh S3
cluster with `bootstrap_serving`, containing only its initial cluster management
policy. After that initializer has stopped, supply its exact receipt at first boot:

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

Use a [registered server target](../cli/targets.md), shown here as
`production`. Edit the bundle, validate its files and preview the changes
against the running server. Review any graph removals. Then apply the same
bundle to that target.

```bash
omnigraph cluster validate --config ./company-brain
omnigraph cluster plan --target production --config ./company-brain --json
omnigraph cluster apply --target production --config ./company-brain --timeout 1800 --json
```

The server target supplies the storage root and authentication. The CLI needs
access only to the local bundle. The preview lists the managed root and history
that each graph removal would delete. It reserves nothing, so apply checks the
configuration and cluster state again.

The CLI prints the deployment ID before submission. The server keeps its PID,
listener and writer ownership. It closes admission on affected graphs,
finishes their admitted requests, publishes schema changes, and activates
matching schemas, queries and runtime permissions together. Unaffected graphs
keep serving.
Graph additions and removals use the same deployment; see
[deletion semantics](#deployment-boundaries) before removing a declaration.

By default, apply polls the deployment ID until its affected graphs have
activated. Other blocked graphs can remain unavailable. `--no-wait` returns
once the server has durably accepted the deployment. `--timeout SECONDS`
bounds the wait, including acceptance (default 300, maximum 3600). On expiry,
the CLI exits 5 and reports the ID and last observation. Keep following that
ID. A timeout or lost response can occur after acceptance.

```bash
omnigraph cluster status --target production --deployment-id ID --wait --timeout 1800 --json
```

The status for one ID contains `deployment`, `active` and `in_progress`.
Before submitting another deployment, wait for `in_progress: false`. It can
remain true briefly after activation. The submitter can read its own receipt
even if the deployed policy removed its management permission.

If a submission loses its response, the CLI looks up the same ID. It retries
temporary 429/503 responses and interrupted response bodies within the wait
budget. Investigate malformed, expired or unknown receipts before taking further action.

Each graph publishes atomically; deployment
across multiple graphs is not one transaction. Query-only changes create no graph
commit and also work with multiple branches. Schema changes remain main-only
and require a single live branch.

Policies, provider definitions and graph bindings, and external-Blob rules can
change on existing graphs. Current permissions authorize the deployment; proposed
permissions cannot authorize themselves. Provider changes do not re-embed stored
vectors. Roots, format and credential/trust configuration stay fixed.
If the affected graphs cannot drain within the drain timeout, the server can
refuse before changing them and restore their previous serving state. Once
the drain completes, preparation and activation can continue past that timeout.

Upgrade the CLI, server and cluster tools together. Finish outstanding deployments
with the build that accepted their exact inputs before upgrading.

## Direct deployments and conversion

Direct apply requires the serving owner to stop and hand off its lock. Start the
server after apply settles to activate the applied revision.

The ledger records each graph's root by name. Removing and declaring the same ID again creates a graph
with its own files and history. Select it by cluster and graph ID. Named branches read inherited data
at the absolute path where they were created.

If reconciliation on a copy returns `deployment_root_mismatch`, run `cluster status --deployment-id ID`
at the original root named in the error. Reconcile there if the ID is still outstanding. If the original
root is missing, stop writers, settle prior I/O and restore the backup at that path before checking the ID.

Bootstrap a fresh storage root with ledger v5. Existing v1 to v4 roots remain
usable with their original build. The historical `cluster upgrade-ledger`
command produces ledger v2.

If the command reports `cluster_stamp_contention` or
`cluster_stamp_outcome_unknown`, check cluster status and the retained lock.
For a retained unleased lock, follow the [writer handoff procedure](../deployment.md#writer-topology).
A server that detects it has lost ownership stops admitting requests on every
graph. Look up prior work by its original ID with the current owner.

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

If writing the CLI output fails, use the deployment ID to check what happened.
A server submission first prints and flushes its ID. A direct apply can finish
even if printing failed. Its output error includes the original ID, root and
lock information.

Status never reads source files. `cluster apply --deployment-id ID` without
`--config` is also source-free: on a direct root it observes the recorded ID,
and `--writers-stopped` permits reconciliation only with an explicit `--target`.
For a new source-bearing submission with a caller-chosen ID, provide both
`--config DIR` and `--deployment-id ID`. The writer attestation cannot accompany
source input. On a server target, use `cluster status --deployment-id ID` for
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

To reconcile that deployment, stop its prior owner and verify that its accepted
graph and control-store writes have settled. Exclude new writers and other
unlock attempts. With that exclusion in place, read the held `lock_id` from
`cluster status --target file:///srv/company-brain --json`. If a lock is
held, unlock that ID. Keep other writers excluded through reconciliation.
[Writer handoff procedure](../deployment.md#writer-topology)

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

Reconciliation checks whether each step of the original deployment took effect.
It can mark unstarted work as not attempted or abandon empty, unpublished
storage created by that attempt. It preserves existing commits. If an outcome
remains unknown, new writes stay blocked. Keep the original ID and investigate.
An evicted receipt also leaves the outcome unknown. [Result retention limits](config.md#limits)

A settled partial result shows which graphs changed. Use that result to plan
a corrective deployment. Recovery retains a new lock, so complete the
[ownership transfer](../deployment.md#writer-topology) before starting another owner.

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

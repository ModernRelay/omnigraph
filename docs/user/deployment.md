# Deployment

Run one server over an applied cluster root on a local filesystem, S3-compatible
storage or Azure Blob Storage (preview). To create the root, follow
[Operating a cluster](clusters/index.md#bootstrap-a-cluster). If you already have
a cluster from an earlier release, check the [upgrade guide](operations/upgrade.md)
before switching binaries.

## Binary

```bash
OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-service":"secret"}' \
  omnigraph-server \
    --cluster /srv/omnigraph/company-brain \
    --bind 0.0.0.0:8080
```

For object storage, pass the applied storage root:

```bash
AWS_REGION=us-east-1 \
OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-service":"secret"}' \
  omnigraph-server \
    --cluster s3://company-data/omnigraph/company-brain \
    --bind 0.0.0.0:8080
```

### Check readiness

Use `GET /healthz` to check that the process is listening. Send traffic when
`GET /readyz` returns 200. Both routes work without credentials.

| Readiness status | HTTP | Meaning |
|---|---|---|
| `loading` | 503 | Startup is still opening graphs. |
| `serving` | 200 | All graphs are ready, or the applied inventory is empty. |
| `degraded` | 200 | At least one graph is ready and others are unavailable. |
| `blocked` | 503 | The inventory is nonempty and no graph is ready. |
| `draining` | 503 | The server is shutting down. |

By default, a graph can accept requests as soon as it opens and the server
claims its `main` branch. A nonempty cluster exits if startup finishes without
a healthy graph. Start with `--require-all-graphs` to hold traffic to every
graph until all have opened and to exit if any fails.

The readiness response includes the applied configuration digest
(`booted_serving_digest`), ledger revision and graph counts.
`served_graph_count` counts the full inventory and `blocked_graph_count`
includes graphs closed for a transition. After the first background check,
`index_counts` summarizes declared indexes on ready graphs’ `main` branches.
[Index status](operations/index-status.md)

### Diagnose an unavailable graph

Run `omnigraph graphs list --target NAME --json` with a credential allowed to
read the catalog, or call `GET /graphs`. Each entry reports its state, runtime
read/write availability and a suggested action. Check the actor's permissions
separately. Names-only discovery returns graph IDs and names.

| Action | What to do |
|---|---|
| `none` | The graph is ready. |
| `wait_for_startup` | Wait for this opening attempt and check readiness again. |
| `wait_for_transition` | Wait for the current deployment. Restart if the transition was abandoned or expired. |
| `apply_correction_or_restart` | Read the failure category and server logs. Correct the configuration or restore damaged storage from a verified backup, then apply the correction or restart. |
| `wait_for_restart` | The server is stopping. Check the next server's readiness. |

A blocked entry reports `invalid_configuration`, `invalid_policy`,
`invalid_external_blob_policy`, `invalid_stored_queries` or `open_failed`.
An admitted identity, or a caller with a graph permission or `graph_list`,
gets HTTP 503 `graph_unavailable` for a known loading, blocked or transitioning
graph. Other callers receive 404. To check whether a particular deployment is
active, [look up its deployment ID](clusters/index.md#inspect-and-recover-a-deployment).

### Shut down or replace a server

Send SIGTERM and wait for the process to exit. It stops accepting connections
and new graph work, then waits for admitted work, including requests whose
clients disconnected. Set `--shutdown-grace-seconds` or
`OMNIGRAPH_SHUTDOWN_GRACE_SECONDS` to change the 25-second default. Give
your orchestrator a longer termination grace period.

- **Clean exit (0).** On local storage and S3, the server waits for accepted
  graph and control writes to settle and releases cluster admission. Restart
  with the same `--cluster` root. Omit the initial `--bootstrap-handoff`
  receipt. On Azure, even a clean shutdown retains admission. Follow the
  [Azure recovery procedure](#azure-blob-preview).
- **Unclean exit.** If the deadline expires, the server logs unfinished work
  and exits 2. A panic or a storage outcome that cannot be isolated to one
  write also closes admission on every graph. Check the original operation
  before resubmitting any write whose response was lost. On S3, the successor
  can take over the retained lock through its lease. Follow the procedure for
  your storage backend before transferring ownership.
  [Restart after a failure](operations/storage-failures.md#restart-after-a-failure)

If you set `OBJECT_STORE_CLIENT_MAX_RETRIES`, use `0`.
[Storage retries](operations/storage-failures.md#retries)

## Admission limits

Admission refuses excess operations and input immediately. Set these process-wide
environment variables before startup; sizes are integer bytes. Invalid numbers
warn and use the default; zero capacity refuses the corresponding lane.

| Variable | Default | Resource |
|---|---:|---|
| `OMNIGRAPH_GLOBAL_INFLIGHT_MAX` | 64 | Admitted write operations across actors |
| `OMNIGRAPH_GLOBAL_BYTES_MAX` | 268435456 (256 MiB) | Estimated retained write-input bytes across actors |
| `OMNIGRAPH_PER_ACTOR_INFLIGHT_MAX` | 16 | Admitted writes per actor |
| `OMNIGRAPH_PER_ACTOR_BYTES_MAX` | 4294967296 (4 GiB) | Estimated retained write-input bytes per actor |
| `OMNIGRAPH_ACTIVE_ACTORS_MAX` | 1024 | Actors with admitted writes; idle records are removed |
| `OMNIGRAPH_INGRESS_INFLIGHT_MAX` | 64 | Write requests retained by collection, operations or responses |
| `OMNIGRAPH_INGRESS_BYTES_MAX` | 268435456 (256 MiB) | Reserved/retained write-body bytes |
| `OMNIGRAPH_READ_INGRESS_INFLIGHT_MAX` | 64 | Read/MCP requests with bodies retained by collection, execution or responses |
| `OMNIGRAPH_READ_INGRESS_BYTES_MAX` | 67108864 (64 MiB) | Reserved/retained read/MCP body bytes |
| `OMNIGRAPH_BODY_TIMEOUT_SECONDS` | 30 | Time allowed to collect one complete request body |

The default read and write input allowances total 320 MiB. Each request
initially reserves its route's maximum body size. For a smaller process-wide
input budget, adjust both byte limits and leave room for graph data, queries
and concurrent work.

| Request body | Maximum |
|---|---|
| Ordinary JSON, including stored queries named `load` or `ingest` | 1 MiB |
| Bulk load | 32 MiB |
| MCP | 64 KiB (read allowance) |
| Cluster deployment | 16 MiB captured bundle plus 1 KiB for its envelope |

The body timeout applies until the server has collected the whole request.
Values above 86,400 seconds use the 30-second default. After that, admitted
work holds its capacity until it finishes, even if a client disconnects or
an MCP caller stops waiting.

The server allows up to 128 simultaneous read responses and 64 write
responses. The two limits are independent. Status routes remain available
when ordinary requests fill these slots.

Exports and change baselines share a 2 MiB transport allowance. Up to eight
streams can reserve 256 KiB each. When capacity is full, a new stream waits up
to 250 ms, then returns HTTP 413. Consume streamed buffers as they arrive so
the server can produce the next chunk. An interrupted baseline has no usable
terminal cursor.

A write that exceeds an engine batch limit receives HTTP 413 with
`resource_limit` details. Reduce the batch before retrying and check the
target if the load created a branch. See [mutation limits](mutations/index.md#limits-and-conflicts).

## Container

The container entrypoint reads `OMNIGRAPH_CLUSTER` and binds to port 8080:

```bash
docker run --rm -p 8080:8080 \
  -e OMNIGRAPH_CLUSTER=s3://company-data/omnigraph/company-brain \
  -e AWS_REGION=us-east-1 \
  -e AWS_ACCESS_KEY_ID \
  -e AWS_SECRET_ACCESS_KEY \
  -e OMNIGRAPH_SERVER_BEARER_TOKENS_JSON \
  ghcr.io/modernrelay/omnigraph-server:<tag>
```

Mount the whole cluster at its original absolute path inside the container.
Named branches read inherited data there, and outstanding deployments reconcile there.

```bash
docker run --rm -p 8080:8080 \
  -v /srv/company-brain:/srv/company-brain \
  -e OMNIGRAPH_CLUSTER=/srv/company-brain \
  -e OMNIGRAPH_SERVER_BEARER_TOKEN \
  ghcr.io/modernrelay/omnigraph-server:<tag>
```

Terminate TLS at a load balancer or trusted reverse proxy. Keep bearer tokens
and storage credentials in the platform's secret store.

## Unix-socket access

`omnigraph-server` listens on TCP only. For clients with Unix socket support,
a gateway can relay a socket to its loopback listener:

```bash
socat UNIX-LISTEN:/run/omnigraph/server.sock,fork TCP:127.0.0.1:8080
```

The CLI's operator configuration (`version: 1`) refuses a `unix://` server
endpoint; register an HTTPS endpoint instead. Relay requests and responses unchanged, including
`Omnigraph-Http-Api`. Restrict socket-directory permissions; bearer authentication
and policy still apply.

## S3-compatible storage

For AWS S3, configure the standard AWS credential chain and region. For a
compatible service, these variables may also be needed:

```bash
export AWS_ENDPOINT_URL_S3=https://objects.example.com
export AWS_S3_FORCE_PATH_STYLE=true
```

Set `AWS_ALLOW_HTTP=true` only for a trusted local development endpoint. Do not
put credentials in `cluster.yaml` or graph URIs. The store's requirements and
encryption at rest are in [Storage](concepts/storage.md#s3-configuration).

The same storage root must be visible to servers and out-of-band cluster or
maintenance jobs. Submit schema/query changes and graph additions to the running
server with `cluster apply --target`; the root's applied revision remains the
deployment artifact. Direct apply requires ownership transfer before serving.

## Azure Blob preview

Azure Blob Storage is a preview. Run every process that can write under an
`az://<container>/<prefix>` cluster root through the Azure admission wrapper:

```bash
AZURE_STORAGE_ACCOUNT_NAME=companygraph \
AZURE_STORAGE_CLIENT_ID=<managed-identity-client-id> \
OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-service":"secret"}' \
  omnigraph-azure-admission run \
    --mode server \
    --root az://omnigraph/company-brain \
    -- \
    omnigraph-server \
      --cluster az://omnigraph/company-brain \
      --bind 0.0.0.0:8080
```

Use the same wrapper with `--mode job` and the same canonical `--root` for
bootstrap/apply jobs, `cluster upgrade-ledger`, root-addressed reconciliation,
`cluster force-unlock`, direct graph writers, and maintenance. Root-addressed
deployment status is read-only and does not need the lease. The container entrypoint wraps an `az://` cluster automatically.
Keep the wrapper even for a single replica. Azure requires both its lease and
the cluster lock.

The [Azure reference deployment](../../deploy/azure/README.md) describes
the supported Container Apps topology and validation command. For a stranded
infinite lease, follow the [Azure lease recovery procedure](../../deploy/azure/README.md#recovering-a-stranded-infinite-lease)
to establish that the old runtime can no longer write. Recover the Azure
lease before running a wrapped cluster-unlock or
reconciliation job.

## Writer topology

Run one writer process per cluster. This includes the server, direct CLI
writes, deployments, branch operations that change state, and maintenance.
Stop the current writer before starting its replacement. Read replicas and
overlapping writer replicas are unsupported.

On a v5 cluster, the server and direct CLI writers take the same exclusive lock.
A direct read checks the applied graph identity, and can refuse if the schema
has changed outside a deployment or a deployment is outstanding. Only the
original deployment ID can be reconciled. Stop embedded writers, older binaries
and raw storage tools separately. They can modify files outside the lock.

A converged local or S3 direct `cluster apply` releases its lock after its
writes settle. A clean server shutdown does the same within the shutdown
deadline. Ordinary direct writes, writable Azure operations, recovery of accepted work,
cancellation and uncertain effects retain the lock. A new deployment, conversion or admission
attempt that refuses at read-only preflight releases its newly acquired lock.
[Direct apply recovery](clusters/index.md#bootstrap-a-cluster)

Before handing a retained lock to another owner:

1. Stop the prior owner and establish that its accepted graph and control-store
   writes have settled. A stopped process, old lock or lack of HTTP traffic
   alone cannot establish this.
2. Exclude other writers, new admissions and other unlock attempts before
   reading the current lock ID from the root. Keep them excluded until the
   [unlock of that exact ID](clusters/index.md#inspect-and-recover-a-deployment) finishes.
   The command checks the ID and then deletes the lock in a separate request.
3. If a deployment is outstanding, reconcile its original ID before new writes.
   Reconciliation retains a new lock. Hand that lock off before starting the
   next owner.

For restart, use the same current toolchain. Older binaries refuse a released
S3 lock record. Preserve that record. For a v1–v4 cluster, use the binary that
created it and follow the [cluster cutover guide](operations/upgrade.md#cluster-cutover)
to move to v5.

## Authentication and policy

Configure tokens from environment or a mounted secret file:

- `OMNIGRAPH_SERVER_BEARER_TOKEN`
- `OMNIGRAPH_SERVER_BEARER_TOKENS_JSON`
- `OMNIGRAPH_SERVER_BEARER_TOKENS_FILE` (mode 600, or `defaultMode: 0400` for a Kubernetes secret volume; a file other accounts can write is refused)
- `OMNIGRAPH_SERVER_BEARER_TOKENS_AWS_SECRET` in the AWS-enabled build

Policy bundles come from the applied cluster. See
[HTTP server](operations/server.md) and
[Authorization and actors](operations/policy.md).

## Upgrade and backup

Back up the whole cluster root, not selected physical files. Before a release:

1. read the release notes;
2. quiesce writers;
3. verify backups or exports;
4. upgrade the fleet together;
5. restart and run representative reads and writes.

For supported upgrades to the graph storage format, follow the
[storage upgrade guide](operations/upgrade.md).

# Operate on one machine

One server can serve several graphs on a workstation or VM. Size its memory
for the graphs it keeps open and the operations they run at the same time.
Store graphs on local disk or in an S3-compatible store.

<a id="not-covered-here"></a>

## What one process uses

| Resource | How to size it |
|---|---|
| Read query | Set `query_memory_bytes` per query. A query can spill to disk or fail when it reaches its limit. [Query settings](../queries/settings.md) |
| Write input | Set `write_max_bytes` and `load_source_max_bytes`. [Write and load limits](../queries/settings.md) |
| Concurrent served requests | Set `OMNIGRAPH_GLOBAL_BYTES_MAX`, `OMNIGRAPH_PER_ACTOR_BYTES_MAX` and `OMNIGRAPH_INGRESS_BYTES_MAX`. [Admission limits](../deployment.md#admission-limits) |
| Table caches | Allow up to 6 GiB for index data and 1 GiB for file metadata **per open graph handle**. Each cache grows as needed. |

The caches have fixed capacities. To bound the process's total memory, limit
how many graphs it opens and set a memory limit on the service or container.

## Scratch and spill

| Location | What goes there | Control |
|---|---|---|
| The system temporary directory | Spill files of operators that sort or build indexes beyond their memory | `TMPDIR` |
| `omnigraph-merge-*` directories | The temporary delta a branch merge stages for one table | `OMNIGRAPH_MERGE_STAGING_DIR`, else the system temporary directory |

Allow up to 100 GiB of scratch space per ordered scan that spills. Concurrent
scans can use the same volume. A merge also needs space for its changes to one
table at a time and removes its temporary directory when it ends. Set the
variables above to directories with enough free space for both workloads.

## Threads

| Variable | Pool it sizes | Default |
|---|---|---|
| `TOKIO_WORKER_THREADS` | Tokio worker threads of the server and the CLI | the host's CPU count |
| `LANCE_CPU_THREADS` | Lance's compute runtime (blocking-thread cap, at least 1) | CPU count minus `LANCE_IO_CORE_RESERVATION`, which defaults to 2; 1 on a host of 2 or fewer |
| `LANCE_IO_THREADS` | The number of concurrent object-store requests one Lance read keeps in flight; it is a width, not a thread pool | 8 on local disk, 64 on object storage |
| `RAYON_NUM_THREADS` | Rayon's global pool | the host's CPU count |

Each process sizes its thread pools independently. If several servers share
a host, use the service or container CPU quota to limit how much each one can
use. [Admission limits](../deployment.md#admission-limits) bound request bytes.

## One server for N graphs, or N servers

`omnigraph-server` serves every healthy graph of one applied cluster under
`/graphs/{graph_id}/…` ([HTTP server](server.md)). Declare each graph under
`graphs:` in the cluster's `cluster.yaml` ([reference](../clusters/config.md)).
On one host, graphs in the same cluster share a listener, thread pools and
a single request budget. Apply graph policies through the cluster bundle.
Each open graph has its own cache whichever server hosts it.

Use separate clusters when you need to isolate failures or access. Give each
server its own cluster root.

### Graph per domain or branches

Use one graph for data that you query together, and a branch for a working copy
of the same data. A graph is one consistency and history boundary: there is no
query across graphs and no transaction across them
([storage and indexes](../concepts/index.md#storage-and-indexes)). Split into
graphs by domain only when no query needs to join them. Use
[branches](../branching/index.md) to stage a load, a review or an experiment in
the same graph and merge the result in one commit.

## Build indexes after a load

A load leaves index building to you. Check the branch you loaded, then build
any missing indexes. On a standalone graph, run these commands.

```bash
omnigraph index status --target ./graph.omni
omnigraph index build --target ./graph.omni
```

For a running cluster, submit [`optimize`](recorded-operations.md) to build
indexes on `main`. To build directly on a cluster graph, follow the
[direct maintenance instructions](maintenance.md), including the claim for a
stopped server's `main`.

Check `pending_indexes` after the build. If a vector property has no usable
vectors, load or generate them first, then build again. If a full-text index
has uncovered rows, run `index rebuild --kind full-text` on that branch.
[All index states and remedies](index-status.md)

## Bulk-load recipe

| What you are loading | Route |
|---|---|
| First load or complete replacement of the named types | `load csv … mode overwrite` |
| Increments of up to 8,192 rows per type | `load --mode append`, `load --mode merge`, or `load csv` in those modes |
| Larger increments | Split them into chunks. Each chunk publishes one commit. |

### The fast path

A [`load csv … mode overwrite` statement](../mutations/index.md#csv-loading)
loads the CSV in a single graph commit. Overwrite replaces all rows of the named
types and leaves other types alone. Use it for a first load or full replacement.
To review a replacement before publishing it to `main`, load it on a branch.

```bash
omnigraph mutate --target ./graph.omni \
  -e 'load csv "file:///data/person.csv" into node:Person mode overwrite header'
omnigraph mutate --target ./graph.omni \
  -e 'load csv "file:///data/knows.csv" into edge:Knows mode overwrite header'
```

Load nodes before the edges that reference them; the load checks that each
endpoint exists. `explain load csv …` prints the plan and reads no payload
([explain a load](../queries/explain-load.md)).

### The 8,192-row cap and why

Append and merge loads, inserts and updates stage at most 8,192 rows per touched
type in one commit. Batches must also fit within `write_max_bytes`. Split on
both limits when rows contain large properties. CSV overwrite is exempt from
the row cap.

### What chunking costs

Each chunk publishes a separate commit and validates against the stored data
again. Many small chunks can leave more fragments to read on subsequent loads.
For a first load from CSV, use one overwrite per type. For large incremental
loads, compact between batches with [`optimize`](maintenance.md#optimize).

### Memory admission for a load

| Setting | Bounds | Raise it when |
|---|---|---|
| `load_source_max_bytes` | The CSV object size, checked before a byte is read | The source exceeds the configured byte limit |
| `write_max_bytes` | Each staged-write input: an overwrite refuses a reader batch over it | A batch of wide rows or vectors is refused as `staged_write_input_bytes` |
| `query_memory_bytes` | The statement's tracked memory: source pieces, decoded batches, validation | The load is refused with a memory resource limit |

Pass them with `--set name=value` or a `set` line
([settings](../queries/settings.md)); defaults and the exact share arithmetic are
there. A direct CLI run has no ceiling. A server limits each setting to the
larger of its process default and the built-in default, so raise the server's
environment variable first (`OMNIGRAPH_LOAD_SOURCE_MAX_BYTES`,
`OMNIGRAPH_WRITE_MAX_BYTES`, `OMNIGRAPH_QUERY_MEMORY_BYTES`).

A served CSV load additionally reserves its `load_source_max_bytes` plus the
statement bytes from `OMNIGRAPH_GLOBAL_BYTES_MAX` and
`OMNIGRAPH_PER_ACTOR_BYTES_MAX` until the write settles
([mutations](../mutations/index.md#csv-loading)). A source larger than the
global allowance can never run, so raise `OMNIGRAPH_GLOBAL_BYTES_MAX` to at
least the largest source, with the process's memory in mind. `OMNIGRAPH_INGRESS_BYTES_MAX`
bounds the request body (reserved up to the route's maximum, 32 MiB for the
JSONL load routes), so a `load csv` statement needs no change to it.

For a direct JSONL load, the CLI checks the file size against
`load_source_max_bytes` before reading the records. For a served JSONL load,
the CLI and HTTP route apply a 32 MiB request body limit. For a larger
whole-type replacement, use CSV. For appends and merges, split the JSONL into
requests that fit the [admission limits](../deployment.md#admission-limits).

### Steps

1. Create the graph and apply the schema. Declare indexes for properties you
   filter on.
2. If the graph already holds data, create a review branch and pass
   `--branch review` to each load.
3. Put the CSV files under a prefix allowed by `external_blobs.allow`. A direct CLI
   load can also use a local file.
4. Set the load budgets for the file and available memory. Load nodes first,
   then the edges that refer to them.
5. Verify the loaded data. If you staged it on a branch, merge the reviewed changes.
   [Check and build indexes](#build-indexes-after-a-load) on the branch you will query.

## A local S3-compatible store

Use a store that enforces `If-None-Match` and `If-Match` conditional writes
so competing writers cannot both publish the same version. Create the bucket
and [bootstrap the cluster](../clusters/index.md#bootstrap-a-cluster) before starting its server.

```bash
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…   # the store's keys
export AWS_REGION=us-east-1                          # required, any value the store accepts
export AWS_ENDPOINT_URL_S3=http://127.0.0.1:9000
export AWS_S3_FORCE_PATH_STYLE=true                  # path-style bucket URLs
export AWS_ALLOW_HTTP=true                           # plain HTTP, local trusted endpoint only
omnigraph-server --cluster s3://omnigraph-data/company --bind 127.0.0.1:8080
```

The server reads these variables at startup. Limit plain HTTP to a trusted
local endpoint. Put `TMPDIR` on a volume with room for scratch data as the
store grows. [S3 cluster roots](s3-cluster-roots.md)

## Local embedding endpoints

Query-time `nearest` over text calls an OpenAI-compatible `POST {base_url}/embeddings`
([embeddings](../search/embeddings.md)). Any local server that speaks that API
works: Ollama, LM Studio and Lemonade each publish one. Take the base URL and the
model name from the server's own documentation. For direct or embedded use:

```bash
export OMNIGRAPH_EMBED_PROVIDER=openai-compatible
export OMNIGRAPH_EMBED_BASE_URL=http://127.0.0.1:11434/v1   # Ollama's OpenAI-compatible base
export OMNIGRAPH_EMBED_MODEL=<model the server has loaded>
export OPENAI_API_KEY=local                                  # any non-empty value
```

For a served graph, bind a `providers.embedding` entry in `cluster.yaml` with
`kind: openai-compatible`, the `base_url` and `model`, and
`api_key: ${ENVIRONMENT_VARIABLE}`. A key is required even for a local server.
Omnigraph requests the dimension the `Vector(N)` property declares, and refuses a
reply of any other length, so the model must produce `N` dimensions or honor the
`dimensions` field. Vectors from different models are not comparable: use the
model that produced the stored vectors.

# Operate on one machine

This guide is for one host that runs Omnigraph for one team: a workstation, a
single VM, or a small server with local disk or a local S3-compatible store.
It says what one process uses, where scratch goes, what to run after a load,
and how to load a large dataset. Each limit lives in one owner page; this
guide links to it instead of copying its value.

## What one process uses

| Resource | What bounds it | Owner |
|---|---|---|
| Read query memory | `query_memory_bytes`, the pool one read query runs under | [settings table](../queries/settings.md) |
| Write input | `write_max_bytes`, `load_source_max_bytes` | [settings table](../queries/settings.md) |
| Served write input | `OMNIGRAPH_GLOBAL_BYTES_MAX`, `OMNIGRAPH_PER_ACTOR_BYTES_MAX`, `OMNIGRAPH_INGRESS_BYTES_MAX` | [admission limits](../deployment.md#admission-limits) |
| Lance caches | a fixed capacity per open graph, see below | this page |
| CPU | `cpu_threads`, `compute_inflight_max`, see [Threads](#threads) | [CPU budget](cpu-budget.md), [compute admission](compute-admission.md) |

None of the byte limits bounds total process memory: size the host for the
graph, the workload and the concurrency as well. The measured effect of
missing indexes on memory is under [Build indexes after a load](#build-indexes-after-a-load).

Each open graph handle owns one Lance cache for table data: 6 GiB for index
data and 1 GiB for file metadata. These are the capacities Omnigraph passes to
Lance (`DEFAULT_INDEX_CACHE_SIZE` and `DEFAULT_METADATA_CACHE_SIZE`), not memory
allocated up front. Omnigraph gives them no setting or environment variable,
so no value in this version lowers them. A server that serves N graphs holds N
such caches. To bound memory, limit how many graphs one process opens and set a
memory limit on the process or its container. The cache for control metadata is
disabled.

The query pool, the write limits and the Lance cache are separate. A read query
that cannot fit its pool is refused or spills to scratch; the cache is never
the reason for a refusal.

## Allocator

The `omnigraph` and `omnigraph-server` binaries use jemalloc where it is
available, and the platform allocator otherwise. `omnigraph version` and
`omnigraph-server --version` print the choice on their last line
(`allocator jemalloc page-size 4096`, or `allocator system`), `omnigraph
version --json` reports it as `allocator`, and the server logs it at start.

A build can choose: the `jemalloc` feature of `omnigraph-allocator` is on by
default and is the one place the choice is made. Build with
`--no-default-features` to get the platform allocator, for example
`cargo build --release -p omnigraph-server --no-default-features`.

Omnigraph configures jemalloc with `narenas:8`, and on Linux with
`background_thread:true`. The environment variable `_RJEM_MALLOC_CONF` (for
example `narenas:2`) overrides both. Eight arenas is a fixed number, measured
on a 32-core host with up to 16 concurrent readers; with more than eight
threads allocating at once, threads share arenas and lock contention can
return.

### What was measured

On Linux x86-64 in a sandboxed container (32 vCPU, one machine, a local disk,
a graph of 100,000 nodes and about one million edges), with the platform
allocator as the base and 1 to 16 concurrent readers:

| Work | jemalloc against the platform allocator |
|---|---|
| Point lookups (Retrieve) | 1.13 to 1.39 times the queries per second |
| One-hop reads (Retrieve) | 1.16 to 1.21 times |
| Two-hop reads (Retrieve) | 1.09 to 1.19 times |
| Bulk load of the same graph (Acquire) | 23% less wall time, the same peak resident memory |

Resident memory is higher than with the platform allocator while many readers
run: 1.1 to 1.4 times at 16 readers (point lookups 361 against 283 MB, two-hop
reads 592 against 430 MB). Memory was measured with background purging on and
off; resident memory 30 seconds after a read burst did not differ beyond the
noise of the runs. The sandbox intercepts the system calls with which the
platform allocator returns memory, so a native Linux host can show different
ratios. Nothing was measured on macOS or on arm64.
`crates/omnigraph-bench/allocator/README.md` in the repository reproduces these figures.

### Platforms

| Platform | Allocator | Notes |
|---|---|---|
| Linux x86-64 (glibc) | jemalloc, 4 KiB pages | Measured as above. |
| Linux arm64 (glibc) | jemalloc, 64 KiB pages | jemalloc fixes its page size when it is built and refuses to start on a kernel with larger pages, so every arm64 Linux build uses 64 KiB, which also runs on kernels with 4 KiB and 16 KiB pages. The release workflow and the arm64 benchmark build check that the built binary reports `page-size 65536`. On a 4 KiB host a 64 KiB build holds more memory than a 4 KiB one: in a proxy measurement on x86-64, peak resident memory of point lookups at 16 readers was 490 MB against 363 MB, and of two-hop reads 1674 MB against 544 MB, with 7-10% lower throughput. Nothing was measured on arm64. |
| macOS | jemalloc, no background thread | Not measured. |
| Windows | platform allocator | jemalloc has no Windows (MSVC) port. |
| musl | Not a release target; a source build with jemalloc is not tested. | The 64 KiB page size applies to arm64 musl too. |

The proxy measurement built the same code for x86-64 with 64 KiB jemalloc
pages; see `crates/omnigraph-bench/allocator/README.md`. The arm64 benchmark build cannot
repeat it, because the harness measures only on a disk it has proved.

## Scratch and spill

| Location | What goes there | Control |
|---|---|---|
| The system temporary directory | Spill files of operators that sort or build indexes beyond their memory | `TMPDIR` |
| `omnigraph-merge-*` directories | The temporary delta a branch merge stages for one table | `OMNIGRAPH_MERGE_STAGING_DIR`, else the system temporary directory |

An ordered read scan spills under its own quota of 100 GiB per execution
(`ORDERED_SCAN_SCRATCH_BYTES` in `crates/omnigraph/src/table_store.rs`), so a
volume that holds `TMPDIR` needs room for concurrent scans. The size of a merge's
staging directory is not measured; it follows the delta being merged. Point both
variables at a volume with free space, because the defaults are the root
volume's `/tmp` on most hosts. The process removes its merge directory when the
merge ends.

## Threads

| Variable | Pool it sizes | Default without a budget |
|---|---|---|
| `TOKIO_WORKER_THREADS` | Tokio worker threads of the server and the CLI | the host's CPU count |
| `LANCE_CPU_THREADS` | Lance's compute runtime (blocking-thread cap, at least 1) | CPU count minus `LANCE_IO_CORE_RESERVATION`, which defaults to 2; 1 on a host of 2 or fewer |
| `LANCE_IO_THREADS` | The number of concurrent object-store requests one Lance read keeps in flight; it is a width, not a thread pool | 8 on local disk, 64 on object storage |
| `RAYON_NUM_THREADS` | Rayon's global pool | the host's CPU count |

Defaults come from the libraries (Tokio 1.53, Rayon 1.13, Lance 13.0); read the
library page if you pin another version. Each process sizes every pool from the
whole host unless a budget says otherwise, and nothing coordinates two
processes, so N processes on one host can together run N times as many threads
as it has cores. An unindexed read workload is where this shows: see the
measured figures below.

### Bound the threads with one setting

[`cpu_threads`](../queries/settings.md) (`OMNIGRAPH_CPU_THREADS`) sizes the Tokio
runtime, Lance's compute pool, Rayon, the scan partitions and the `optimize` and
`load` widths from one number. It is read once at process start and is refused
by `--set`, a `set` line and a request; the default `0` sets no budget. Under
a budget, the pool variables in the table above may lower a pool and never
raise it. At startup, with or without a budget, each pool variable must be a
valid integer for its library, and an invalid one refuses startup. The budget
does not derive `LANCE_IO_THREADS`; set that one yourself.
[CPU budget](cpu-budget.md) has the rules and the report it gives.

The budget bounds threads per process, not cores and not several processes
together; for the latter, limit each with the container's or the service's CPU
quota, which the allowance then follows. To bound how many operations a server
runs at once, set
[`compute_inflight_max`](compute-admission.md) (`OMNIGRAPH_COMPUTE_INFLIGHT_MAX`):
an operation over the limit is refused at once with HTTP 429 and does not wait.
Neither setting bounds memory.

`GET /readyz` and `omnigraph version --json` report the `cpu_budget` (the
setting, the allowance and each pool's size and source), and `/readyz` reports
`compute_inflight_max`. They do not report the Lance cache capacity or scratch
locations, so read those from this guide and your environment.

## One server for N graphs, or N servers

`omnigraph-server` serves every healthy graph of one applied cluster under
`/graphs/{graph_id}/…` ([HTTP server](server.md)). Declare each graph under
`graphs:` in the cluster's `cluster.yaml` ([reference](../clusters/config.md)).
Prefer one server with N graphs to N servers with one graph each:

- one process, one set of thread pools, one admission budget (the
  [admission limits](../deployment.md#admission-limits) are per process, so N
  servers multiply them);
- one policy, one listener, one `cluster apply` for every graph;
- one cache capacity per graph either way, so servers do not save cache memory.

Run separate servers for separate failure or access domains, not for
convenience. Two servers must not share a cluster root.

### Graph per domain or branches

Use one graph for data that you query together, and a branch for a working copy
of the same data. A graph is one consistency and history boundary: there is no
query across graphs and no transaction across them
([storage and indexes](../concepts/index.md#storage-and-indexes)). Split into
graphs by domain only when no query needs to join them. Use
[branches](../branching/index.md) to stage a load, a review or an experiment in
the same graph and merge the result in one commit.

## Build indexes after a load

A load publishes data and does not build indexes
([ingestion](../../dev/ingestion.md)). Queries stay correct without them and
get slower. Build them once after loading:

```bash
omnigraph index build --target ./graph.omni
omnigraph index build --target ./cluster-root --graph knowledge --json
```

`index build` is a direct command. On a cluster root a running server must be
stopped first, or use `omnigraph optimize --target <server>`, which also builds
missing declared indexes on `main` and compacts ([Maintenance](maintenance.md)).
Check `pending_indexes` in the JSON report: a vector property with no vectors,
and full-text coverage, stay pending and need `index rebuild --kind full-text`.

Measured, for scale. These are the design report's and an issue's numbers, taken
on a release build, not figures this guide promises. On the same 1,000,000-row
table as the bulk-load measurement below, a point lookup through the CLI took
about 0.20 s of wall time before `index build` and about 0.05 s after, and
`index build` took 0.4 s (one run each, whole-process times, startup included):

| Source and conditions | Without indexes | After `index build` |
|---|---|---|
| Design report, 1,000,000 `Person` nodes, release build, local disk: `index build` ran 2.8 s; point lookup | 270 ms | 29 ms |
| Same run, 2-hop traversal | 404 ms | 46 ms |
| Issue #1607, release build, RustFS, 3 graphs of 600k nodes and 1.2M edges, 4 client threads per graph, 900 point queries | 320 CPU-s, 15.3 average cores | 5.4 CPU-s, 1.4 average cores |
| Same run, 900 2-hop queries | 322 CPU-s, 3.8 cores, p50 1,084 ms | 15 CPU-s, 0.7 cores, p50 261 ms |
| Same run, peak resident memory | about 3 GB | 0.35 to 0.6 GB |

## Bulk-load recipe

Choose by what the data is, then follow the steps.

| Case | Route |
|---|---|
| Whole types, first load or full replacement | `load csv … mode overwrite`, the fast path |
| Increments of at most 8,192 rows per type | `load --mode append` or `merge`, or `load csv` in those modes |
| Larger increments | Split them, one commit per chunk |

### The fast path

A `load csv … mode overwrite` statement ([CSV loading](../mutations/index.md#csv-loading))
runs as a planned bulk write. It parses the object in parallel byte ranges,
writes Lance fragments directly and publishes them in one graph commit. It is
not subject to the keyed row cap. `mode overwrite` replaces every row of the
types it names and leaves other types alone, so use it for a first load, a full
rebuild or a review branch, not for adding to a live type.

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

Append and merge, and every insert or update mutation, stage at most 8,192 rows
per touched type in one commit, and at most `write_max_bytes` of row data. The
engine fences each keyed chunk in both rows and materialized bytes: the byte
bound limits the staging memory, and the row bound stops filter expressions over
very small rows from growing without limit (`KEYED_WRITE_MAX_ROWS` in
`crates/omnigraph/src/storage_layer.rs`). Lance also plans its existence probe
for a merge once per uncovered fragment over the batch's ids, so a larger batch
multiplies that work ([write path](../../dev/writes.md#keyed-writes)). Overwrite
is exempt from the row cap and takes its size from the settings below.

### What chunking costs

Every chunk is one graph commit and re-reads the tables it validates against.
The bulk-load RFC records, from a benchmark on a workstation, that each
additional fragment of a validated table costs about six more object reads per
call, and that at sixteen fragments about half of a call's reads repeat bytes
the same call already fetched. It also records that a chunked JSONL load of a
34 GB dataset (one commit per 8,192 rows) ran for over 24 hours, where the
`load csv` route was estimated near an hour
([RFC](../../rfcs/2026-10-15-bulk-load-as-a-query-plan.md)). Treat these as
the shape of the cost. If you must chunk, run `optimize` between large batches
to compact fragments.

One measurement of the two routes, taken for this guide on a release build
(commit `288c52e0`, local disk, a 32-CPU, 64 GB Linux sandbox, one table of
1,000,000 `Person` rows with an `I64` `@key`, a `String` and an `I32`; a
single run, not a benchmark):

| Route | Result |
|---|---|
| `load csv … mode overwrite` of one 22.8 MB CSV, with `--set query_memory_bytes=2147483648` | 2.1 s wall, 609 MiB peak resident memory |
| The same CSV at the default `query_memory_bytes` | refused before any write: `resource limit exceeded for query_memory_bytes`, `actual 588618359`, `limit 157286400`; a limit a little above `actual` was still refused, because the shares change with the limit |
| 123 CLI `load --mode append` commands of 8,192 JSONL rows each (one process per commit) | 217 s wall in total, 764 MiB peak resident memory in the largest process; a commit took 0.15 s for the first chunk, 1.1 s for the 30th and about 2.5 s for the 60th and 90th |

The default memory pool is the setting to raise for a CSV overwrite of a
million rows; see the [settings table](../queries/settings.md) for its shares.
Other row widths, vector columns, object storage and the server route are not
measured.

### Memory admission for a load

| Setting | Bounds | Raise it when |
|---|---|---|
| `load_source_max_bytes` | The CSV object size, checked before a byte is read | The object is over the default; see the table |
| `write_max_bytes` | Each staged-write input: an overwrite refuses a reader batch over it | A batch of wide rows or vectors is refused as `staged_write_input_bytes` |
| `query_memory_bytes` | The statement's tracked memory: source pieces, decoded batches, validation | The load is refused with a memory resource limit |

Pass them with `--set name=value` or a `set` line
([settings](../queries/settings.md)); defaults and the exact share arithmetic are
there. A direct CLI run has no ceiling. A server limits each setting to the
larger of its process default and the built-in default, so raise the server's
environment variable first (`OMNIGRAPH_LOAD_SOURCE_MAX_BYTES`,
`OMNIGRAPH_WRITE_MAX_BYTES`, `OMNIGRAPH_QUERY_MEMORY_BYTES`).

A served load additionally reserves its `load_source_max_bytes` plus the
statement bytes from `OMNIGRAPH_GLOBAL_BYTES_MAX` and
`OMNIGRAPH_PER_ACTOR_BYTES_MAX` until the write settles
([mutations](../mutations/index.md#csv-loading)). A source larger than the
global allowance can never run, so raise `OMNIGRAPH_GLOBAL_BYTES_MAX` to at
least the largest source, with the process's memory in mind. `OMNIGRAPH_INGRESS_BYTES_MAX`
bounds the request body (reserved up to the route's maximum, 32 MiB for the
JSONL load routes), so a `load csv` statement needs no change to it.

The HTTP JSONL load body is limited to 32 MiB ([admission limits](../deployment.md#admission-limits)),
and a JSONL load's typed batch is held in memory. For a larger dataset use CSV. A
design-report measurement shows why not to push JSONL: a 496 MB JSONL
`load --mode overwrite` used 9.5 s and 4.3 GB of peak resident memory before it
was refused at the 32 MiB source budget. Issue #1612 records a 625 MB JSONL
overwrite at 32 s, 31 CPU-s and 2.9 GB, on main commit `cc67600e`.

### Steps

1. Put the CSV files in object storage under a base the graph's
   `external_blobs.allow` policy lists, or, for a direct CLI run, in a local
   directory (the run admits it for that statement).
2. Create the graph and apply the schema; declare `@index` where queries filter.
3. Raise `load_source_max_bytes`, `write_max_bytes` and `query_memory_bytes`, and
   on a server the matching `OMNIGRAPH_*` variables, only as far as the host's
   memory allows.
4. Load each node type with `mode overwrite`, then each edge type.
5. Run `index build`, or `optimize`, and read `pending_indexes`.
6. Stage on a branch (`--branch review`) when the graph already holds data, then
   merge.

## A local S3-compatible store

A cluster root or graph can live in a local object store. The project's S3
suites run against RustFS; MinIO is another S3-compatible service, and you
qualify any store yourself before production, because the commit protocol needs
`If-None-Match` and `If-Match` conditional writes
([storage](../concepts/storage.md#s3-configuration)). A store that ignores them
can let two writers publish one version.

```bash
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…   # the store's keys
export AWS_REGION=us-east-1                          # required, any value the store accepts
export AWS_ENDPOINT_URL_S3=http://127.0.0.1:9000
export AWS_S3_FORCE_PATH_STYLE=true                  # path-style bucket URLs
export AWS_ALLOW_HTTP=true                           # plain HTTP, local trusted endpoint only
# create the bucket first
omnigraph-server --cluster s3://omnigraph-data/company --bind 127.0.0.1:8080
```

Create the bucket before the first command, with the store's own tooling. The
destination variables are read once, at start
([S3 cluster roots](s3-cluster-roots.md)). Run the store on local disk, not a
network mount, and point `TMPDIR` away from the volume the store fills.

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

## Not covered here

`/readyz` reports the CPU budget and `compute_inflight_max`, but not effective
cache or scratch budgets; no setting bounds the Lance cache (see above).

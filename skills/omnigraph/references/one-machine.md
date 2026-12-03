# Operating Omnigraph on one machine

Load this when a user runs Omnigraph on one host (workstation, single VM) and asks about CPU, memory, disk, slow queries after a load, one server versus several, a local S3 store, bulk loading, or local embeddings. The full guide is `docs/user/operations/one-machine.md` in the repository; this page keeps the decisions and points to the owners of each value. Read the settings with `show all;` (`omnigraph query`) instead of quoting defaults.

## Decisions

- **One server for N graphs.** `omnigraph-server` serves every graph of one applied cluster (`graphs:` in `cluster.yaml`) under `/graphs/{id}/…`. Prefer it to one server per graph: one set of thread pools and one admission budget. Servers do not share a cluster root. Lance caches are per open graph, so separate servers do not save cache memory.
- **Graph per domain or branches.** A graph is one consistency boundary; there is no cross-graph query or transaction. Use a branch for a working copy of the same data, a separate graph only for data no query joins.
- **Loads do not build indexes.** After a load run `omnigraph index build --target <graph or cluster root> [--graph <id>]` (direct; stop the server first on a cluster root) or `omnigraph optimize --target <server>`, then read `pending_indexes`. Queries are correct without indexes and slower. Measured by the design report on a release build with local disk: 1,000,000 `Person` nodes, `index build` 2.8 s, point lookup 270 ms to 29 ms, 2-hop 404 ms to 46 ms. Issue #1607 (release build, RustFS, 3 graphs of 600k nodes and 1.2M edges): point queries 320 CPU-s to 5.4 CPU-s, peak RSS about 3 GB to 0.35-0.6 GB (a build with the glibc allocator; the shipped jemalloc build keeps about 1.1-1.4 times the resident memory of that while many readers run).

## Resources

- Each open graph handle has a Lance cache capacity of 6 GiB (index) plus 1 GiB (metadata), fixed in the engine with no setting. Bound memory by the number of graphs per process and a process or container memory limit.
- Per read query memory is `query_memory_bytes`; write input is `write_max_bytes`, `load_source_max_bytes`; a served write also draws on `OMNIGRAPH_GLOBAL_BYTES_MAX`, `OMNIGRAPH_PER_ACTOR_BYTES_MAX`, `OMNIGRAPH_INGRESS_BYTES_MAX` (values: settings table and `docs/user/deployment.md`). None bounds total process memory.
- Allocator: the release `omnigraph` and `omnigraph-server` use jemalloc (Linux and macOS; Windows keeps the platform allocator). `omnigraph version` prints it on its last line (`allocator jemalloc page-size 4096`) and `--json` reports `allocator`; build with `--no-default-features` for the platform allocator. It is set to `narenas:8` (and `background_thread:true` on Linux); override with `_RJEM_MALLOC_CONF` (for example `narenas:2` to hold less resident memory with few readers). Docs: `docs/user/operations/one-machine.md#allocator`.
- Scratch: spill goes to the system temporary directory (`TMPDIR`); a branch merge stages under `OMNIGRAPH_MERGE_STAGING_DIR`, else the same directory.
- Threads: set one budget, `cpu_threads` (`OMNIGRAPH_CPU_THREADS`, read at process start, default `0` = no budget). It sizes the Tokio runtime, Lance compute, Rayon, scan partitions and the `optimize` and `load` widths. Under it `TOKIO_WORKER_THREADS`, `LANCE_CPU_THREADS` and `RAYON_NUM_THREADS` may lower a pool, never raise it; invalid pool variables refuse startup. `LANCE_IO_THREADS` (request width, not a pool) is not derived. A budget bounds threads per process, not cores or several processes together (use the container CPU quota for that). Docs: `docs/user/operations/cpu-budget.md`.
- `compute_inflight_max` (`OMNIGRAPH_COMPUTE_INFLIGHT_MAX`) caps concurrent read, mutate, load and merge operations per server; one more gets HTTP 429 at once with no effect and no queue. Docs: `docs/user/operations/compute-admission.md`. Both settings are in the settings table.
- `GET /readyz` and `omnigraph version --json` report `cpu_budget`; `/readyz` also reports `compute_inflight_max`. Neither reports Lance cache capacity or scratch locations.

## Bulk load

- Fast path: `omnigraph mutate --target <t> -e 'load csv "<uri>" into node:<Type> mode overwrite header'`, nodes before edges. Overwrite replaces every row of the named types, so use it for a first load, a rebuild or a review branch. It parses in parallel ranges and is exempt from the keyed row cap.
- Append and merge (JSONL or CSV) and insert/update mutations stage at most 8,192 rows per type per commit (`KEYED_WRITE_MAX_ROWS`) and `write_max_bytes` of row data. Larger increments are split, one commit each. Every chunk re-reads the tables it validates; the bulk-load RFC records that cost grows with fragments, so run `optimize` between large batches. Measured once on a release build (local disk, 32 CPUs, 1,000,000 simple rows): the CSV overwrite took 2.1 s with `query_memory_bytes` raised to 2 GiB (the default pool refused it), while 123 chunked appends took 217 s, each commit slower than the last.
- Admission: raise `load_source_max_bytes`, `write_max_bytes`, `query_memory_bytes` with `--set` (a server needs the matching `OMNIGRAPH_*` variable raised first, since a request is capped at the larger of the process and built-in default). A served `load csv` reserves its `load_source_max_bytes` from the global and per-actor byte budgets until it settles.
- JSONL: the HTTP load body is limited to 32 MiB and the typed batch is held in memory. Design-report measurement: a 496 MB JSONL overwrite used 9.5 s and 4.3 GB peak RSS before being refused (measured with the glibc allocator). Use CSV for large data.
- The source of a `load csv` must sit under the graph's `external_blobs.allow` policy (a direct run admits its own `file://` directory).

## Local S3 (RustFS, MinIO)

Create the bucket first, then set `AWS_REGION` (required), `AWS_ENDPOINT_URL_S3`, `AWS_S3_FORCE_PATH_STYLE=true`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_ALLOW_HTTP=true` for plain HTTP on a trusted local endpoint. The store must honour `If-None-Match` and `If-Match` conditional writes; the project's suites run on RustFS, so qualify any other store. See `docs/user/concepts/storage.md` and `docs/user/operations/s3-cluster-roots.md`.

## Local embeddings (Ollama, LM Studio, Lemonade)

Any OpenAI-compatible `/embeddings` endpoint works: `OMNIGRAPH_EMBED_PROVIDER=openai-compatible`, `OMNIGRAPH_EMBED_BASE_URL`, `OMNIGRAPH_EMBED_MODEL`, and a non-empty `OPENAI_API_KEY` or `OPENROUTER_API_KEY` (any value for a local server). On a server use `providers.embedding` in `cluster.yaml` with `api_key: ${VAR}`. The request carries `dimensions`; a reply of a different length is refused. Take the base URL from the local server's own documentation. See `search.md`.

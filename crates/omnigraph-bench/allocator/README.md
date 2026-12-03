# Allocator measurements

Scripts that compare the allocator the shipped binaries use (jemalloc) with the
platform allocator, and that measure the memory cost of 64 KiB jemalloc pages.
They drive `omnigraph load` and the `read_loop` example of `omnigraph-bench`,
which links `omnigraph-allocator` like the shipped binaries
(`--no-default-features` links the platform allocator).

| Script | What it does |
|---|---|
| `run.sh WORKDIR [N] [DEGREE]` | Builds both variants, generates a graph (`gen.py`, 100,000 nodes and about one million edges by default), runs three bulk loads and the read matrix (point, 1-hop and 2-hop at 1 to 16 readers, three rounds each, variants interleaved). Writes `WORKDIR/results.jsonl`. |
| `summary.py results.jsonl` | Medians per cell. |
| `idle.sh WORKDIR [SECONDS]` | Resident memory after a 16-reader burst and a pause, for the platform allocator, jemalloc without background purging and jemalloc as shipped. |
| `pagesize.sh WORKDIR` | The cost of 64 KiB pages: builds with `X86_64_UNKNOWN_LINUX_GNU_JEMALLOC_SYS_WITH_LG_PAGE=16` and alternates it with the shipped build. |

`.gq` and `schema.pg` files are the queries and schema the scripts use. The
numbers depend on the machine; compare variants from one run, never across
machines.

## Results recorded with the change that introduced the allocator

One machine, Linux x86-64 in a sandboxed container (32 vCPU, local disk), 100,000
nodes and 999,820 edges, medians of three runs. jemalloc is the shipped
configuration (`narenas:8`, `background_thread:true`).

Bulk load (`omnigraph load --mode overwrite`, 85 MB JSONL): platform allocator
4.33 s and 1183 MB peak RSS; jemalloc 3.34 s and 1159 MB.

| query | readers | q/s platform | q/s jemalloc | ratio | peak RSS MB platform | peak RSS MB jemalloc |
|---|---|---|---|---|---|---|
| point | 1 | 485 | 550 | 1.13x | 245 | 288 |
| point | 8 | 3428 | 4755 | 1.39x | 264 | 334 |
| point | 16 | 6585 | 9125 | 1.39x | 283 | 361 |
| hop1 | 1 | 206 | 239 | 1.16x | 271 | 329 |
| hop1 | 16 | 2871 | 3326 | 1.16x | 333 | 462 |
| hop2 | 1 | 141 | 154 | 1.09x | 286 | 352 |
| hop2 | 16 | 1367 | 1620 | 1.19x | 430 | 592 |

The other cells (2, 4 and 8 readers) lie between these, in `summary.py`'s output.
Ratios across all cells: point 1.13-1.39x, 1-hop 1.16-1.21x, 2-hop 1.09-1.19x.

Resident memory 30 seconds after a 16-reader burst (`idle.sh`, jemalloc with
and without background purging): point 346 and 351 MB, 2-hop 523 and 498 MB.
Background purging made no difference beyond run-to-run noise in this harness.

64 KiB pages on a 4 KiB host (`pagesize.sh`; jemalloc built for 64 KiB pages
against the shipped 4 KiB build):

| work | peak RSS MB 4 KiB | peak RSS MB 64 KiB | q/s 4 KiB | q/s 64 KiB |
|---|---|---|---|---|
| bulk load | 1159 | 1170 | (wall 3.30 s) | (wall 3.34 s) |
| point, 1 reader | 289 | 332 | 561 | 503 |
| point, 16 readers | 363 | 490 | 8912 | 8093 |
| 2-hop, 1 reader | 350 | 434 | 152 | 141 |
| 2-hop, 16 readers | 544 | 1674 | 1582 | 1477 |

This was measured on x86-64 as a proxy for arm64 Linux, whose release builds
take 64 KiB pages (`.cargo/config.toml`). Nothing here was measured on arm64,
macOS or a native (non-sandboxed) Linux host.

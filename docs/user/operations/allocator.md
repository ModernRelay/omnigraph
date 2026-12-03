# Allocator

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

## What was measured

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

## Platforms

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

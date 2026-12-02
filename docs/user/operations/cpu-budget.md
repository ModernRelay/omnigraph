# CPU budget

A process runs several thread pools: the Tokio runtime, Lance's compute pool,
Rayon's pool and the widths of `optimize` and `load`. Each sizes itself to the
core count, so together they can use more threads than a host should give one
process, and several graphs on one machine can saturate it.

One setting, [`cpu_cores`](../queries/settings.md) (`OMNIGRAPH_CPU_CORES`),
is the process CPU budget, counted in cores. It **sizes the pools**, in one
place, before the process starts: the Tokio runtime, Lance's compute pool, Rayon, the scan
partitions and the maintenance and load widths. The server and the CLI do it
first in `main`.

```bash
OMNIGRAPH_CPU_CORES=4 omnigraph-server --cluster ./company-brain
```

`cpu_cores` is read once, when the process starts. A `--set` flag, a `set`
line or a request naming it is refused at every door; set the variable and
restart. It was `cpu_threads` (`OMNIGRAPH_CPU_THREADS`) in the edge builds that
had it before a release; that name is refused and the error names `cpu_cores`.

**It sizes pools, it does not bound the cores in use.** The cores in use follow
how many operations run at once, and the pools only set how much each one can
use. To bound how many operations
run at once, set [`cpu_claim_cores`](compute-admission.md).

## The default

`cpu_cores` has no value by default, and `0` is not a value. Unset, the budget is
the cores the process may use and every pool keeps its own default (which equals
the derivation of that allowance, so nothing is changed or refused). The CPUs the
process may use are reported: the host's online CPUs, or fewer when a
container CPU quota or an affinity mask limits them. The report names which. A
fractional quota is rounded down in this count and up by Lance, so Lance can
start one thread more than the report implies; the pool sizes the report shows
are the ones Lance reports back.

An unset budget now also validates the pool variables at startup (below): a
variable that was ignored before can refuse startup.

## See what it chose

- The `resources.cpu_cores` object of `GET /readyz` and of `omnigraph version
  --json`: the `capacity` (the cores the process may use), who chose it
  (`source`: `configured`, `container` or `host`), and each pool's size and
  source (`budget`, `environment` or `default`).
- The `process CPU budget` line the server logs at startup.

The derivation of each pool is the table `POOLS` in
`crates/omnigraph/src/cpu_budget.rs`.

## Storage I/O width is separate

Lance's I/O width (`LANCE_IO_THREADS`) is how many requests one scan keeps in
flight against storage, not a core count. A local disk and an object store want
different values, so Lance chooses by store and the budget does not derive it.
Set `LANCE_IO_THREADS` yourself to change it.

Lance reserves a quarter of the CPUs visible to the process for I/O, rounded
down and capped at two. Set `LANCE_IO_CORE_RESERVATION` to override the
reservation. With a CPU budget, the compute pool gets the remaining threads,
with a minimum of one. Scan partitions follow the compute pool.

## Pool variables are validated, and may lower a pool

At startup, with or without a budget, each pool variable (`RAYON_NUM_THREADS`,
`LANCE_CPU_THREADS`, `LANCE_IO_THREADS`, `LANCE_IO_CORE_RESERVATION`,
`TOKIO_WORKER_THREADS`, `OMNIGRAPH_MAINTENANCE_CONCURRENCY` and
`OMNIGRAPH_LOAD_CONCURRENCY`) must be an integer in the range its library
accepts. A value outside it refuses startup, naming the variable, where the
library would panic later or, for Rayon and the maintenance width, silently use
its default.

Under a budget a pool variable may lower its pool and never raise it. The
comparison uses what the library does with the value: Rayon reads
`RAYON_NUM_THREADS=0` as every CPU the host offers, so `0` is a raise under a
budget below the host's count and is refused.

## What it does not bound

- **Operations in flight.** That is `cpu_claim_cores`, and the part of it
  that `optimize` and `export` may hold is `batch_cpu_claim_cores`.
- **Each process on its own.** Three servers with a budget of 4 may use 12
  threads. To bound several processes together, limit them with the container's
  or the service's CPU quota; the allowance then follows it.
- **An embedding program.** The pools are sized by whoever starts the process.
  The server and the CLI do it in `main`. A program that embeds the engine calls
  `omnigraph::cpu_budget::resolve` and `install` before it starts a thread or
  uses Lance, because Lance fixes its pool sizes at first use; `install` refuses
  with `PoolFixed` if the pool already exists with another size.

`scripts/measure-cpu-budget.py` measures the threads and cores a server uses
under concurrent clients.

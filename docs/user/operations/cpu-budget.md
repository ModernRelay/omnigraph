# CPU budget

A process runs several thread pools: the Tokio runtime, Lance's compute pool,
Rayon's pool, the scan partitions of a query and the widths of `optimize` and
`load`. Each sizes itself to the core count, and nothing limits how many
requests run at once, so a busy server can use far more cores than a person
expects, and several graphs on one machine can saturate it.

One setting, [`cpu_threads`](../queries/settings.md) (`OMNIGRAPH_CPU_THREADS`),
is the process CPU budget. It does two things:

- It **sizes the pools**. The server and the CLI size the Tokio runtime, Lance's
  compute pool, Rayon, the scan partitions and the maintenance and load widths
  from it, in one place, before starting.
- It **admits work**. A server runs at most `cpu_threads` compute-heavy
  operations at once: a read query, a mutation, a load or a branch merge. One
  more is refused at once with HTTP 429 and `process CPU budget exhausted`, with
  no effect and no queue; the client retries. A cheap request (a branch list, a
  health check) needs no permit. One scan runs on about one core, so the budget
  keeps a server near that many cores.

```bash
OMNIGRAPH_CPU_THREADS=4 omnigraph-server --cluster ./company-brain
```

## The default

The default, `0`, sets no budget. Every pool keeps its own default and the
server admits work as before. The CPUs the process may use are still reported:
the host's online CPUs, or fewer when a container CPU quota or an affinity mask
limits them (the count honours cgroup limits). The report names which.

## See what it chose

- The `cpu_budget` object of `GET /readyz` and of `omnigraph version --json`:
  the setting, the allowance and who chose it (`configured`, `container` or
  `host`), the number of compute permits, and each pool's size and source
  (`budget`, `environment` or `default`).
- The `process CPU budget` line the server logs at startup.

The derivation of each pool is the table `POOLS` in
`crates/omnigraph/src/cpu_budget.rs`.

## Storage I/O width is separate

Lance's I/O width (`LANCE_IO_THREADS`) is how many requests one scan keeps in
flight against storage, not a core count. A local disk and an object store want
different values, so Lance chooses by store and the budget does not derive it.
Set `LANCE_IO_THREADS` yourself to change it; a value that is not an integer is
refused at startup.

## Overrides

A pool variable (`RAYON_NUM_THREADS`, `LANCE_CPU_THREADS`,
`TOKIO_WORKER_THREADS`, `OMNIGRAPH_MAINTENANCE_CONCURRENCY` and
`OMNIGRAPH_LOAD_CONCURRENCY`) may lower that pool under a budget. A value above
the budget is refused at startup, naming the variable. With or without a budget,
a pool variable that is not an integer is refused at startup with its name; it
never crashes the process later.

## What it does not bound

- **Each process on its own.** Three servers with a budget of 4 may use 12 cores.
  To bound several processes together, limit them with the container's or the
  service's CPU quota; the allowance then follows it.
- **Maintenance and export.** `optimize`, index builds and `export` take no
  compute permit; they run as the recorded operations and the export transport
  already bound them, and their parallelism follows the pool sizes.
- **An embedding program.** The pools are sized by whoever starts the process.
  The server and the CLI do it in `main`. A program that embeds the engine
  calls `omnigraph::cpu_budget::resolve` and `install` before it starts a thread
  or uses Lance, because Lance fixes its pool sizes at first use; `install`
  refuses with `PoolFixed` if the pool already exists with another size. The
  engine does not limit how many calls an embedder makes at once.

`scripts/measure-cpu-budget.py` measures the threads and cores a server uses
under concurrent clients, with and without a budget.

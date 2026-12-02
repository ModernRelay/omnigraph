# Compute admission

A server can run any number of read queries, mutations, loads and merges at
once. `compute_inflight_max` (`OMNIGRAPH_COMPUTE_INFLIGHT_MAX`) limits how many
run at the same time. The default, `0`, is unlimited.

```bash
OMNIGRAPH_COMPUTE_INFLIGHT_MAX=4 omnigraph-server --cluster ./company-brain
```

An operation that would exceed the limit is refused at once with HTTP 429 and
`compute operations in flight are at the limit of N; the operation did not
start`. It has no effect and does not wait in a queue; honor `Retry-After` and
retry. A cheap request (a branch list, a health check, a blob read) takes no
weight and is never refused by this setting. The setting is read once, when the
server starts, and `GET /readyz` reports it as `compute_inflight_max`.

Each admitted operation holds one unit of compute weight until it finishes. One
unit is one operation, so an operation that later needs more (an `optimize` or
an index build) can take several units without a new setting.

## What it bounds, and what it does not

It bounds the **number of operations** in flight. It does not bound cores.

- On a local disk, one full scan ran on about 1.1 cores with small pools and
  1.5 with default pools (`scripts/measure-cpu-budget.py`), so a limit of `n`
  kept a server near `n` to `1.5n` cores. On an object store a small read waits
  on round trips and uses far less than a core, so the same limit refuses
  requests well before the server uses `n` cores. Choose the value for your
  store and workload, and measure.
- It is **not per actor**. One actor can hold every unit and every other caller
  is refused. The per-actor count (`OMNIGRAPH_PER_ACTOR_INFLIGHT_MAX`) bounds
  writes, not reads.
- A **write holds its unit from admission**, through the wait for its branch's
  turn, to completion. Writes on one branch run one at a time, so with a small
  limit a long load and a queued mutation on one branch can hold every unit
  while only about one core is busy, and every read is refused. Set the limit
  above the number of branches written at once plus the reads you want to run.
- It covers read queries (including stored-query reads), mutations, loads and
  branch merges. `optimize`, index builds and `export` take no weight; their
  parallelism follows the [CPU budget](cpu-budget.md) pool sizes.
- It is **per process**.

Pair it with [`cpu_threads`](cpu-budget.md), which sizes the pools. The two are
independent: threads and operations in flight change separately, and a server
bounds its cores best with both, because smaller pools also lower what each
operation uses.

# Compute admission

A server can run any number of read queries, mutations, loads, merges, exports
and `optimize` runs at once. Two settings limit how much of that runs at the
same time. The default of both, `0`, is unlimited.

| Setting | Environment | What it limits |
|---|---|---|
| `compute_inflight_max` | `OMNIGRAPH_COMPUTE_INFLIGHT_MAX` | the compute weight in flight, all classes together |
| `bulk_compute_max` | `OMNIGRAPH_BULK_COMPUTE_MAX` | the part of it that bulk operations hold; `0` is half of `compute_inflight_max`, rounded up |

```bash
OMNIGRAPH_COMPUTE_INFLIGHT_MAX=8 omnigraph-server --cluster ./company-brain
```

Both are read once, when the server starts. `GET /readyz` reports them as
`compute_inflight_max` and `bulk_compute_max`.

## Weight and classes

Each operation holds compute weight until it finishes. One unit is one core of
the [CPU budget](cpu-budget.md). The weight depends on what the operation is:

| Class | Operations | Weight | When the weight is not free |
|---|---|---|---|
| serving | read queries (including stored reads), mutations, loads, branch merges | 1 | refused at once with 429 |
| bulk | `export` and `changes baseline` | 1 | waits, then 429 |
| bulk | a recorded `optimize`, with the index builds it runs | the cores one heavy step can use: the larger of the Rayon and Lance compute pools (`cpu_threads`, else the host's CPUs), at most the bulk capacity | waits, then 429 |
| none | a branch list, a health check, a blob read | 0 | never refused by this setting |

A **serving** operation that does not fit is refused at once with HTTP 429 and
`compute operations in flight are at the limit of N; the operation did not
start`. It has no effect and does not wait; honor `Retry-After` and retry.

A **bulk** operation waits in a first-in first-out queue for at most 10 seconds,
and is then refused with 429 and `bulk compute operations in flight are at the
limit of N; the operation did not start`. Bulk work waits because nobody
waits on it at the speed of an agent step: an `optimize` is already an
asynchronous [recorded operation](recorded-operations.md), and an export is
read to the end by a stream. A wait is bounded because an unbounded one cannot
be told from a hang.

- For an `optimize`, the wait is the queue time. The record stays `accepted`
  while it waits, and `timings.queued_ms` includes the wait, apart from
  `timings.compute_ms`. A run that is refused ends `failed` with the reason
  `bulk compute operations in flight are at the limit of N; the operation did
  not start`, and nothing was started. Submit it again under a new operation id.
  A cancel, or a server shutdown, ends the wait and the record `cancelled`.
- For an export, the wait comes before the response stream starts, so a refusal
  is an ordinary 429 and nothing was read.

A bulk operation that asks for more than the bulk capacity is granted the
capacity and runs alone. It is never refused for ever.

## Reads keep a share

The bulk class has its own capacity. Serving always keeps the rest:
`compute_inflight_max - bulk capacity` units that no bulk operation can take,
and it can use what bulk leaves idle. With `compute_inflight_max=8` and the
default bulk share of 4, an `optimize` that holds 4 units leaves 4 for reads,
mutations, loads and merges, and an idle server lets them use all 8. Set
`bulk_compute_max` to give bulk more or less; a value above
`compute_inflight_max` is lowered to it. With `compute_inflight_max` unlimited
and `bulk_compute_max` set, only bulk is limited.

## What it bounds, and what it does not

It bounds the **weight** in flight. Weight is a claim on cores, not a
measurement of them.

- On a local disk, one full scan ran on about 1.1 cores with small pools and
  1.5 with default pools (`scripts/measure-cpu-budget.py`), so a limit of `n`
  kept a server near `n` to `1.5n` cores. On an object store a small read waits
  on round trips and uses far less than a core, so the same limit refuses
  requests well before the server uses `n` cores. Choose the value for your
  store and workload, and measure.
- It does **not narrow an index build**. The pinned Lance builds vector
  indexes on its global Rayon pool, and full-text and scalar indexes on the
  Tokio and compute pools, and none of them accepts a per-call thread count.
  So an `optimize` that builds an index can use every core of the CPU budget
  whatever weight it holds. That is why its weight is the whole bulk share: it
  keeps other bulk work and the reads over the serving share out of the same
  cores, and the cores it uses itself are the budget's `cpu_threads`.
- It is **not per actor**. One actor can hold every serving unit and every
  other caller is refused. The per-actor count (`OMNIGRAPH_PER_ACTOR_INFLIGHT_MAX`)
  bounds writes, not reads. A server serves one cluster, so fairness between
  organizations is a matter of how many servers share a host.
- A **write holds its unit from admission**, through the wait for its branch's
  turn, to completion. Writes on one branch run one at a time, so with a small
  limit a long load and a queued mutation on one branch can hold every unit
  while only about one core is busy, and every read is refused. Set the limit
  above the number of branches written at once plus the reads you want to run.
- It covers memory and scratch space not at all. Weight is cores only.
- It is **per process**.

Pair it with [`cpu_threads`](cpu-budget.md), which sizes the pools. The two are
independent: threads and operations in flight change separately, and a server
bounds its cores best with both, because smaller pools also lower what each
operation uses.

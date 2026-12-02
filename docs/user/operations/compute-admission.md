# Compute admission

A server can run any number of read queries, mutations, loads, merges, exports
and `optimize` runs at once. Two settings limit how much of that runs at the
same time. The default of both, `0`, is unlimited.

| Setting | Environment | What it limits |
|---|---|---|
| `compute_inflight_max` | `OMNIGRAPH_COMPUTE_INFLIGHT_MAX` | the compute weight in flight, all classes together |
| `bulk_compute_max` | `OMNIGRAPH_BULK_COMPUTE_MAX` | the part of it that bulk operations hold; `0` is the derived share (half of `compute_inflight_max`, rounded down) |

```bash
OMNIGRAPH_COMPUTE_INFLIGHT_MAX=8 omnigraph-server --cluster ./company-brain
```

Both are read once, when the server starts. `GET /readyz` reports them as
`compute_inflight_max` and `bulk_compute_max` (the value in force), and what is
held now as `compute_held`, `bulk_compute_held` and `bulk_compute_waiting`.

## Weight and classes

**The unit is one core claimed.** An operation holds compute weight until it
finishes, and every weight is a claim in that one unit: a serving operation
claims one core, a bulk operation the cores it may occupy. A claim is not a
measurement. It does not narrow the work, and an operation can use more or fewer
cores than it claims.

| Class | Operations | Weight | When the weight is not free |
|---|---|---|---|
| serving | read queries (including stored reads), mutations, loads, branch merges | 1 | refused at once with 429 |
| bulk | `export` and `changes baseline` | 1 | waits, then 429 |
| bulk | a recorded `optimize`, with the index builds it runs | the cores one heavy step can use: the larger of the Rayon and Lance compute pools (`cpu_threads`, else the host's CPUs), at most the bulk capacity | waits, then 429 |
| none | a branch list, a health check, a blob read | 0 | never refused by this setting |

A **serving** operation that does not fit is refused at once with HTTP 429 and
`compute operations in flight are at the limit of N; the operation did not
start`. It has no effect and does not wait.

A **bulk** operation waits in a first-in first-out queue for at most 10 seconds,
and is then refused with 429 and `bulk compute operations in flight are at the
limit of N; the operation did not start`. Only the first waiter can take weight,
so a heavy operation is not passed by light ones. Bulk work waits because
nobody waits on it at the speed of an agent step: an `optimize` is already an
asynchronous [recorded operation](recorded-operations.md), and an export is read
to the end by a stream. A wait is bounded because an unbounded one cannot be
told from a hang.

- For an `optimize`, the wait is the queue time. The record stays `accepted`
  while it waits, and `timings.queued_ms` includes the wait, apart from
  `timings.compute_ms`. A run that is refused ends `failed` with the reason
  `[bulk_compute_unavailable] bulk compute operations in flight are at the limit
  of N; the operation did not start`, and nothing was started. Submit it again
  under a new operation id: the active slot is free. A cancel, or a server
  shutdown, ends the wait and the record `cancelled`.
- For an export, the wait comes before the response stream starts, so a refusal
  is an ordinary 429 and nothing was read. An export submitted while an `optimize`
  runs is usually refused: the optimize takes the whole bulk share, and the two
  already refuse each other.

A bulk request for more than the bulk capacity is granted the capacity and runs
alone. It is never refused for ever.

### What a refused client sees

A compute refusal is typed. The 429 body carries `compute_refusal`:

```json
{"class": "bulk", "cap": 4, "waited_ms": 10003, "retry_after_ms": 90000}
```

`class` is `serving` or `bulk` (a closed set: a third class would be a change
of the wire format), `cap` the class capacity in cores claimed, `waited_ms` how
long the operation waited (`0` for serving), and `retry_after_ms` when to come
back. `Retry-After` carries the same estimate in seconds. The estimate is the
recent mean time operations of that class held their weight (within one second
and ten minutes): a typical hold, not the time left in the run now in flight. A
serving refusal says one second, and a bulk refusal, after a run of `optimize`
calls, says about the length of one. Before the class has run anything, serving
says one second and bulk says its own wait. Every other 429 keeps
`Retry-After: 60`.

A refusal that no retry can cure has **no** `retry_after_ms` and no
`Retry-After`: `class: bulk` with `cap: 0` means the bulk class admits nothing
(see [a budget of one](#reads-keep-a-share-and-bulk-keeps-a-floor)) until the
operator sets `bulk_compute_max`, so a client that follows the header cannot loop.
A refused `optimize` says it by its reason code: `[bulk_compute_unavailable]` is
worth submitting again under a new id; `[bulk_compute_disabled]` is not.

A serving refusal can also come while the total is not full: the units that
were free are held for a waiting bulk operation (below). Its message then says
`at the limit of N or held for a waiting bulk operation`, and the one-second
estimate holds, since the hold-back ends when the work in flight does.

## Reads keep a share, and bulk keeps a floor

The bulk class has its own capacity, and serving keeps the rest:
`compute_inflight_max - bulk capacity` units that no bulk operation can take,
and it can use what bulk leaves idle. With `compute_inflight_max=8` and the
default bulk share of 4, an `optimize` that holds 4 units leaves 4 for reads,
mutations, loads and merges, and an idle server lets them use all 8.

Bulk work also has a floor, so sustained read load cannot starve it. While the
first bulk operation waits and the total capacity is what blocks it, the units
that running work frees are held back for it: a new read arriving at that
moment is refused instead of taking the unit. The waiter is admitted as soon as
the work already running ends, which for a read is milliseconds. The hold-back
lasts at most the bulk wait of that waiter (waiters that queue one after
another each start their own clock, so a steady stream of bulk submissions can
extend it), and applies only while the total blocks the waiter:
when the bulk class is at its own capacity (another export is running), reads
are not delayed for a waiter they cannot help.

Set `bulk_compute_max` to give bulk more or less. A value above
`compute_inflight_max` is lowered to it. A value equal to it gives reads and
writes no reserve while bulk runs, and the server logs a warning. With
`compute_inflight_max` unlimited and `bulk_compute_max` set, only bulk is
limited. With both unset nothing is limited, queued or held back.

**A budget of one admits no bulk work.** `0` derives half of the total rounded
down, which is `0` for a total of one: with one unit, an `optimize` that held it
would refuse every read for its whole run. So bulk operations are refused at
once (no wait), with a message naming `bulk_compute_max`, and the server logs a
warning at start. Set `OMNIGRAPH_BULK_COMPUTE_MAX=1` to let one run, knowing it
then excludes every read while it runs.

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
  bounds writes, not reads. Bulk work is not limited per actor either: one actor
  with `export` permission can hold the whole bulk class. A per-actor share needs
  a weight an actor's share can hold, and an `optimize` weighs the whole class,
  so it is not built. A server serves one cluster, so fairness between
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

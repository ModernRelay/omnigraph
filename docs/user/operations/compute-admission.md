# Compute admission

A server can run any number of read queries, mutations, loads, merges, exports
and `optimize` runs at once. Two settings limit how much of that runs at the
same time. Both are unset by default: unset is unlimited (and the batch share
derives from the total).

| Setting | Environment | What it limits |
|---|---|---|
| `cpu_claim_cores` | `OMNIGRAPH_CPU_CLAIM_CORES` | the compute weight in flight, all classes together |
| `batch_cpu_claim_cores` | `OMNIGRAPH_BATCH_CPU_CLAIM_CORES` | the part of it that batch operations hold; unset is the derived share (half of `cpu_claim_cores`, rounded down) |

```bash
OMNIGRAPH_CPU_CLAIM_CORES=8 omnigraph-server --cluster ./company-brain
```

Both are read once, when the server starts. `GET /readyz` reports them as
`resources.cpu_claim_cores` and `resources.batch_cpu_claim_cores`, each with its
`capacity` (the value in force; absent when unlimited) and what is `held` now,
and the batch entry with its `waiting`.

## Weight and classes

**The unit is one core claimed.** An operation holds compute weight until it
finishes, and every weight is a claim in that one unit: an interactive operation
claims one core, a batch operation the cores it may occupy. A claim is not a
measurement. It does not narrow the work, and an operation can use more or fewer
cores than it claims.

| Class | Operations | Weight | When the weight is not free |
|---|---|---|---|
| interactive | read queries (including stored reads), mutations, loads, branch merges | 1 | refused at once with 429 |
| batch | `export` and `changes baseline` | 1 | waits, then 429 |
| batch | a recorded `optimize`, with the index builds it runs | the cores one heavy step can use: the larger of the Rayon and Lance compute pools (`cpu_cores`, else the host's CPUs), at most the batch capacity | waits, then 429 |
| none | a branch list, a health check, a blob read | 0 | never refused by this setting |

A **interactive** operation that does not fit is refused at once with HTTP 429 and
`compute operations in flight are at the limit of N; the operation did not
start`. It has no effect and does not wait.

A **batch** operation waits in a first-in first-out queue for at most 10 seconds,
and is then refused with 429 and `batch compute operations in flight are at the
limit of N; the operation did not start`. Only the first waiter can take weight,
so a heavy operation is not passed by light ones. Batch work waits because
nobody waits on it at the speed of an agent step: an `optimize` is already an
asynchronous [recorded operation](recorded-operations.md), and an export is read
to the end by a stream. A wait is bounded because an unbounded one cannot be
told from a hang.

- For an `optimize`, the wait is the queue time. The record stays `accepted`
  while it waits, and `timings.queued_ms` includes the wait, apart from
  `timings.compute_ms`. A run that is refused ends `failed` with the reason
  `[batch_cpu_unavailable] batch compute operations in flight are at the limit
  of N; the operation did not start`, and nothing was started. Submit it again
  under a new operation id: the active slot is free. A cancel, or a server
  shutdown, ends the wait and the record `cancelled`.
- For an export, the wait comes before the response stream starts, so a refusal
  is an ordinary 429 and nothing was read. An export submitted while an `optimize`
  runs is usually refused: the optimize takes the whole batch share, and the two
  already refuse each other.

A batch request for more than the batch capacity is granted the capacity and runs
alone. It is never refused for ever.

### What a refused client sees

A compute refusal is typed. The 429 body carries `refusal`:

```json
{"resource": "cpu_cores", "scope": "process", "limit": 4, "held": 4, "requested": 4,
 "cure": "retry", "retry_after_ms": 90000, "setting": "batch_cpu_claim_cores",
 "class": "batch", "waited_ms": 10003}
```

`resource` is what ran out (`cpu_cores`, claimed) and `setting` the setting that
governs the capacity that refused (`cpu_claim_cores` for the interactive class,
`batch_cpu_claim_cores` for the batch class). `scope` is where that capacity
applies (`process`). `limit` is the class capacity in cores claimed, `held` what
the class held when it refused, and `requested` what the operation asked for.
`class` is `interactive` or `batch` (a closed set: a third class would be a
change of the wire format) and `waited_ms` how long the operation waited (`0`
for interactive). `cure` says what helps: `retry` (the capacity is held by other
work, and `retry_after_ms` says when to come back) or `raise_setting` (only a
configuration change helps). `Retry-After` carries `retry_after_ms` in seconds.
The estimate is the recent mean time operations of that class held their weight
(within one second and ten minutes): a typical hold, not the time left in the
run now in flight. An interactive refusal says one second, and a batch refusal,
after a run of `optimize` calls, says about the length of one. Before the class
has run anything, interactive says one second and batch says its own wait. Every
other 429 keeps `Retry-After: 60`.

A refusal that no retry can cure has **no** `retry_after_ms` and no
`Retry-After`, and its `cure` is `raise_setting`: `class: batch` with `limit: 0`
means the batch class admits nothing (see [a budget of
one](#reads-keep-a-share-and-batch-keeps-a-floor)) until the operator sets
`batch_cpu_claim_cores`, so a client that follows the header cannot loop. A
refused `optimize` says it by its reason code: `[batch_cpu_unavailable]` is worth
submitting again under a new id; `[batch_cpu_disabled]` is not.

An interactive refusal can also come while the total is not full: the units that
were free are held for a waiting batch operation (below). Its message then says
`at the limit of N or held for a waiting batch operation`, and the one-second
estimate holds, since the hold-back ends when the work in flight does.

## Reads keep a share, and batch keeps a floor

The batch class has its own capacity, and interactive keeps the rest:
`cpu_claim_cores - batch capacity` units that no batch operation can take,
and it can use what batch leaves idle. With `cpu_claim_cores=8` and the
default batch share of 4, an `optimize` that holds 4 units leaves 4 for reads,
mutations, loads and merges, and an idle server lets them use all 8.

Batch work also has a floor, so sustained read load cannot starve it. While the
first batch operation waits and the total capacity is what blocks it, the units
that running work frees are held back for it: a new read arriving at that
moment is refused instead of taking the unit. The waiter is admitted as soon as
the work already running ends, which for a read is milliseconds. The hold-back
lasts at most the batch wait of that waiter (waiters that queue one after
another each start their own clock, so a steady stream of batch submissions can
extend it), and applies only while the total blocks the waiter:
when the batch class is at its own capacity (another export is running), reads
are not delayed for a waiter they cannot help.

Set `batch_cpu_claim_cores` to give batch more or less. A value above
`cpu_claim_cores` is lowered to it. A value equal to it gives reads and
writes no reserve while batch runs, and the server logs a warning. With
`cpu_claim_cores` unlimited and `batch_cpu_claim_cores` set, only batch is
limited. With both unset nothing is limited, queued or held back.

**A budget of one admits no batch work.** Unset derives half of the total rounded
down, which is `0` cores for a total of one: with one unit, an `optimize` that held it
would refuse every read for its whole run. So batch operations are refused at
once (no wait), with a message naming `batch_cpu_claim_cores`, and the server logs a
warning at start. Set `OMNIGRAPH_BATCH_CPU_CLAIM_CORES=1` to let one run, knowing it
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
  whatever weight it holds. That is why its weight is the whole batch share: it
  keeps other batch work and the reads over the interactive share out of the same
  cores, and the cores it uses itself are the budget's `cpu_cores`.
- It is **not per actor**. One actor can hold every interactive unit and every
  other caller is refused. The per-actor count (`OMNIGRAPH_PER_ACTOR_INFLIGHT_MAX`)
  bounds writes, not reads. Batch work is not limited per actor either: one actor
  with `export` permission can hold the whole batch class. A per-actor share needs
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

Pair it with [`cpu_cores`](cpu-budget.md), which sizes the pools. The two are
independent: threads and operations in flight change separately, and a server
bounds its cores best with both, because smaller pools also lower what each
operation uses.

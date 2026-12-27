# ADR: Remote optimize through the serving owner

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-10-29, as an RFC
- **Outcome:** accepted and built, but its routes stay off by default. The
  measurement that was to set their defaults and turn them on was not done.

## Context

`optimize` ran only in a direct process. For a graph in a cluster, that process
takes the cluster lock, which a running server holds, so a served graph could be
optimized only after its server stopped. Meanwhile every small commit added
fragments.

An earlier proposal (PR #1168) was closed: it mixed engine, server and
scheduling changes, and its acceptance was lost with a lost response. Another
(PR #1186) proposed a synchronous call with no record. The managed control plane
needed a durable operation id it could look up later.

## Decision

The process that serves a graph runs a manually requested, bounded `optimize` of
its `main` branch.

### Engine

- `optimize_as` is the one entry point. It requires the `maintain` grant on
  `main`, which `admin` does not include.
- A run takes the same writer gates as before and publishes once. It works
  table by table from a position it can resume. It stops starting tables at a
  time limit, `max_gate_hold`, or a byte budget for the run, and skips a table
  over a size limit without writing it.
- Each table reports `optimized`, `unchanged`, `deferred` with a reason, or
  `failed`. Only a definite failure stays with its table. An uncertain
  outcome fails the run. A later amendment covers a definite failure of
  index maintenance or a coverage read after a table commit. The graph
  publication keeps all committed links for that table and the report
  marks it `index_failed`.
- The shared publish helper takes an optional callback, called once before the
  first manifest request. Optimize uses it to record the commit's nonce, a
  random id the commit will carry, and the head it builds on. Other writers
  pass none.
- Nothing fails the run after the graph commit. The writer gates are released
  before the adjacency file is rebuilt, and that rebuild is limited in size.
- A write that overlaps a run prepares again at most once.

### The operation record

- A new control object per cluster, `__cluster/operations.json`, written only by
  the lock holder, always conditionally. The record is generic: `optimize` is
  its first kind.
- The caller chooses the operation id. While the record is retained, the
  same id and request return the existing operation. A submission with an
  expired id is refused, so eviction never permits replay.
- A run writes the record at acceptance before any effect, at start, before
  its first manifest request and at the end.
- A run whose publication is in doubt stays `publishing` until `main`'s head
  moves. Then a bounded walk of `main`'s history looks for the commit with the
  recorded nonce. A restart resolves records the same way and never reruns them.
- Records are bounded: 32 finished ones, at most four in doubt per cluster, and
  1,024 table outcomes per record. Deleting a graph settles its records.

### Server and CLI

- Three routes: start an optimize, look up an operation by id, and cancel it.
  They stay off until an operator turns them on, with defaults set by a
  measurement on a serving host.
- One operation runs at a time per cluster, as an owned server operation. A lost
  client stops waiting, not the run.
- The CLI chooses the id, prints it, waits, and after a lost response looks the
  operation up. It never sends the request again.

## Alternatives

- **A synchronous call with no record.** A lost response would stay unknown for
  good.
- **Block admission until an administrator reconciles.** History already
  answers whether the commit exists.
- **A worker outside the server.** Deferred, not rejected. Lance's compaction
  tasks already separate planning, rewriting and commit.
- **A general job registry.** Its specs are strings, and its jobs know nothing
  of the commit they made. It is left to the control plane.
- **A section in `__cluster/state.json`.** Older binaries refuse unknown fields
  there.
- **The graph commit as the only record.** A failed or empty run leaves no
  commit, and acceptance must be durable first.
- **Ids chosen by the server.** A lost acceptance would leave nothing to look
  up.
- **Prepare and publish in two engine calls.** The writer gates would be held
  across two calls owned by two layers.

## Consequences

- Direct `optimize` follows the same failure rules and lists every table in
  its report. It gains `--datasets`, `--max-gate-hold` and `--start-at`.
- It amended ADR 0011 for `optimize`: the serving owner runs it, not a separate
  process. It also amended Server runtime and online deployment, which had ruled
  out a second durable record.
- One run per cluster makes other graphs wait. The limit on records in doubt is
  cluster-wide, so doubt on one graph can block optimize on all (#1725).

### Replaced by Server state transitions and recovery

On the roots that decision covers, it replaced three passages:

- This decision kept the record beside version 2 of the ledger. There, a new
  owner stamps both the ledger and the record, and the later decision says who
  may write the record.
- This decision said an earlier owner's late write of the record is always
  refused. There, it can land until the new owner stamps the record.
- This decision left the ledger unchanged and let older binaries ignore the
  record. There, older binaries refuse the new ledger.

Operation ids, acceptance, settlement and retention stay with this decision.

### Left out

- Measuring the defaults on a serving host and turning the routes on.
- The record does not carry pending index work, and nothing reports which
  indexes a run built.
- An exit status for a run with failed tables, to be decided together with
  `cleanup`.
- An empty commit that settles a record in doubt without changing data.
- Served `cleanup`, index builds, automatic runs and named branches. #646 and
  #415 track served maintenance and an asynchronous merge.

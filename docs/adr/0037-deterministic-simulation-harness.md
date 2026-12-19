# ADR 0037: Deterministic simulation harness

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-18, as RFC 0037
- **Outcome:** accepted and shipped as the `omnigraph-dst` crate, with its
  pinned suite, nightly fleet and storage-cost golden. The items its review
  deferred to a second version were not built, and racing writers do not
  replay exactly.

## Context

Omnigraph's worst bugs were crashes and races on the object-storage path. They
happened under timing nobody could recreate, so they were found by incident or
by hand, and could not be run again. Wall-clock benchmarks hid storage costs in
their noise: a change that added 55 storage requests per operation shipped
unnoticed.

An earlier survey had named deterministic simulation as the goal. The
Adversarial correctness harness proposal compared runs after renaming their ids
and timestamps. Neither gave runs that repeat exactly.

## Decision

- The real engine runs in a world the test controls: an in-memory object store,
  a fixed clock, seeded ids and randomness, and a seeded workload. One universe
  is one judged life of one graph. It is named by a scenario, the rules of what
  may happen, and a seed, one number that picks what does happen.
- A failure is reported as its scenario and seed, and replays from them. The
  workload is never stored: it is derived again from the pair. A new kind of
  operation enters behind a scenario flag, so an old seed keeps its meaning.
- Every source of chance is seeded. The seed splits into streams for the
  workload, the ids, the scheduler and OS entropy. Ids and timestamps come from
  seams, so they are compared, not renamed away. A small libc shim answers
  entropy calls. Walks over hash maps sort first. Each universe has its own
  runtime with a seeded scheduler and a paused clock.
- A replay test runs each pair twice and requires equal reports before any
  other claim counts. The report holds the rows, the commit ids, a raw query
  result and every counter, not the full trace of storage calls.
- With several writers, each has its own seed stream and a seeded scheduler
  gives storage turns to named writers. The judge works out which order really
  happened and checks that it was legal, instead of predicting one.
- Faults come in three models. A storage call fails, lies, loses its answer or
  reads stale data, or a step before a publish fails. The process dies at a
  named crash window. Or it dies after the k-th durable write, which reaches
  every distinct crash state once. Storage calls and its own death are the
  only ways the world can hurt the engine; nodes send no messages to each
  other.
- Lane A models death: storage stops answering and the same process judges.
  Lane B kills a real child process and judges from a fresh one. Lane B shipped
  as a labeled preview.
- The harness keeps its own model of the expected state; the engine never
  supplies its own expectations. Five channels read the same state by different
  paths: what a write claims, query results, raw stored rows, past versions, and
  handles of different ages. Each check must first show it can fail on a
  planted defect. The list of checks is generated from the code.
- Rare states are built from birth by recipes woven into the workload, not by
  forking a running process.
- A nightly fleet runs fresh seeds. It adds draws but never adds reach.
- Coverage is a ledger: each crash window is crossed or named as dark with a
  reason. Storage call counts per operation are a golden file in CI, so a cost
  change fails as a named line.
- The crate is for development only. Engine seams compile to direct calls
  without the `dst` feature. Arms that use real timing find more but do not
  repeat; their failures ship as the seed, the operation log and the judge's
  dump.
- Strict replay of racing writers waited on Lance: seeded randomness and a fake
  clock inside Lance, and writer identity carried through its thread pools.
- ADR 0066 replaced the planned per-instance failpoint registries with one slot
  per seam. Parallel universes in one process were dropped with them.

## Alternatives

- **A simulator for the whole process.** Lance could not be wrapped without a
  fork.
- **A deterministic hypervisor.** Put off for its cost. It can fork a running
  process to reach a rare state; a universe takes a tenth of a second, so
  building the state from birth is cheap.
- **Rename fresh ids and timestamps, then compare.** Weaker where it matters:
  with seeded ids the ids themselves are checked. Renaming stays right for tools
  that run on real storage.
- **Kill at a moment in time, or at an instruction.** Time kills repeat some
  crash states and miss others; instruction kills need a hypervisor.
- **Hand-set cost ceilings on real backends (PR #503).** It measured two
  operations against limits set by hand. The harness counts every kind and
  writes its own golden. Its real-backend role was to move into a later
  version.
- **Do nothing.** That cost was already paid once.

## Consequences

- Production code keeps feature-gated seams, about thirty walks that sort
  before they iterate, and the write queue's count of lock releases, which
  default builds keep.
- Replay is checked on the report, not on the call trace. Racing writers and
  faults inside Lance do not replay exactly.
- Crash-state coverage excludes multipart uploads, the steps inside a rename and
  the deletes inside one prefix delete. A multipart upload fails the census.
- The server above the engine, such as a client that disconnects, is outside the
  model. Findings are proven in simulation only.

### Left out

- Qualifying lane B (#1751).
- Crash cuts inside multipart uploads, renames and prefix deletes
  (#1751).
- Replay of the full call trace and stored objects, with guards against new
  unseeded sources (#1751).
- Failing a run on unattributed scheduler calls, and turns for finish and
  timeout edges (#1751).
- A versioned manifest that declares each nightly run
  (#1751).
- Strict replay of racing writers, and byte totals in the cost golden, which
  wait on Lance (#1751).
- Cost columns per real backend and the order-swap check from PR #503. They
  were left to a later benchmark design.

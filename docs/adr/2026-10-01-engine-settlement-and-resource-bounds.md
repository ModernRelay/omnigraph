# ADR: Engine settlement and resource bounds

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-10-01, as an RFC
- **Outcome:** accepted in part. The join of query workers and the limits on
  keyed writes across tables shipped. Settlement of native storage work,
  reserved completion capacity and engine reuse were not built. Later decisions
  removed the need for engine reuse, and the resource contract moved to
  issue #1656.

## Context

Server runtime and online deployment needed a proof that an engine had finished
all its work before the server could replace or reuse it. The server already
owned admitted writes after a disconnect, but its drain proved only that the
server's own registered work had finished. Below that, a query producer, a
blocking file write or a multipart cleanup could still be running. Zero open
requests, an idle gauge, a held schema gate or a finished task did not prove
that nothing would touch storage or memory later.

The pinned Lance gave no public way to own that work. Local file writes bypass
any wrapper on the object store, an abandoned multipart upload is aborted from
a destructor, and a blocking write or a CPU job keeps running after its caller
drops it. Lance 12 did not change this.

Write limits were per table, so one write across many tables could hold many
times the per-table limit.

## Decision

### Built at once

- A query waits for its own graph producers and blocking workers before it
  returns success, an error or a panic. Each worker registers before it starts.
  Dropping the query stops new registrations, and a running worker adds
  children only through its own registration. The server keeps a read running
  after a disconnect so that this wait can finish.
- This joins Omnigraph's own workers only, not DataFusion tasks or Lance I/O.
  It promises nothing about how soon a cancelled query ends.
- Named mutations and keyed loads share one 32 MiB allowance for retained
  batches across all touched tables, on top of the per-table limits. Keyed
  parsing and the collection of removed IDs, for deletes, cascades and
  overwrite loads, have their own 32 MiB allowances for the whole operation.
  Exceeding a limit stops the write before it changes any table or publishes
  rows. A load may already have created its target branch, which survives
  the refusal. There is no setting to raise these limits.

### Required before an engine is reused

- One scope per operation records its root, serving epoch, identity, actor,
  settings and reserved resources. Every child, whether a task, a blocking job,
  a native request or a cleanup, registers before it can be accepted, and
  ownership never passes through a moment with no owner. Cancelling asks for
  cooperation. It never proves that the work stopped.
- The outcome of an effect and its settlement are separate facts. A known
  commit can still have cleanup running, and settled work can still have an
  unknown outcome.
- Native work is owned through public APIs of an unmodified, released Lance.
  No vendored or patched Lance and no new storage protocol.
- A remote request that timed out may still land. It keeps the scope
  unsettled until the backend gives a final answer or a fence makes it
  harmless. A timeout, an idle period, process exit or lock expiry is not proof.
  An ambiguous case that cannot be settled still stops the process.
- Reuse closes the serving epoch, waits for every owner, and only then returns
  a single-use capability bound to that engine and epoch. Any gap in coverage
  refuses reuse.
- Every resource limit has a unit, an owner, a lifetime and a point where it is
  acquired, joined to the pools DataFusion and Lance already have. For each
  resource, ordinary work plus reserved completion plus status must fit the
  configured total. Ordinary work cannot borrow completion capacity, and
  completion never waits on a permit held by the work it must finish. No
  ceiling on total process memory is promised.
- The same-engine transition of online deployment is checked on its own and
  does not create this capability.

## Alternatives

- **A task counter or a quiet period as proof.** Neither shows that native work
  has finished.
- **Wrap each call's future.** The real owner of the native work is below the
  wrapper.
- **A subprocess per graph engine.** It changes the server's design and still
  cannot settle a remote write that was already accepted.
- **A second allocator or memory pool that mirrors usage.** It is a second owner
  of the same memory.
- **A shadow recovery ledger.** It is a second source of truth.
- **A patched Lance or a cloud-only shortcut.** Parallel ownership, and outside
  the architectural rules.
- **Wait for a Lance upgrade.** Lance 12 and upstream main did not add the
  hooks.

## Consequences

- Multi-table writes, large deletes and overwrite loads that used to succeed
  can now be refused with HTTP 413. A delete can be split into several commits.
  An overwrite cannot.
- A query's success or error waits for its registered workers. Cancelling a
  caller frees nothing a running worker holds, and a query that stops early can
  still wait for a running worker.
- No storage format, publication door or idempotency store changed.
- Later decisions changed parts of it. Storage outcomes per operation and
  restartable ownership replaced the stop on ambiguous storage outcomes with a
  re-issue, a read-back and a fence on the version key. Server state transitions
  and recovery fences late requests instead of proving that an old owner
  stopped. Online deployment shipped with its narrower same-engine proof, so
  nothing needed general engine reuse.

### Left out

- Operation scopes through Lance, reserved completion capacity, process totals
  and engine reuse. The resource contract continues in #1656, with related work
  in #565, #724 and #702.
- Measuring how long cancellation and early completion take.

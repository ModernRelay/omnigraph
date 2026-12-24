# ADR: Owned server operations

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-30, as an RFC
- **Outcome:** accepted and shipped. Two later decisions changed parts of it.
  Storage outcomes per operation and restartable ownership lets the server keep
  running after most unknown storage outcomes. Graph access and cross-process
  writes replaced the exit codes.

## Context

A write ran inside the HTTP request that asked for it. If the client went away, the
write was dropped part way through, and nobody could say what it had done. Running
it in a background task with no accounting is no better: it uses capacity that
nothing counts, and shutdown can finish while it still runs. A failed command also
did not tell its caller whether running it again was safe.

## Decision

### Ownership and shutdown

- An admitted write belongs to the server until it returns. It runs once, with the
  input and the actor it was admitted with. A lost connection drops the answer. It
  does not stop the write or free its capacity.
- Admitting a write and closing the server go through one ordering point. A request
  that loses this race is refused and runs nothing.
- Every admitted write takes this path. A merge that also deletes its source branch
  has one owner for both steps.
- No timeout is put around the engine's work, and a result cannot be looked up
  later. A caller that left can have an unknown outcome.
- Read handlers and MCP tools also run in tasks the server owns. An error or a panic
  in a read does not stop the server.
- Shutdown closes admission for good and waits for all known work under one
  deadline. If the deadline passes, the process exits with an error.
- A panic in a write, a lost owner or an unknown write outcome closed admission for
  every graph and stopped the process. Only the engine can say that a failure came
  before any effect. The HTTP status and the error text cannot.

### Bounded admission

- Reads and writes have separate limits, for request bodies and for responses. Slow
  readers cannot block writes.
- Writes have limits on their number and on the input bytes they hold, in total and
  for each actor. A request over a limit is refused at once. There is no queue.

### Whole-command failure outcomes

- A failed data write in the CLI reports on the whole command: whether it may have
  had effects, and whether the caller can retry, refresh, recover or reconcile. A
  clean refusal at the end cannot hide an earlier effect.
- The exit code separates a failed precondition, and a busy server that admitted
  nothing, from every other failure. The caller decides whether to try again. This
  decision adds no automatic retry.

## Alternatives

- **Keep the write alive only while its client is connected.** This is the fault
  being fixed.
- **Run the write in a task with no limit and no owner.** Capacity leaks, and
  shutdown ends too early.
- **Treat a finished task as proof that its storage requests have finished.** A
  request already sent can still take effect. Replacing an engine or deleting files
  on that basis is unsafe.
- **Decide from the HTTP status or the error text that a retry is safe.** Neither
  shows that the whole command had no effect.

## Consequences

### Left out

- Proof that all native storage requests have settled, and memory reserved for
  finishing admitted work. Both are needed before an engine can be replaced.
- Looking up the result of a write after the client has gone.
- A limit on all of the engine's memory and I/O. These limits cover only the
  server's own resources.

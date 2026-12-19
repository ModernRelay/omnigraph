# ADR 0035: Served operation ownership

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-13, as RFC 0035
- **Outcome:** replaced by Server runtime and online deployment before any of it
  was built. The main idea, that the server owns a write once it admits it, was
  then built under Owned server operations.

## Context

The HTTP handler owned the engine's work. When a client disconnected or timed
out, the handler was dropped and the write was dropped with it. A dropped write is
not a rolled-back write: some of its effects may already exist. The caller could
not tell, and running the write again could apply it twice.

## Proposal

- An admitted write belongs to the server until its work has settled or shutdown
  cuts it off. A disconnect changes only who receives the answer.
- The server runs each write once. It never repeats one after an error, a panic or
  a lost client.
- Each served version of a graph has two gates, one for reads and one for writes.
  Each can close on its own. A closed gate never opens again: a new version gets
  new gates.
- A request keeps the exact graph version it started with. It never moves to a
  newer one, because its permission check, schema and queries belong to the old
  one.
- Closing a gate and waiting for its work gives a proof that the work is done. A
  timeout gives no proof and gives no permission to replace anything.
- A returned task does not prove that its storage requests have finished. The work
  stays counted until they have.
- Shutdown has one deadline for everything: connections, streams and writes. RFC
  0049 had already built the deadline itself.

## Decision

### Why it was replaced

- Four drafts described one server in parts that depended on each other. One RFC
  replaced them.
- Their recovery parts were written for writes that could leave tables half
  changed. ADR 0067, Detached table commits, removed that case.
- This draft also kept old versions readable during a deployment, through a
  separate gate. The replacement left that out.

## Alternatives

- **Wait for the write inside the handler.** A lost connection still cancels it.
- **Rescue the write only when the connection drops.** There is a race between the
  drop and the rescue.
- **Cancel a write on disconnect or timeout.** Neither proves that the write had no
  effect.
- **One gate for reads and writes.** A change that only has to stop writes would
  also stop every reader.
- **One gate for the whole process.** One graph would hold up all the others.
- **Reopen a closed gate.** An old callback could not tell the old period from the
  new one.
- **Hold a reference to the graph version and nothing more.** It keeps memory
  alive, but it cannot stop new readers or show that the old ones are done.
- **A separate time limit for each part of shutdown.** The limits add up and break
  the one deadline.
- **A stored queue or a table of results.** It would be a second source of truth.

## Consequences

### Kept by the replacement

- Ownership of admitted writes, gates that never reopen, one shutdown deadline, and
  no automatic repeat.
- Reads changed. This proposal left a read to its caller, so a disconnect cancelled
  it. Owned server operations later gave reads to the server as well.

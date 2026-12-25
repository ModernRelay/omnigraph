# ADR 0036: Atomic runtime activation and graph availability supervision

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-13, as RFC 0036
- **Outcome:** replaced by Server runtime and online deployment before any of it
  was built. The idea of one complete serving view per graph, switched in one
  step, was kept.

## Context

Serving a graph needs several parts that must match: the engine, the schema, the
policies, the stored queries and the caches. Replacing one part alone can create a
mix that never existed. A graph can also fail to open, or need recovery.
Restarting the server for that also stops the healthy graphs.

## Proposal

- Each graph serves one complete view that never changes. A request uses one view
  from start to end.
- A new view is built to the side and checked as a whole. If any query or policy
  fails to compile, the whole view is refused.
- Switching views is one step that cannot fail and does no I/O. The old view stops
  taking requests in that same step.
- Each new view gets a fresh engine and fresh caches, so late work from an old
  request cannot fill a new cache.
- One supervisor per graph reopens it after a failure, with limits, growing pauses
  between attempts and fair turns. A wake-up is only a hint and does not reset the
  pauses.
- The server starts listening before every graph is open. An unavailable graph
  answers 503, and an unknown one answers 404.
- A read-only server holds no object that can write.

## Decision

### Why it was replaced

- A fresh engine for every change was too strict. The replacement keeps the running
  engine, drains the affected requests and switches the schema, queries and
  policies that belong to it. Replacing an engine safely would first need a proof
  that all of its storage work has finished.
- The recovery steps came from ADR 0034, which lost its purpose when writes stopped
  leaving half-changed tables.
- The replacement uses one list of graphs that shows the state of each. This
  proposal kept the old list of ready graphs and added a second view.
- Supervised retry of a failed open became separate, later work.

## Alternatives

- **Refresh the running view in place, or refresh only the engine.** The other
  parts would stay old.
- **Drop an old view that is still safe to read when a rebuild fails.** It takes
  away reads for no reason.
- **Share caches between views and clear them on a change.** A late write to a
  cache could reach the new view.
- **Run recovery inside a build that can be cancelled.** Cancelling it could leave
  recovery half done.
- **Recover only by restarting the server.** It affects every graph. It stays as
  the emergency path.

## Consequences

- Every new view starts with cold caches, so the requests after a switch pay
  to warm them. Sharing caches would have made them part of the correctness
  argument.
- The supervisor retries on its own only a failure known to be temporary. Any
  other failure, an unknown one included, keeps the graph blocked until an
  operator acts or the configuration or the stored graph changes.
- The supervisor's memory is not a durable queue. After a restart, the work is
  found again from the applied configuration and the stored graphs.
- Supervision needs no change to the graph format. Status gains optional
  fields that old clients ignore, and the default list still shows only ready
  graphs. The others appear only when asked for.
- It leaves out recovery formats, cancelling an HTTP write, shutdown, general
  configuration reload, adding and removing graphs, fencing between several
  writers, and carrying warm caches over to a new view.

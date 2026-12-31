# ADR 0049: Control-plane seams: observe, readiness witness, bounded shutdown

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-03, as RFC 0049
- **Outcome:** accepted and shipped. A fourth part, restoring a ledger from a
  file, was taken out before acceptance and not built.

## Context

An operator that manages many clusters from outside needed two things the
engine did not give.

The first was a way to see drift without the cluster lock. A preview should
work while the server owns the cluster. Taking the lock only to look would
block deployments or force the owner to hand over.

The second was an honest replica. `/healthz` said that the process was alive,
and nothing more. Nothing said which applied revision a replica had booted
from, which graphs it could not serve, or that it had started to drain. On the
way down, graceful shutdown had no bound. One stalled connection could keep a
replica alive past the orchestrator's grace period, and the orchestrator's
kill then looked like a crash.

Both gaps were small and local. They did not need the wider server designs of
ADR 0034 and ADR 0035, which were still drafts.

## Decision

### Observe-only reads

- `cluster plan` and `cluster observe` read the ledger and the live graphs
  without taking the cluster lock and without writing anything. Graphs are
  opened read-only, and no recovery runs.
- Both outputs say `authority: observed` and name the `state_cas` and
  `state_revision` of the ledger they read. There is no locked plan mode and no
  `--observe` flag. A command run under a bundle with `state.lock: false` says
  `authority: unlocked`.
- An existing lock is reported, with its id, operation and age, and does not
  refuse the command. Pending recovery is reported as a warning. Nothing is
  swept.
- An observation never authorizes an effect. `apply` plans again under writer
  admission.

### Readiness witness

- `GET /readyz` needs no authentication, like `/healthz`. It reports a status
  (`loading`, `serving`, `degraded`, `blocked` or `draining`), the applied
  `config_digest` the process booted from, the ledger revision and CAS it read,
  graph counts and the shutdown grace. It answers 200 when serving or degraded
  and 503 otherwise.
- It reports counts only. Graph ids show the topology, so they stay behind the
  authenticated `GET /graphs` and the Cedar `graph_list` action. That route
  lists every registered graph with its state, whether it can be read and
  written, a cleaned-up failure and the action to take. Raw errors stay in the
  server logs.
- Readiness stays 503 while any graph is still loading. When startup has
  finished, a server with graphs is ready while any graph is ready, and
  `degraded` if some are blocked. An applied cluster with no graphs reports
  serving with zero counts, as ADR 0005 amended.
- A known graph that is unavailable answers 503 only to a caller allowed to
  read it or to list graphs. Anyone else gets 404, as for an unknown graph. A
  status never gives permission to retry a write.
- Every count comes from the server's one registry of graphs. Reading the
  status does no graph or storage I/O.
- `/healthz` does not change. It answers while the process drains.

The counts, the single `graphs` list and the 503 rule came from an amendment
accepted on 2026-10-02. They replaced the first shape, which had a separate
list and count of quarantined graphs.

### Bounded shutdown

- `--shutdown-grace-seconds`, else `OMNIGRAPH_SHUTDOWN_GRACE_SECONDS`, else 25,
  is one deadline for graceful shutdown. The signal listener is installed
  before any graph opens, so the deadline covers startup too.
- At SIGTERM or Ctrl-C, readiness turns to 503, the server stops accepting
  connections and lets work in progress finish. If it all finishes, the process
  exits 0. At the deadline an operating-system thread logs the unfinished work
  and exits with status 2. Zero means an immediate cutoff.
- A cutoff counts as a crash for the work it stops. The engine's recovery on
  the next open stays the authority. Nothing is deleted or repaired at the
  deadline.
- The orchestrator's own grace period must be longer than this value.

## Alternatives

- **Use `state.lock: false` to observe.** It is a bundle setting that changes
  every command and warns on each one, and it cannot mark a result as observed.
- **Build ADR 0034's read-only probe first.** The engine's read-only open
  already skipped recovery. Observing only needed the cluster crate to skip the
  lock and the writes.
- **Restore a ledger from a file.** Its real use is a restore point where the
  ledger and the graphs come back together. It is better designed once,
  against those.
- **List graph ids on `/readyz`.** It would get around the authentication and
  the `graph_list` check on `GET /graphs`.
- **Report the boot digest on `/healthz`.** Liveness and readiness have
  different users. A draining replica is alive but not ready.
- **Wait for ADR 0035's shutdown coordinator.** The deadline could ship alone.
- **A Tokio task as the watchdog.** A task cannot run while the executor is
  blocked or the runtime is shutting down, which are the cases a deadline is
  for. A thread can.

## Consequences

- The availability amendment broke the first wire shape on purpose. HTTP and
  Rust clients had to update with the server, and no old field names were
  kept. No stored bytes changed.
- A cutoff can stop a write halfway. Its safety rests on the commit protocol
  and recovery, as for a crash.
- The boot digest names the revision a process started with. After Server
  runtime and online deployment let a server activate a new revision without a
  restart, it no longer names the revision a replica serves.
- Anyone can read the counts on `/readyz`, so they show how many graphs a
  server holds and their state. Issue #1551 asks to keep the counts for
  operators only.
- Server runtime and online deployment later refused `state.lock: false`, so
  the `unlocked` label is no longer reached.
- Restoring a ledger was left for a later design of restore points. Startup
  retry was left to Server runtime and online deployment.

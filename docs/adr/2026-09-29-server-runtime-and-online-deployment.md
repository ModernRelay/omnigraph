# ADR: Server runtime and online deployment

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-29, as an RFC
- **Outcome:** accepted and mostly shipped. Retry after a transient startup
  failure, and proof that all native storage work has settled, were not built.
  It replaced ADR 0034, ADR 0035, ADR 0036 and Server lifecycle and online
  deployment.

## Context

Four drafts described one server in parts that depended on each other. Their
recovery parts were written for writes that could leave tables half changed,
and ADR 0067, Detached table commits, removed that case.

The server read its schemas, queries and policies once, at startup. Any change
needed a restart, which also stopped the graphs that had not changed. A write
belonged to the request that sent it, so a lost connection left its outcome
unknown. The cluster ledger had several modes of execution and could not say
exactly what a failed deployment had done.

## Decision

### One release line and owned work

- The CLI, the server and the cluster tools are deployed as one build with one
  wire contract. Anything else is refused before it has an effect. There are no
  adapters for older clients and no legacy response fields.
- The server owns an admitted write until it completes. A disconnect does not
  cancel it or run it again, and an unknown outcome never allows an automatic
  retry.
- A graph's admission gates close at once and never reopen. Resuming service
  opens new ones. Shutdown, activation and new requests share one ordering
  point and one deadline.

### Ledger v2

- Version 2 is the only ledger the cluster runs. A v1 ledger can only be
  converted, with writers stopped and data kept.
- One deployment can be outstanding per cluster. A second one is refused as
  busy, never queued.
- A deployment ID is printed before acceptance and never reused. After a
  lost answer, the caller looks up that ID. The same ID and input return
  the original record while the ledger retains it. Once it expires,
  `result_expired` reports both acceptance and outcome as unknown.
  Missing or expired evidence never authorizes replay.
- Each graph's effect is recorded as started just before the engine runs it,
  and runs at most once. An uncertain effect stops the deployment and keeps its
  slot. Recovery marks what never started as not attempted and never runs the
  original effect again.
- A schema change can publish only the version after the one it was prepared
  on. Recovery can publish a neutral commit at that version, to prove the
  original never landed.
- One process at a time holds the cluster's admission: the server for its whole
  life, or one direct operation. A timeout, lock age or process ID never grants
  a takeover. `force-unlock` names the exact lock and is an operator procedure.

### Graph creation and deletion

- An ordinary apply creates new graphs and deletes removed ones. There is no
  adoption, recreation of a missing root, acceptance of schema drift or catalog
  repair.
- Creation reconciles only its own new graph. It never resets a graph that
  holds commits or belongs to someone else.
- Removing a graph from the configuration deletes its whole root, with all
  history. Deletion is recorded before the first delete, is complete only when
  the root is verified gone, and resumes by its original ID.

### Online deployment

- The CLI sends the captured configuration once to the running server. The
  server answers after the ledger accepts it and keeps the work if the caller
  leaves. The CLI then follows that ID, and its timeout bounds only the wait.
- The server keeps its process and listener. It closes only the affected
  graphs, drains their requests, applies the change on the same engine and
  activates the new schemas, queries, policies and bindings together. Other
  graphs keep serving. A refusal before any effect restores the old view.
- This rests on a narrow proof for the same engine. No engine is disposed of or
  reused.

### Availability and restart

- The listener starts before graphs open, and at most four open at once. One
  inventory reports loading, ready, blocked and transitioning graphs. An
  unavailable graph answers 503 only to callers allowed to know it exists.
  Others receive the same 404 as for an unknown graph.
- A graph that fails to open for a passing reason under unchanged settings is
  retried by its owner a bounded number of times, with capped backoff.
- A clean shutdown drains all work and waits for every storage write the
  process sent before it releases the lock. On S3 it replaces the lock with a
  released marker under the same key. Any doubt keeps the lock.
- A fresh S3 cluster can be bootstrapped and its lock handed to the first
  server through a receipt.

## Alternatives

- **Always restart to deploy.** It stops graphs that did not change.
- **Refresh a handle or swap only the queries.** The views do not stay
  consistent, and old requests are not drained.
- **A separate apply process while serving.** Nothing fences it against the
  server's own controls and cleanup.
- **Dispose of and reuse an engine for every change.** Keeping the same engine
  allows a narrower proof.
- **Queue deployments, or let a new one replace a pending one.** No one needs
  concurrent deployments, and it adds states.
- **A deployment service, job store or compatibility framework.** The server
  already holds the lock and can accept the request itself.
- **Separate offline and online ledger modes, or several client versions.** An
  earlier draft had both. One protocol and one release line are simpler.

## Consequences

- During a deployment the affected graphs answer 503 to callers allowed to
  know they exist, even for historical reads. Other callers get 404. Only
  one deployment runs at a time.
- Operators must keep old binaries, raw writers and outside maintenance away.
  The lock orders supported entry points only.
- The wire contract adds structured deletion errors and replaces the
  separate `quarantined` list with one inventory.
- Later decisions changed parts of it. Storage outcomes per operation and
  restartable ownership keeps the server running after most unknown storage
  outcomes. Server state transitions and recovery fences late requests instead
  of proving that an old owner stopped. Remote optimize through the serving
  owner added one durable record for recorded operations. Internal format
  registry removed the v1 ledger conversion.

### Left out

- Retry of a graph's startup open after a transient failure
  (#1755).
- Proof that every native storage request has settled, and reserved memory for
  completion, before an engine is reused. Online deployment did not need them.
  Resource limits continue in #1656.
- A served deployment refused at schema preflight was found to close its graph
  anyway (#1280).
- Durable request idempotency (#513), live replacement of credentials (#434),
  historical reads during a deployment, online storage upgrades and automatic
  embedding.
- Azure stayed a preview behind its admission wrapper
  (#1749).

# ADR: Server lifecycle and online deployment

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-10, as an RFC
- **Outcome:** replaced by Server runtime and online deployment before it was
  built. That RFC kept the goal, a schema or query change with no restart, and
  changed how a deployment is submitted.

## Context

A server read its stored queries, policies and other settings once, at startup.
Its engine could pick up a newer schema, so old queries could run against a schema
they did not match. A restart fixed that, but it also stopped the graphs that had
not changed.

The request handler also owned each write. A lost connection left the outcome
unknown.

## Proposal

- The running server applies schema and query changes itself. The process and its
  port stay up, and graphs that are not affected keep serving.
- `cluster apply` does not call the server. It writes a checked revision to the
  cluster's ledger. The server watches the ledger and takes revisions in order. It
  skips a revision that a newer one replaced before the server reached it.
- For each deployment the server checks the exact input, closes the affected graphs
  to new live requests, waits for admitted work, applies, records the exact result
  and switches to the new view in one step.
- "Applied" and "active" are different facts and are reported separately. Several
  graphs can end up in different states, and the result says so.
- Reads of old versions that are still kept go on during a deployment.
- An admitted write belongs to the server until its storage work has settled.
- A failed command says whether the work has ended and, separately, what is known
  about its effects. An unknown effect is never permission to run it again.
- Some capacity is reserved for finishing admitted work, recovery, shutdown and
  status, so new requests cannot use all of it.

## Decision

### Why it was replaced

- It was one of four drafts that depended on each other. Their recovery parts
  described writes that could leave tables half changed, and ADR 0067, Detached
  table commits, had removed that case.
- It tied deployment to reads of old versions and planned stored IDs for every data
  write. Each needs its own storage or request design. The replacement left both
  out.
- It ordered and skipped revisions in the ledger. The replacement allows one
  unfinished deployment per cluster, because nothing needed several at once.
- It refused a deployment request sent to the running server. The replacement chose
  exactly that. The server already holds the right to write, so a bounded endpoint
  in it needs no second authority.

## Alternatives

- **Restart after every change.** It interrupts graphs that did not change.
- **Refresh the engine on a request or after an error.** Stored queries and
  policies stay old.
- **Swap the settings without waiting for running requests.** The server would
  notice a schema change too late, and nothing covers a crash in between.
- **Pause serving and run the apply in a second process.** The hand-over between the
  two can go wrong, and a lock inside one process cannot stop the other.
- **Always open a new engine.** Opening one for writing has effects of its own. It
  also throws away state that is still good.
- **Keep the old engine object to serve old versions.** Its schema and caches can
  still change, and a view that was dropped cannot be rebuilt from it.
- **A separate ledger for old versions.** It would be a second record of what was
  published.
- **Repeat a write after a temporary error.** The first attempt may have committed.
- **Build a full supervisor and job system first.** It would hold up smaller fixes
  that are useful alone.

## Consequences

- An online change the server cannot make is refused before it has any
  effect. The server never falls back to a restart without saying so.
- Rolling back a configuration is a new deployment, checked against the
  current state. It does not assume that data changes were undone.
- A deployment does not make an unsupported schema change valid. Replacing
  the binary, moving a graph's root and upgrading the storage format stay
  separate operations.
- A condition on the graph commit is not a request identity. Running a data
  write at most once needs a design of its own, and a deployment's identity
  cannot stand in for it.
- The apply ran inside the server only because nothing fenced a second writer
  across processes. Once such a fence existed, the proposal would move the
  apply back to the control plane.

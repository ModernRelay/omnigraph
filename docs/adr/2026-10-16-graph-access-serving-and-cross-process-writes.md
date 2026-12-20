# ADR: Graph access and cross-process writes

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-10-16, as an RFC
- **Outcome:** accepted; the identity, failure, access and client parts
  shipped. The engine part shipped for branches only, through two later drafts,
  and the one-writer boundary was not lifted.

## Context

Callers reached a graph in inconsistent ways. `--as` was refused on a served
write. Failures came in four shapes, and exit 2 had three meanings. Clients
learned their limits from a 403, Studio kept its own servers and tokens, and
desktop agents had no stdio path to a server's `/mcp`.

Writers also had to stay in one process, and nothing enforced it. Ordinary
writes were safe across processes through the `__manifest` version
compare-and-swap. Branch create and delete, schema apply, cleanup and dropping a
proposal relied on gates inside one process. Across two processes a write could
succeed on a branch being deleted, one name could get two live branches, and a
proposal could be both dropped and published.

Earlier revisions also proposed a second, local way to serve a graph. It was
discontinued on 2026-10-20, before acceptance.

## Decision

### Serving and identity

- The ordinary cluster-backed server is the only way to serve a graph, on
  localhost too. There is no standalone HTTP mode, `serve` command, generated
  policy or token, process registry or automatic hosting. A command names a
  target, as ADR 0059 defines, never a transport.
- A direct caller declares its actor: `--as`, else `operator.actor`. On a
  served target `--as` becomes an assertion sent as `Omnigraph-If-Actor`. A
  mismatch is `412 actor_mismatch` before any effect. An assertion can only
  narrow: no client supplies an actor the server trusts. The header came with
  HTTP contract 0.14.

### One failure model

- One registry, `ErrorCode`, holds every code a server or the CLI emits, and
  every failure carries a code.
- Every failure carries a `disposition`: `effects` (`none`, `partial` or
  `unknown`) and `action` (`fix`, `refresh`, `retry`, `recover` or
  `reconcile`). A lost response is `unknown`, and the CLI never resends it.
- A write the server cannot settle answers `outcome_unknown`. A later phase adds
  `disposition.check`: the branch, its head before the write and the
  publication id, so a later read can settle it.
- Exit codes follow the disposition: 0 success, 1 no effects, 2 unknown or
  partial effects, 3 done in part, 4 a condition the caller set did not hold,
  5 a bounded wait ended, 64 usage error, 75 busy.

### Access and clients

- `omnigraph access` reports the caller's actor and allowed actions.
- One table binds each operation to its CLI command, HTTP route and MCP tool, or
  states why not, and a test enforces it. A command's `--json` output is the
  route's body.
- `omnigraph mcp` is a stdio bridge to one graph on an existing server, with
  read-only tools unless `--write` is given. `omnigraph studio` opens a server
  target in Studio, which gets its static token from the CLI's
  `credential get`. Neither starts a server, and both refuse a direct target.

### Engine: control facts

- A control fact is a `__manifest` row that changes no table or schema, so it
  records no graph commit: a branch's tombstone on its own chain, its
  registration on `main`, and a proposal's drop record on its target branch.
  Every publish attempt reads them and refuses with `branch_deleted`,
  `branch_exists` or `commit_dropped`.
- Create registers the branch on `main` before writing its tree. Delete
  tombstones a ready branch on its own chain, then retires the registration
  on `main`. If creation stopped before writing the tree, deletion only
  needs to retire the registration.
- Cleanup can reclaim an unregistered graph tree regardless of age once no
  retained data depends on it. Table files have separate retention rules.
- A proposal drop publishes its record before releasing any tag.
- Each fact carries an attempt id so the publisher can recognize its own
  work after a lost answer. The retired row is the exception. Its value is
  `-`, with no id, because concurrent deletes converge on the same row.
- The gates inside one process stay, only to save wasted work. Control facts
  need a new storage format, and the one-writer boundary stays until this part
  passes its own evidence.

## Alternatives

- **A second, local serving model.** Its generated identities and policies, own
  routes, boot paths and process discovery were another contract to keep.
- **Turn a direct target into a server.** A storage address does not authorize
  a deployment, a policy or a process.
- **A daemon that every CLI write goes through.** Safety across machines still
  belongs in the engine, and a daemon adds a lifecycle and version skew.
- **A cooperative writer lock on one machine.** It protects only cooperating
  writers on that machine.
- **A CLI refusal field beside `code`.** Two names for one failure.
- **Studio starts a server or reads the CLI's files.** It would own storage and
  drift from the CLI's resolver and tokens.
- **The generic bridge for agents inside Studio.** Studio's gateway also limits
  their branches and can ask before each write.
- **Learn access from a 403.** A refused write is too late to learn a limit.

## Consequences

- Exit codes moved: usage errors from 2 to 64, managed refusals from 2 to 1,
  managed `recovery_required` from 4 to 2, managed cancellation from 6 to 1.
- Some parts shipped in another form. Static tokens moved to the OS secure
  store, so there is no `credential get`. Studio's link names the graph by its
  address. The bridge also relays managed targets (#1179).
- The branch changes shipped in storage format 18 through Writer epoch fence
  and Branch existence in the catalog. Downgrade is export and load.

### Left out

- The drop record. A drop and a publish of one proposal in two processes can
  both succeed (#1757).
- Lifting the one-writer boundary for branch control, schema apply, proposal
  drop and cleanup (#1758).
- `disposition.check`.
- The CLI's own codes, such as `target_kind_unsupported`, are outside
  `ErrorCode`.
- A test that each command's `--json` output equals the HTTP body.
- Installing Studio from the CLI was not accepted with the rest. It waits for
  Studio releases a launcher can verify (ModernRelay/omnigraph-studio#3).

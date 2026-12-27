# ADR 0046: Read-only index status

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-25, as RFC 0046
- **Outcome:** accepted. The status report shipped in PR #1628. The command that
  waits for indexes, and some details of the report, were not built.

## Context

Nothing builds an index in the background, so a declared index can be missing or
can cover only part of the data. Answers stay correct, but reads cost more.

The only structured report of this was part of the output of `optimize`. That
command also compacts data, builds indexes and publishes a commit, so asking
about an index could build it. It could not be polled freely or run with
read-only access (issue #550).

## Decision

- Index status is a read. It never builds anything, and nothing in the engine
  depends on it. A CLI command and an HTTP route return the same report. The
  route needs the same permission as any read of the branch.
- Each report comes from one pinned snapshot of published state. A build that is
  still running is invisible, so there is no "in progress" state.
- Every declared index is in one of six states:
  - `current`: built, and covers every entity.
  - `missing`: declared, never built.
  - `lagging`: built, but it may not cover every row, or it is a vector index
    split into several parts. It costs only time.
  - `incompatible`: a full-text index that refuses searches until it is rebuilt.
  - `unbuildable`: the data does not allow it yet, for example a vector property
    with no vectors.
  - `unsupported`: Omnigraph builds no index for this declaration. Only a schema
    change clears it, so it is not an alarm.
- `incompatible` is decided by the check that a search itself uses, before any
  rule about coverage or empty tables. It means exactly that a search would be
  refused.
- The report and the index build read the same list of declared indexes.
- Missing evidence never counts as coverage. If an index has no record of what it
  covers, it is `lagging` and its counts are left out.
- Counts are entities, with deleted ones excluded, not files or fragments.
- A row gives a reason code, a remedy code and a message. New reason codes can
  appear, so a script must accept unknown ones. The message is for people and
  must not be parsed.
- States are data. The command succeeds whenever it can produce a report.
- A load receipt, the server's readiness endpoint and the upgrade check show
  views of the same report. The readiness endpoint shows counts only, no names.

## Alternatives

- **Keep polling `optimize`.** Every check changes the graph.
- **Add index state to `snapshot`.** That command lists table versions. Index
  health has different rows and changes at a different pace.
- **Return Lance's own index statistics.** `missing` and `unbuildable` depend on
  the schema, which Lance does not know.
- **Store a work list or a progress file.** It is a second copy of facts that can
  be worked out cheaply. It can be wrong after a crash and needs its own locking.
- **One `degraded` state, as first drafted.** A lagging index and an incompatible
  one need different commands, and only one of them refuses a search.

## Consequences

### Left out

- `omnigraph index await`: wait until no declared index needs a command, with a
  timeout. It would not wait for an index that cannot be built, because waiting
  does not help. Issue #550 asks for it.
- Rows for indexes that exist but are not declared in the schema.
- A reason code for an index whose kind cannot be read.
- A report for an older snapshot. Only a branch can be named.
- The index's name and the time it was last built.
- A repair for a BTREE or vector index that has no record of what it covers. The
  plan was that `optimize` would rebuild it in full.
- Progress of a running build, index events on the change feed, and one report
  over many graphs.

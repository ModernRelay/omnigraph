# ADR 0067: Detached table commits

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-14, as RFC 0067
- **Outcome:** accepted and shipped. It replaced the recovery protocol of ADR
  0022 and all of ADR 0065. One part of it, called promotion, was removed later
  by Detached-only tables.

## Context

An ordinary Lance commit moves the head of its table at once, before the graph
publishes the change. When the graph then failed to publish, the table kept a
change that did not belong to any graph commit.

That change was not harmless. Lance places a new commit on top of whatever is at
the head, so the next write would have carried the failed write's rows with it.
Each write therefore stored a recovery file first. A later write had to read the
file, work out what had happened, and finish or undo it. One file that could not
be settled blocked every write to the graph (issues #554 and #694).

Lance also has detached commits. A detached commit is stored in full, but it
does not move the head, and nothing builds on it unless told to. Lance added
them partly for tables whose history is managed somewhere else. Here
`__manifest` manages it.

## Decision

- Every change to a table is a detached commit: a mutation, a load, each part of
  a merge, an index build, a schema rewrite and a compaction. It is built from
  the version that the graph's `__manifest` names, or from the previous commit
  of the same write.
- Creating a table is the exception. Lance cannot create a dataset with a
  detached commit.
- For each table, the graph commit stores the table's version number, the id of
  the detached version and the id of its transaction. Readers use the
  transaction id to check that they opened the right version.
- One publication of `__manifest` makes the whole write visible.
- A write that fails before publication returns its original error and changes
  nothing that a reader can see. It leaves only versions that nothing refers to,
  and the caller can try again.
- So there is no recovery file, no rollback and no repair step before a write. A
  graph that still holds a recovery file from an older release is refused for
  writing until that release has settled it.
- If the answer to a publication is lost and the outcome cannot be confirmed,
  the result is unknown. The error names the graph commit so that the caller can
  look it up. It is never a signal to send the write again.
- A compaction publishes only if the table version it started from is still
  current. Otherwise it is discarded, because publishing it would hide the rows
  of a newer write.
- Age does not prove that an unpublished version was abandoned. A slow writer
  can outlive any time limit.

Promotion was the last step. After publication, the writer repeated each
detached commit on the table's ordinary history. The RFC considered leaving this
out. It kept the step so that Lance could go on cleaning up old versions, and so
that Lance's version stamps on rows stayed in order for the change feed and
merges.

Detached-only tables removed promotion. Omnigraph had to do part of the cleanup
itself anyway, promotion added commits to every write, and one foreign commit on
a table could block it with no way out.

## Alternatives

- **A write-ahead log for the graph.** `__manifest` already is one. The recovery
  files existed because table changes were live before publication, and a log
  does not change that.
- **A log that accepts a write before readers can see it.** ADR 0018 and ADR
  0026 were built on Lance's MemWAL and removed. A client that needs this can
  put a queue in front of Omnigraph.
- **An ordinary commit that fails if the head has moved.** Lance had no such
  commit, and the pull request that proposed one was closed.
- **Store the transaction in the recovery file and repeat it after a crash.**
  The recovery files, the step before each write and the rollback would all
  remain.
- **Write the new version under a temporary name and copy it into place after
  publication.** Lance does this only inside one kind of commit handler, so
  every operation would need a custom one.
- **A private Lance branch for each merge (ADR 0065).** It covers merges only.
  It also keeps creating and deleting Lance branches on tables, and deleting one
  is not a compare-and-swap.
- **One Lance dataset for the whole graph.** It was judged the stronger end
  state, simpler and faster. It was not chosen because it rewrites how the
  engine decides what is current and needs a new storage format and its own
  compaction planner. It also had no evidence yet for graphs with many types.
- **Wait for Lance to support transactions over several tables.** That work was
  not moving, and it would not replace the graph's own publication.

## Consequences

### Left out

- A request id that lets a client safely repeat a write whose answer was lost
  (issue #513).
- Several writes in one publication. A branch still publishes one commit at a
  time, so this RFC makes failed writes cheap and does not raise the limit on
  commits per second.
- Replacing `__manifest` with one small record for each graph commit. ADR 0068
  proposes it.

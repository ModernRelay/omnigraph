# ADR: Detached-only tables

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-21, as an RFC
- **Outcome:** accepted and shipped. It removed the promotion step of ADR 0067.
  The deprecated `cleanup` field it kept for one release was not removed.

## Context

Under ADR 0067 every table change is a detached commit, and one `__manifest`
publication makes a write visible. After publication, a step called promotion
repeated each detached commit on the table's ordinary, linear history. It was
kept so that Lance could go on cleaning up old versions, and so that Lance's
version stamps on rows stayed in order for the change feed and merges.

The implementation showed what promotion cost:

- Cleanup had not stayed with Lance. Stock cleanup deletes files that only a
  detached commit uses, so Omnigraph already ran a second collector, a proof
  that tied each delete to the promoted copy, and a rule that skipped stock
  cleanup on a table while a detached commit was pending.
- A foreign linear commit on a table blocked promotion of that table for good.
  Nothing could clear it, and merges, index builds, schema apply and
  compaction were refused behind it.
- Some kinds of Lance transaction could not be staged on their own, because
  their promotion could not be checked.
- Every write paid one more commit per touched table, and a writer after a
  crash paid for the promotion its predecessor had not finished.

The draft recorded in ADR 0068 proposed delaying promotion. Retiring it
first kept that machinery out of a second storage format.

## Decision

- A table change stays a detached commit for its whole life. A reader opens the
  detached version that the table's pin names and checks its transaction id.
  Creating a table is still a linear commit, because Lance cannot create one
  detached.
- No writer makes a linear commit on a graph table. A linear commit above the
  table's last linear version is foreign: it is never published or adopted, and
  `cleanup` lists it as `foreign_versions`. No read or write looks at a table's
  linear head.
- The pin keeps its table version number, the base plus one, as a logical
  version only. No Lance version has that number. Each registration row records
  the table's last linear version, and every writer carries it forward.
- A branch merge's chain of detached commits publishes one table version, at
  its tip.
- The graph collector replaces Lance's cleanup on graph tables. It traces
  pins from retained `__manifest` versions on every live branch, each
  branch's oldest version, tags and the merge bases still needed.
  `--keep N` counts `__manifest` versions per live branch. Cleanup preserves
  independent native table branches and the files they borrow.
- All handles on a graph in one process protect the available versions and
  native branch captured by a read until the last snapshot, Blob reader or
  scan stream releases them. This grants no new right to fork or merge.
  Readers in other processes must stop before cleanup.
- Cleanup removes unretained published versions and staging that can no
  longer publish. Age alone cannot prove that staging is dead. At each table
  location, cleanup removes all selected manifests before deleting any
  files they reference. If interrupted, it leaves each version readable or
  identifiable as reclaimed. A later pass can reclaim orphaned files once
  they are more than seven days old.
- Row stamps are not in order on detached commits, so change discovery reads
  the change set each commit carries: inserts and updates from its transaction
  file, and deletes from ids the writer stores in the commit's transaction
  properties, or in a file when they are large. When a commit cannot prove an
  interval, such as across a compaction or between branches, the exact
  comparison of both versions runs. Intervals wholly in the old linear history
  keep the stamp path.
- A branch no longer forks a table at its first write. It stages detached
  commits on the dataset its inherited pin names, so two branches can hold two
  detached chains in one dataset. Forks made earlier stay valid.
- A writer whose publication is refused leaves its staging to the collector.
- Deleted with promotion: the reconciler, the rule on what may be staged, the
  proof and the reaper built on promotion, deferred cleanup, and the blocked
  state. A later amendment also removed `repair`, which by then only reported
  what `cleanup` lists as foreign.
- A new storage stamp, v11, refuses older binaries. Its upgrade step promoted
  every pending pin one last time and recorded each table's last linear version.
- Each `cleanup --json` row gains four fields. `old_versions_removed` stays for
  one release, with the value of `manifests_removed`, and is removed at the next
  release boundary.

## Alternatives

- **Keep promotion.** It keeps the reconciler, the proof, the staging rule,
  deferred cleanup and a blocked state that nothing resolves.
- **Delay promotion, as proposed in ADR 0068.** It keeps every mechanism, and while
  a pin waits, the change feed falls back to a comparison with no bound.
- **Promote only to export a table.** Possible later work. Cleanup removes the
  chain that replay needs, and replay cannot rebuild a merge chain's version.
- **One Lance dataset per graph.** A stronger end state, but a larger format
  decision for its own RFC. This decision is a step toward it.
- **A collector that trusts an age limit.** A writer can outlive any limit.
- **Wait for Lance's cleanup to trace detached commits.** Upstream has not
  moved. The request stands.
- **Version columns written by Omnigraph.** First chosen for change discovery.
  Dropped because every row would hold a second copy of the graph version.
- **Record change sets with the graph commit, or have Lance stamp rows with the
  published version.** The first is larger and can disagree with the rows. The
  second waits on a Lance release and stays a later request.

## Consequences

- An external Lance reader of a table directory sees the last linear version,
  so it reads old rows without any error. `omnigraph export` is the supported
  way out.
- The only reversal is export and rebuild, which loses history and branches.
- Omnigraph decides what is deleted on its tables, not Lance. A `cleanup` run
  costs work in proportion to retained versions, tables and branches, plus the
  garbage it examines, never per request.
- A crashed writer's staging on an idle branch stays until the branch moves.
- `--keep` changed meaning at the new stamp.

### Left out

- Removing `old_versions_removed`. It was promised for the next release, and
  was not removed.
- The planned change-feed diff kept a predicate that filters on the row stamp.
  It could not run at the time, and whether it would become a fragment window
  or the exact path was left open.
- Pruning each branch's own `__manifest` history (#644), and an incremental
  cursor for the collector's discovery.
- A route for converting a cluster-managed graph to the new stamp was left
  undecided.

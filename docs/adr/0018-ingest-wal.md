# ADR 0018: Streaming-ingest WAL on Lance MemWAL

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-02, as RFC 0018
- **Outcome:** rejected. ADR 0026 took over this design and was built. Its code
  was then removed, and both RFCs were rejected.

## Context

A write pays for a whole graph commit however few rows it carries: one storage
commit for each table it touches, then one publication that makes the change
visible. Publications on one branch happen one after another, at the rate the
object store accepts conditional writes.

That is a poor fit for many small writes, such as event streams, agent telemetry
and embeddings that arrive a few at a time. Such a producer had to collect rows
into batches itself, and nothing was durable until a batch was loaded.

## Proposal

- A type opts in with a `@stream` annotation in the schema. A new endpoint
  appends its rows to a write-ahead log, a durable record of writes that have not
  been applied yet, and acknowledges each row once the log holds it.
- The log is Lance's own, MemWAL, which works on one table at a time.
- An acknowledged row is not visible yet. A later step, the fold, merges logged
  rows into their table and publishes them as one graph commit. The fold
  publishes the way every other writer does.
- Checks that need only the row run before the acknowledgement. Checks that need
  stored data (edge endpoints, cardinality, uniqueness) run at the fold. A row
  that fails there goes to a table of rejected rows, because its acknowledgement
  cannot be taken back.
- Ordinary reads do not change. A read can ask to see rows that are not folded
  yet.
- Creating, merging or deleting a branch first folds the log until it is empty.

## Decision

### Why it was rejected

The RFC gives this reason, found after the design was built under ADR 0026. The
log made rows durable one table at a time, but Omnigraph must publish one atomic
commit across several tables. Joining the two took an extra coordinator, and that
coordinator dominated throughput. Bounded batches, loaded directly as graph
commits, replaced the log.

ADR 0026 records the reasons in more detail.

## Alternatives

- **Leave producers to batch their rows into `load`.** Each producer builds its
  own buffer, and its rows are not durable until the batch commits. The final
  decision went back to bounded batches.
- **A log written by Omnigraph.** Lance already had a complete one.
- **A log that takes part in deciding what is published.** It would be a second
  authority for the graph beside `__manifest`.
- **Acknowledge a row before it is durable.** The proposal kept the rule that an
  acknowledgement means the data is stored.
- **Compute embeddings before the acknowledgement.** The call to the provider is
  slow and external. The proposal computed them at the fold. ADR 0026 later
  rejected that too.

## Consequences

### Left out

- A separate log for each branch. It was deferred, not refused.
- Deletes through the stream. They needed support from a later Lance version.
- Lance data overlay files, another way to make small updates fast. They were
  experimental at the time and were left to watch.

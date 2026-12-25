# ADR 0026: MemWAL streaming ingest

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-10, as RFC 0026
- **Outcome:** rejected. It was built, up to server routes and CLI commands, and
  removed in PR #449 before any release contained it. It had replaced ADR 0018.

## Context

ADR 0018 wanted producers of many small writes to get a durable answer without
paying for one graph commit per write. This RFC took over that goal and fitted it
to the write protocol of ADR 0022.

## Proposal

- Use MemWAL, the write-ahead log that Lance provides for one table. A
  write-ahead log is a durable record of writes that have not been applied yet.
- An acknowledgement means that the row is durable in its table's log. It does
  not mean that the row is visible. Ordinary reads see only published commits.
- A step called the fold turns logged rows into a graph commit through the
  ordinary write protocol. It is the only way they become visible.
- Checks that need stored data (edge endpoints, cardinality, uniqueness) run at
  the fold. A row that fails there cannot have its acknowledgement taken back, so
  it is recorded as a dead letter, which a later write to the same key can
  replace.
- Each row names a write id chosen by its client and the token of the write it
  follows for that key. An internal table keeps the current token of every key
  that was streamed.
- Each table in the stream has a stored state: open, draining or sealed. In all
  three it refuses ordinary mutations and loads, because they would bypass the
  tokens. A schema change needs an export into a new graph.
- The first version was limited to `main`, upserts, one log per table, one writer
  process and cluster deployments. It deleted nothing from the log, so storage
  grew without a limit.

## Decision

### Why it was rejected

The RFC gives three reasons:

- **The log covers one table, and a graph commit covers several.** The experiment
  proved that MemWAL can durably accept the rows of a table. Omnigraph still
  needed its own machinery for the rest: checks across the graph, tokens, the
  fold, correction of failed rows, the state of each table, and publication
  across tables.
- **That coordination dominated throughput.**
- **Rows were durable before they were visible.** The product did not need that
  contract.

PR #449, which removed the code, adds:

- Benchmarks showed that ingestion through the log was substantially slower than
  an ordinary load. Neither the RFC nor the pull request records the figures.
- The path repeated durability and recovery work that Lance already does, and its
  storage formats were a lasting burden for correctness and maintenance.

### What replaced it

A client sends a bounded batch of nodes and edges, and the ordinary load writes it
as one graph commit. The answer comes after that commit is durable and visible. A
producer that needs its rows accepted before they are visible puts an external log
or queue in front of Omnigraph.

The storage formats of the removed builds were abandoned. A graph written in one
of them is not converted. It must be exported with the build that wrote it and
loaded into a new graph.

## Alternatives

- **A log, a sharding protocol or a merging reader written by Omnigraph.** Lance
  already had them.
- **Let the order of arrival decide between two writes to one key.** If the answer
  to a write is lost and the client sends it again, the old value can overwrite a
  newer one. The tokens exist to refuse that.
- **Compute embeddings at the fold, as ADR 0018 proposed.** Recovery must be able
  to repeat a fold exactly, and a call to an external provider cannot be repeated
  exactly. The client had to send the vectors.
- **Delete old log files directly.** Some empty files are fences that stop a
  replaced writer. With one deleted, that writer could be told that its write had
  succeeded. Lance offered no public operation to reclaim the log.
- **Promise a limit on the storage the log uses.** A crash can leave files that
  Lance does not keep count of, and Lance gave no size in advance for what it
  would write.
- **Drop a row that fails at the fold, or every row folded with it.** The rows
  were acknowledged, so each needs a recorded result.
- **Identify a failed row by its position in the log.** Lance did not return that
  position, and one log entry can hold several rows.
- **An append mode.** Nodes and edges have an identity, and a retry could store
  the same id twice.
- **Switch streaming on with a server flag, or only in the cluster's state.** A
  server flag is one process's view of a fact about the whole graph, and a writer
  that bypasses the server would not see the cluster's state. The switch was
  stored in the graph.

## Consequences

### Left out

- Fresh reads, which would also see rows that are not folded yet. They could not
  be atomic across tables.
- Streaming into other branches, several logs per table, streamed deletes, and
  more than one writer process.

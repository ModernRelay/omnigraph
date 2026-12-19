# ADR: Logical graph fingerprints

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-12-15, as an RFC
- **Outcome:** accepted; the full-scan read and its reuse inside one process
  shipped. The benchmark at the proposed scale was not run.

## Context

A caller that copies or rebuilds a graph needs to know whether the copy holds
the same logical contents: the same schema, entity ids, values and directed
edges. Counts can all match while one edge points to the wrong node. In the
other direction, compaction can change every byte of a file without changing
the answer.

Comparing exports decodes large values again for every branch and ties equality
to the export encoding. Native diff compares commits within one history, not two
independently loaded graphs. The benchmark digest leaves out generated ids on
purpose, so it cannot see an id change.

## Decision

- The embedded Rust SDK gets one read, `fingerprint`, for a branch or a
  retained commit. It adds no CLI command, HTTP or MCP route, or permission.
- The report names the resolved commit, the algorithm (`og-logical-v1`), a
  schema digest, an entry for each type in a fixed order (empty types included)
  with its live count and digest, and a graph digest. Different algorithms
  cannot be compared. Equal digests mean equal contents, and nothing about
  ancestry, policy or retained history.
- The read holds one view under the same protection as export, and refuses
  instead of returning part of a report. A past commit is fingerprinted with the
  schema accepted at that commit, or the read is refused.

### What counts as equal

- The schema digest uses the schema without local ids. Each `@key` keeps the
  member order that derives entity ids, because a rename can change sorted
  order without changing the ids.
- A row includes its kind, type, logical id, endpoints for an edge, and every
  declared property, generated ids included. Physical addresses, Lance's
  virtual columns, index state and commit metadata are left out.
- A value is encoded by its declared type, with a bit for presence. A managed
  Blob counts by its length and the SHA-256 of its bytes. An external Blob
  counts by its URI, offset and length, and is never fetched.
- Each type is a fixed, shallow tree of SHA-256 hashes. An id's bucket comes
  from the hash of the id alone, so an insert changes one bucket. Every hash
  carries the algorithm and a domain tag. The exact bytes are pinned by test
  vectors, and any change needs a new algorithm id.

### When it is computed

- On demand. Ordinary writes do no fingerprint work. A fresh scan defines the
  answer, and any reuse must give the same bytes.
- Reuse only what is proven unchanged. An unchanged table version is reused only
  after its immutable identity is checked. A changed one is brought up to date
  through native change discovery from a cached base on the same root. Anything
  else is scanned. A cache from one root is never copied into another.
- A handle keeps one common base and its latest result. It scans instead after
  1,024 generations, or when it cannot prove one straight line of history.
- The cache is private to the process, bounded in memory, time and concurrent
  reads, and can be dropped at any time. Reuse across restarts may come later,
  only if it passes the same tests.

## Alternatives

- **Counts or sampling.** Cheap, but one rewired edge passes.
- **Compare sorted exports.** The work grows with every branch's full size, and
  equality depends on the export format.
- **Record a fingerprint on every commit.** Later reads would be fast, but every
  publication path would change and gain a new durable field.
- **One flat streaming hash.** Simpler, but a change near the start forces a
  full rehash. It was kept as a baseline for measuring the tree.

## Consequences

- The report reveals counts and whether contents are equal. It and the cache
  must be kept as private as the graph.
- Two releases can compare reports only when both implement the same algorithm.
- No storage format, export encoding or commit protocol changed.

### Left out

- The release benchmark at the proposed scale, and with it the goal that a
  warm read at 5% churn take at most a tenth of a full scan
  (#1764).
- Reuse across restarts. The benchmark decides whether it is worth its storage
  and invalidation cost.

# ADR 0033: Blob management

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-09, as RFC 0033
- **Outcome:** accepted. The correctness fixes, the engine read facade, reads
  over HTTP and the CLI, writes of one cell and batched reads shipped. The Blob
  benchmark and production delivery telemetry were not built.

## Context

Blob was an accepted schema type, but not a working feature. Writes and export
handled it; queries, reads, the server, the CLI and maintenance each treated it
differently, and some gave answers that looked right and were wrong:

- A query returned null for every node Blob that held a value.
- Two helpers read a valid empty Blob as null. Export, updates, merges and
  schema apply inherited the mistake.
- Compaction in the pinned Lance could turn an empty Blob into null.
- A `@unique` on a Blob in the type body was accepted, then failed on write.
- The embedded read returned Lance's own file handle, for nodes only, on the
  current branch only.
- Any string not marked `base64:` was taken as an external URI, which the server
  then read with its own credentials.
- There was no way to read, upload or clear a Blob over HTTP or the CLI.

## Decision

- A Blob is one property of a node or edge. Its value is null, managed bytes
  (possibly empty), or a reference to an external object. Only Arrow's validity
  flag tells null from empty.
- Lance decides where managed bytes are stored and how. That is never shown, and
  the schema has no settings for it.
- One engine facade, which reads the stored descriptor first. A selector names
  the entity kind, type, id and property. A read takes a branch or a commit; a
  write takes a branch. Lance types are not exposed, and the old read that
  returned Lance's handle was removed with no wrapper.
- Each engine read returns at most 4 MiB. One HTTP response can stream a
  larger value in several chunks.
- Each managed value has a strong ETag derived from the table version it was
  read from.
- A historical read that cannot prove a property's or branch's identity is
  refused. New fields carry a stable property marker. Lance field ids are never
  used as identity.
- HTTP gets `GET` and `HEAD` with one byte range and the conditional headers,
  `PUT` of raw bytes, and `DELETE` to clear a nullable cell. A write changes an
  existing cell only, can require the cell's ETag, and returns the commit.
- For a whole external object, `GET` and `HEAD` redirect to the stored URI
  with HTTP 302. If the stored reference names a range, the server returns
  500 without a redirect. A redirect would expose bytes outside the cell.
  The server never opens, proxies or signs the external object.
- The CLI gets `blob get`, `blob stat`, `blob put` and `blob clear`, with the
  same results embedded and remote.
- A Blob write goes through the ordinary mutation staging and one publication.
  It has no recovery path of its own.
- New external references are denied by default. A graph may allow exact bases,
  each for server or embedded use only; a scheme alone allows nothing, a server
  never accepts `file://`, and a base may not overlap Omnigraph's own storage.
  Existing references stay readable.
- A query that projects a Blob is refused until queries have a real Blob value.
  A body-level `@unique` on a Blob is refused.
- Lance 10 is required, with an exact compaction guard for null, empty and
  neighbouring values. A later Lance that turns the guard red is blocked, unless
  the same change fixes the bug or adds a tested skip for that table.
- Payload bytes and other row data get separate budgets of `write_max_bytes`,
  32 MiB by default and at most. The setting can only lower them.
- An update carries the other Blob cells of its row by value. An external cell
  among them becomes managed bytes, or the write is refused when the graph's
  policy denies that reference.
- A later phase read Blobs in batches for rewrites, export, the change-feed
  baseline and change values, and was to tune that against a benchmark.
- Production telemetry on Blob delivery was required: operation, entity kind,
  value class, bytes requested and served, range or full, precondition result
  and time to first byte. It never records payloads, tokens or URI credentials.

## Alternatives

- **Keep returning Lance's file handle.** It exposes the substrate, cannot read
  a historical commit or classify a reference without opening it, and leaves
  range and error rules to each caller.
- **Base64 in JSON only.** It wastes bandwidth and memory and has no ranges.
- **Proxy or sign external objects in the server.** Every reader would use the
  server's credentials and depend on the foreign store.
- **Allow external URIs by scheme.** `s3://` or `file://` alone grants far too
  much.
- **Copy every external object into managed storage.** It defeats the reason for
  references and could make an overwrite unbounded.
- **A content-addressed Blob store for the graph.** A second authority, with its
  own counting, garbage collection and recovery, beside what Lance already does.
- **Placement thresholds in the schema.** They would be stored and need
  migration, for tuning nobody had shown to be needed.
- **Compact Blob tables and document the empty-value bug.** A known corruption
  cannot become an operator's caveat.

## Consequences

- Three changes broke loose compatibility: a query that returned a false null
  now fails to type-check, a body-level Blob `@unique` is refused, and new
  external references need configured bases. Removing the old embedded read
  broke embedded callers at compile time. Rolling back to v0.9 needs default
  deny applied first.
- The ETag follows the table version, so a write to another row changes it
  (#1467).
- Blob values stay out of query results (#1466).
- A keyed write cannot keep an external reference as stored, because Lance's
  keyed write takes no write parameters. Whether an update keeps a reference
  then depends on the mutation's shape (#1274).
- There is no lease for a live reader. Deleting a branch or running cleanup
  while a read must finish requires stopping readers first.
- A historical read across a property rename is refused.

### Not built

- A benchmark of Blob reads and export, waiting for a harness that can drive
  them.
- Production delivery telemetry.
- Managed values over 32 MiB. They need a single-row write outside Lance's keyed
  write, and their own RFC.
- Atomic writes over 32 MiB, until a workload needs them (#472).

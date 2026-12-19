# ADR: Schema contract in the manifest

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-30, as an RFC
- **Outcome:** accepted and shipped. The offline conversion it added for older
  graphs was retired later by the Internal format registry decision.

## Context

Schema apply published its table changes first and then replaced three schema
files at the graph root. A crash between the two steps left a published graph
whose schema was not installed. Every open, refresh and write then had to
decide whether leftover files belonged to a finished apply or an unfinished
one.

A marker branch announced that an apply was running. The gate behind it worked
inside one process only, so it could not stop another process from deciding
differently about the same files.

The graph already had one compare-and-swap: the publication of `__manifest`,
which succeeds only against the version it captured. Moving the schema into
that publication would remove the separate install step.

## Decision

- The accepted schema source, the compiled schema and their identity are one
  `schema_contract` row of `__manifest`. The two texts sit in columns of their
  own, beside the packed record, so most reads can skip them. Each live branch
  has exactly one such row.
- Schema apply and the system-column upgrade replace that row in the same
  publication as their table references and the graph head. Nothing is
  installed afterward, so no other process has anything to finish. The schema
  files and the marker branch go away. The process-local schema gate stays, for
  ordering inside one process.
- A new graph writes the row in its first manifest version.
- An open checks the row: its identity, that the compiled schema parses and
  matches its hash, and that the source compiles to it. A missing, duplicate,
  malformed or mismatching row refuses the open. Serving never falls back to
  schema files.
- A live read uses the schema of the version it resolved. A read of an older
  commit uses today's schema, matched to the old tables by stable identity.
  Keeping old rows does not add a schema history.
- Normal open never converts an older graph. Conversion is an explicit,
  offline `omnigraph upgrade`, run with every process stopped and a backup
  kept. It converts each branch from the version it captured, records digests
  of the exact schema file texts before it starts, deletes the three files only
  after every branch checks out, and activates `main` last.

### Apply and table creation

An apply that adds a type derives the table's path from the schema, so a retry
finds whatever an earlier attempt left there. A retry never deletes that path:
another apply may have registered it after the retry looked.

- An empty original table whose shape matches is reused.
- An empty original table of another shape gets a detached empty replacement,
  published as the table's version 2 on top of the original version 1.
- Anything else is refused.

The manifest publication decides which of two competing applies wins.

## Alternatives

- **Keep the files and drop only the marker.** A crash after publication would
  still leave a schema to install.
- **Keep the identity in the manifest and the text in a separate object.** The
  object must exist before publication and outlive every version that names
  it, which needs its own lookup and cleanup rules.
- **A separate dataset for the schema.** It does not share the manifest's
  compare-and-swap, so it needs a pointer and a second lifetime to manage.
- **Convert a graph by schema identity alone.** Comments and formatting do not
  change the identity, so branches could receive different text while every
  check passed. The conversion pins a digest of the exact text.
- **Delete a leftover table on retry.** It could delete a table that another
  apply had just published.

## Consequences

- The schema text lives in rows that a publication rewrites, so ordinary writes
  carry it too. A write makes fewer storage requests than before, because the
  schema files are gone, but it reads and writes more bytes, and the extra
  grows with the size of the schema.
- The row needed a new storage format, 13. The new binary refused an older
  graph until it was converted, and older binaries refused a converted one.
  Cluster-managed conversion was not supported.
- Schema apply keeps its rule of `main` only, with no other live branch. The
  cross-process authority is the manifest publication, not the local gate.
- No schema history and no historical schema semantics were added. A read of
  an old commit still sees today's names.

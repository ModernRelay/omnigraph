---
rfc: "2026-09-30-schema-contract-in-manifest"
title: "Schema contract in the manifest"
track: maintainer
status: draft
implementation: in-progress
authors:
  - azimafroozeh
created: 2026-09-30
updated: 2026-12-20
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - "Obtain the designated human verification of the measured DST cost golden; no such approval is recorded."
  - "Obtain the designated human review of the required durable-call registry classifications; no such approval is recorded."
---

# RFC: Schema contract in the manifest

The design is built. Two sign-offs are open, listed in `blocked_on`. How it works
today is in [writes](../dev/writes.md), [versioning](../dev/versioning.md) and
[recovery](../dev/recovery.md). The full text before this page was shortened is
in this file's Git history.

## Problem

Schema apply published its table changes first and replaced three schema files
afterward. A crash between the two left a published graph whose schema was not
installed. Every open, refresh and write then had to decide whether leftover
files belonged to a finished apply. A marker branch announced that an apply was
running, but the gate behind it worked inside one process only.

## Decision

- The accepted schema source, the compiled schema and their identity are one
  `schema_contract` row of `__manifest`. Each live branch has exactly one.
- Schema apply replaces that row in the same publication as the table
  references and the graph head. No other process has to finish
  installing the schema after publication.
- A missing, duplicate, malformed or mismatching row refuses the open. Serving
  never falls back to schema files.
- A live read uses the schema of the version it resolved. A read of an older
  commit uses today's schema, matched to the old tables by stable identity.
  Keeping old rows does not add a schema history.
- Open requires the current format. The [Internal format registry](../adr/2026-12-03-internal-format-registry.md)
  retired offline conversion and the system-column upgrade.

### Apply and table creation

An apply that adds a type derives the table's path from the schema, so a retry
finds whatever an earlier attempt left there. A retry never deletes that path:
another apply may have registered it after the retry looked. It reuses an empty
original table whose shape matches, publishes a detached replacement when the
shape differs, and refuses anything else. The manifest publication decides which
of two competing applies wins.

## Cost

The schema text is stored with rows that a publication rewrites, so ordinary
writes carry it too. When this was measured with a 311 KB compiled schema, an
update of one row made 21 storage requests instead of 25, and read and wrote
about 328 KB more. Fewer requests did not mean fewer bytes.

## Rejected

- **Keep the files and drop only the marker.** A crash after publication would
  still leave a schema to install.
- **Keep the identity in the manifest and the text in a separate object.** The
  object must exist before publication and outlive every version that names it,
  which needs its own lookup and cleanup rules.
- **A separate dataset for the schema.** It does not share the manifest's
  compare-and-swap, so it needs a pointer and a second lifetime to manage.
- **Convert a graph by schema identity alone.** Comments and formatting do not
  change the identity, so branches could receive different text while every check
  passed. The conversion pinned a digest of the exact text.
- **Delete a leftover table on retry.** It could delete a table that another
  apply had just published.

## Still open

- A person has to confirm the storage costs recorded in the DST cost golden.
- A person has to confirm how the durable calls are classified in
  `crates/omnigraph/tests/forbidden_apis.rs`.

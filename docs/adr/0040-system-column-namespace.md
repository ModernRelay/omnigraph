# ADR 0040: System column namespace

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-23, as RFC 0040
- **Outcome:** accepted and shipped. The upgrade for older graphs shipped as a
  standalone command, and Internal format registry later removed it together
  with the old spellings. Its cluster form was never built.

## Context

A user property named `id` collided with the identity column the engine adds
to every table (#529). With `@key` the schema failed, claiming the property was
not declared. Without it the table silently carried two `id` columns. Edge
properties named `src` and `dst` failed the same ways.

Reserving the three names fixed the bug but kept them out of reach for good,
and `id` is the usual natural key in tables, REST payloads and CSV files. The
compiler already kept a list of reserved Lance names that needed an audit at
every Lance upgrade. Other systems reserve a prefix instead, and before 1.0 the
change was cheap.

## Decision

- The leading underscore belongs to the system: a single one to Lance
  (`_rowid`), a double one to Omnigraph. New graphs spell the system columns
  `__id`, `__src` and `__dst`, and `id`, `src` and `dst` become ordinary
  property names. Schema admission refuses a property that starts with `_`.
- Queries read system fields as meta-fields: `$p.@id`, `$e.@src`, `$e.@dst`,
  and a bare `@id` in a mutation's predicate. A schema names endpoints as
  `@unique(@src, @dst)`, and `@id` is refused in constraints. A bare name always
  means a declared property, so no query changes meaning. A whole node in a
  result carries its identity under `@id`.
- Every payload names identity by role, the same on every graph. An export line
  carries `id` beside `type` or `edge`, and `data` holds user properties only.
  Only `GET /schema` reports the stored spellings, for tools that read storage
  directly.
- Existing graphs kept their old spellings and stayed readable with no
  migration. A graph's spelling generation is the `system-columns` feature of
  its accepted schema, and only creation or the upgrade sets it. Code finds a
  system column by role through the catalog, never by name. A read of a past
  version takes the spellings from that table image's primary-key marker. A
  graph whose old schema already holds a colliding property is refused.
- The owner upgrades an older graph explicitly. A preflight lists every
  property that blocks it, and the graph must have only `main`. Each table is
  renamed by a Lance rename-only commit, which keeps its files, field ids and
  indexes. The first design used a recovery file, a storage stamp advance and a
  field in the cluster configuration. After detached table commits, the renames
  were staged detached and published with the schema in one manifest commit,
  offline and standalone, and a cluster-managed upgrade was refused.
- `ir_version` ends at 5. A version 5 schema carries a set of feature names
  derived from its declarations, and a binary refuses a name it does not know.
  Versions 2 and 4 keep their meanings and 3 stays refused. This decision minted
  `system-columns` and `edge-keys`, and every later schema feature adds a name,
  not a number. It replaced ADR 0044's highest-version stamping rule and its
  plan for a separate versioning RFC.
- It amended ADR 0028: system columns are spellings over a role, like user
  columns. They still cannot be declared.
- A future engine-owned field is `__name` in storage and `@name` in queries,
  with no new version. Lists of reserved names never return.

## Alternatives

- **Migrate every graph at once.** A flag day that rewrites every store. Old
  graphs were left as they were instead.
- **Stored spellings in payloads.** Every client would read the schema before
  parsing a row, and a user `id` could not round-trip through export and load.
- **Refuse history from before the upgrade.** It breaks change-feed cursors and
  reads of the past for a rename that changed no logical schema.
- **The schema version as the only fence against old binaries.** Version
  0.10.x read it only after its recovery could already write.
- **A function, `id(n)`.** It takes a generic function name, and each future
  field needs a new function. `n.@id` reserves a namespace once.
- **Keep the reservation as the end state.** `id` stays unavailable forever.
- **Let the user's property shadow the system one.** That is SQLite's `rowid`
  trap, and it brings back the silent half of #529.
- **Another counting version, or a separate spelling flag.** Old-spelling
  graphs keep gaining features, so no single number or ad-hoc flag can express
  them.
- **Documentation only.** The friction and the audit stay.

## Consequences

- Two spelling generations were to live on for good, so the engine carried the
  choice per graph.
- The export format changed on every graph at the release. An export from that
  release does not load into an older binary.
- An upgrade cannot be undone in place. Going back means restoring the whole
  root from before it.
- Internal format registry later retired the historical readers and
  converters. Only graphs created at the current format open, every graph
  carries `system-columns`, and `schema upgrade-system-columns` was removed.
- So the cluster-managed upgrade and a check that feed cursors cross an upgrade
  were never built, and are no longer needed.

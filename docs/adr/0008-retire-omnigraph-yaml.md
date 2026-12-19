# ADR 0008: Retire `omnigraph.yaml`

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-11, as RFC 0008
- **Outcome:** accepted and shipped. The final removal landed with ADR 0011.
  This RFC also meant to keep a server that starts from one bare graph address
  with no file. That mode was later removed, and a server starts only from a
  cluster.

## Context

`omnigraph.yaml` was three things under one name: how a server is deployed,
conveniences for the CLI, and one person's identity and credentials. It could
not be committed safely, and it could not be personal either. A file that
arrived with a repository could carry settings that affect credentials.

Clusters had also made most of it redundant. A server started from a cluster did
not read the file at all, so what it said could disagree with what was served.
Two ways to declare graphs, queries and policies had to be maintained, tested
and explained.

## Decision

- Remove the file. Two places remain, each with one owner: the cluster
  configuration, owned by the team, and the personal configuration of ADR 0007.
  Flags and environment variables cover the smallest setups.
- Every key gets a new home or is dropped:
  - Graphs, stored queries and policies go to the cluster configuration.
  - The listen address goes to a flag or an environment variable.
  - The actor, credentials, output preferences and personal defaults go to the
    personal configuration.
  - An alias splits in two. The query text becomes a stored query that the team
    reviews. The short name becomes a personal binding to that stored query.
  - The project name and the query search paths are dropped.
- Retire it in steps, because behavior that shipped is a contract: first a
  warning that names the new home of each key in the file, then a migration
  command that changes nothing without `--write`, then an optional strict mode,
  then removal.
- `init` no longer writes a configuration file into the current directory.

## Alternatives

- **Keep the file for servers with several graphs and no cluster.** They move to
  a minimal cluster on a local directory. That costs some setup once, and there
  is then only one way to declare graphs, one validator and one thing that is
  served.
- **Put aliases in the cluster configuration.** Personal shorthand would then
  need team review.
- **Keep aliases in each directory.** That is the problem this RFC removes.
- **Have `init` write a starter `cluster.yaml` instead.** A generator is a
  second copy of the schema to keep current, and its file is useless until
  edited by hand.
- **Remove the file at once.** Working setups would break with no warning and no
  way to migrate.

## Consequences

- Every working setup has to move its keys before the final removal. The
  migration command proposes both halves of an alias, but it cannot publish
  the stored query itself: that takes a `cluster apply`.
- New users get no generated file. They start from the cluster quick start,
  and people who migrate get a `cluster.yaml` to review from the migration
  command.
- Removal deletes the old configuration code, the second loader for stored
  queries and the server start from the file. A checked-out repository can
  then no longer change how credentials load, because nothing loads from it.
- It replaces part of two earlier RFCs. The project layer of ADR 0007 becomes
  the cluster checkout, and ADR 0002 can no longer treat `omnigraph.yaml` as
  the project file.

# RFC 0008: Retire `omnigraph.yaml`

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. The final removal landed with RFC 0011. This
RFC also meant to keep a server that starts from one bare graph address with no
file. That mode was later removed, and a server starts only from a cluster.

## Problem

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
  configuration, owned by the team, and the personal configuration of RFC 0007.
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

## Rejected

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

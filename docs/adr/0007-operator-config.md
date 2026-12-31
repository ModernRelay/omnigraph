# ADR 0007: Per-operator configuration

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-11, as RFC 0007
- **Outcome:** accepted and shipped. ADR 0059 later replaced its server entries
  and routing with named targets. Operator profiles and credential providers
  then replaced the file format, and dropped the default actor and the plaintext
  credentials file. Both kept the personal file, the ban on secrets in it, and
  the rule on where a token may be sent.

## Context

The only configuration file sat next to a project. It mixed facts about the
system with facts about one person. Each person kept a copy in every working
directory to set their own name. A committed file could not hold that name
without claiming it for every contributor. Adding a server meant inventing an
environment variable, naming it in the file and setting it somewhere else.

## Decision

- Configuration has two owners. The cluster configuration belongs to the team
  and says what the system is. `~/.omnigraph/config.yaml` belongs to one person
  and says who they are, which servers they know and how they like output.
  `OMNIGRAPH_HOME` moves the directory.
- A missing file means no settings. It is not an error.
- A flag wins over an environment variable, which wins over the personal file,
  which wins over the built-in default. Identity never comes from a file that
  arrived with a repository.
- An unknown key in the personal file gives a warning, so a file written by a
  newer CLI still works with an older one. An unknown key in the cluster
  configuration is an error, because it changes what a plan means.
- Credentials are found by server name: first an environment variable derived
  from the name, then a private file that is refused if other users can read it.
  No YAML file holds a secret.
- A token is sent only to the server it belongs to. The match is on where the
  request really goes: scheme, host and port, or the Unix socket, and a path
  under the server's address after `.` and `..` are resolved.
- A file from a repository may refer to a server by name. It may not redefine a
  server the person has defined. Otherwise a hostile repository could point
  `prod` at its own host and collect the token.
- An alias is a binding with no content: a personal name for a server, a graph,
  a stored query's name and default parameters. It never holds query text or the
  path of a query file.
- The CLI replaces these files atomically, never in place.

A later amendment removed the single shared token variable. The CLI had sent it
to every remote address that matched no known server, including addresses the
person did not control (issue #1022).

## Alternatives

- **Search parent directories for the file.** Which file applies would depend on
  how deep the current directory is.
- **Aliases that point at a local query file.** They break in another directory
  and drift away from the team's stored query.
- **Aliases shared by a team.** The stored query's own name is already the
  shared name. A second one would only drift. To get a shorter name, rename the
  query.
- **Replace a whole entry when two files define it.** Earlier code did this and
  silently dropped the entry's other fields.
- **Land all of ADR 0002 at once.** That had been tried and had failed review.

## Consequences

### Left out

- The OS keychain, a command that switches the current graph, and the typed
  graph address of ADR 0002. All three were deferred, so that this part could
  land alone.

# ADR 0011: CLI addressing and configuration

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-14, as RFC 0011
- **Outcome:** accepted and shipped. It replaced ADR 0010. ADR 0059 later
  replaced its `--server`, `--store`, `--cluster` and `--profile` selection with
  named targets. It kept the split between served and direct access and the ban
  on automatic fallback.

## Context

The CLI had four overlapping ways to name a graph, and the system has only three
things to name: a server, a cluster and the storage of one graph. `--target`
could lead to storage or to a server. A plain address was opened directly or
over HTTP depending on its scheme. Those two ways differ in who checks
permissions, so a command could change its authority without saying so.

## Decision

- A graph reached through a server and the same graph's raw storage are two
  different things, and they are named differently. They differ in which
  credentials they need, who decides the actor and how fresh the data is.
- An address is a scope plus `--graph`. A scope names exactly one server,
  cluster or store. The scope and the command together decide whether access is
  served or direct.
- Everyday work goes through a server with a token that can be revoked. Opening
  remote storage is always explicit and needs storage credentials. An ordinary
  user never needs to know the storage address. Local development opens a local
  graph directly.
- Each command declares what it needs: any graph, a server, direct storage, a
  cluster, or nothing. A mismatch is an error that says what is missing.
- Data commands do not run directly against a cluster's storage. They use its
  server. ADR 0059 later allowed this when the graph is named.
- The CLI keeps no current selection between commands. Flags and static
  configuration decide everything.
- If a command needs a graph, several exist and none is named, it fails and
  lists them. It never picks one.
- Queries and schemas are definitions, so they are invoked by name. Parameters
  and data are passed with each call. `query` runs a stored read and `mutate`
  runs a stored write. Query files are for writing a query and for one-off use.
- Personal aliases live under the `alias` command, so an alias can never hide a
  built-in command.
- A graph in a cluster changes its schema only through `cluster apply`, which
  records the change. `schema apply` refuses such a graph.
- A write prints where it is going. A destructive command on anything that is
  not local asks first. With no terminal it fails, unless `--yes` is given.

## Alternatives

- **A flag that switches one graph between served and direct.** It repeats the
  `--target` mistake. They are not two routes to one thing.
- **Guess the access path from the address's scheme.** The choice carries
  authority, so it must be stated.
- **Keep the old `--target`.** One name could mean two kinds of access. ADR 0059
  brought the word back, with the kind declared in every target.
- **A current profile that stays selected.** A destructive command could inherit
  it from an earlier session.
- **Merge a profile with the default scope.** The result could name a server and
  a cluster at once. A profile replaces the scope as a whole.
- **A short syntax such as `@server/graph`.** Flags are easier to discover, and
  profiles already make commands short.
- **Separate flags for a configured name and a literal address.** A value that
  contains `://` is an address, and anything else is a name.
- **An `invoke` command for stored queries.** `query` and `mutate` already say
  which kind is expected.

## Consequences

### Left out

- One scope that joins a server and its cluster, for administrators. It waits
  for real demand.
- Running maintenance in the server. The RFC agreed on the direction and left
  the design to a later RFC. Remote optimize through the serving owner covers
  `optimize` only.

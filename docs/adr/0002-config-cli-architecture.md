# ADR 0002: Config and CLI architecture

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-05-30, as RFC 0002
- **Outcome:** replaced, one part at a time. ADR 0007 took over the personal
  configuration file and credentials, ADR 0008 retired `omnigraph.yaml`, ADR
  0009 unified local and remote execution, and ADR 0011 settled how a command
  names a graph.

## Context

One file, `omnigraph.yaml`, configured both the CLI and the server. Nothing in
it let the CLI name a running server, so people used `curl` or the TypeScript
client.

A graph's address was a single string. The CLI guessed from its scheme whether
it meant storage or a server. A server address does not say which of the
server's graphs is meant, so "graph `production` on server `prod-eu`" could not
be written.

## Proposal

- A file in `~/.omnigraph/` is the main configuration, and it is enough by
  itself. A project's `omnigraph.yaml` is optional. It overrides the personal
  file, and it is also the file a server is deployed from. Both files use one
  schema.
- A named graph entry holds either a storage address, or a server name and a
  graph id. It never holds both. It is resolved once into a typed address, and
  the code does not look at the string again.
- A field is used or refused, never ignored. An entry for a remote graph cannot
  declare policy or stored queries, because the server owns them.
- Secrets never appear in a configuration file. They are found by server name.
- An agent can call only the stored queries that the server's reviewed
  configuration defines. It cannot define a new one.

## Decision

### Why it was replaced

- It was too large to land in one piece. The implementation was one very large
  pull request, PR #139, that mixed moving code with changing behavior. Review
  confirmed ten problems and it was closed. ADR 0007 took the settled decisions
  and landed them in small steps.
- It kept `omnigraph.yaml`. ADR 0008 found that mixing team settings and
  personal settings in one file was itself the cause of the trouble. A file that
  arrives with a repository could change where requests go and which secrets
  they carry.
- It let one graph name mean either storage or a server. ADR 0011 decided that
  these are different things, because they differ in permissions and in who
  checks them. ADR 0059 later returned to one kind of name, with the kind of
  access declared in each entry.

## Alternatives

- **Three separate concepts for cluster, user and context, as Kubernetes has.**
  It is the part of that tool people find hardest to use.
- **Different file names for the client role and the server role.** When the CLI
  opens storage itself, the deployment file is also the local list of graphs.
  Splitting it would need two files for local work.
- **The XDG layout.** It spreads files over three directories. Subdirectories of
  one directory give the same separation.
- **An environment variable name chosen by hand for each server.** Adding a
  server then takes three steps that must agree.
- **Merging two entries with the same name field by field.** Old fields would
  survive without anyone noticing, so the closer entry replaces the whole one.
  ADR 0007 later decided the opposite.
- **Keep relying on a listen address in the committed file.** It changes with
  each deployment, so it belongs in a flag or an environment variable.
- **Changing configuration while the server runs.** Out of scope. A restart
  applied new configuration.

## Consequences

### Kept by the replacements

- One directory per person, `~/.omnigraph/`.
- A command works from any directory, with no project file.
- No secret in any file that could be committed.
- Flags win over environment variables, and those win over files.

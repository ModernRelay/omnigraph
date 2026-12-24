# ADR 0059: Named targets and CLI coherency

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-06, as RFC 0059
- **Outcome:** accepted and shipped. It replaced the ways of choosing a
  destination in earlier RFCs, among them ADR 0007, ADR 0011, ADR 0052 and ADR
  0061. Before the release, Operator profiles and credential providers replaced
  its file format, turned account targets into profiles and dropped the import
  command. The release also required a remote server to be registered.

## Context

The CLI chose its destination through many separate means: `--server`,
`--store`, `--cluster`, `--profile`, `--managed`, `--direct`, addresses as
arguments, defaults, an environment variable, a file in the current folder and
the `storage:` field of `cluster.yaml`. Which of them applied differed by
command. Checks caught several wrong destinations, but there was no single rule.

## Decision

- A target is one complete destination: its kind (direct storage, a server or a
  managed cluster), its address and how to sign in. The kind is always declared.
  A name, a path or a credential never implies another kind.
- Every command chooses the same way: `--target`, then `defaults.target`, then
  an error. A wrong `--target` is an error and never falls through to the
  default.
- The destination is fixed before credentials are read or anything is sent. A
  later change to the configuration, the folder or the sign-in cannot redirect a
  running command.
- `--target` also accepts an address, so a scratch graph needs no registration.
  The spelling alone tells a name from an address, and each form of address
  means exactly one kind of access. The CLI never looks at storage to find out
  what an address is.
- `--config` names source files and never a destination. `storage:` in
  `cluster.yaml` is only checked against the chosen target.
- A command on a graph needs a named graph or a default one. The CLI does not
  pick the only graph it finds.
- A deployment id without explicit source files can only look up or finish that
  deployment. It never starts a new one. `--writers-stopped` states that it is
  safe to proceed and does not select a mode.
- The CLI prints the destination before it changes anything there. `--quiet` was
  removed, because hiding that line was all it did.
- A stored token is tied to its server's address. Another target cannot reuse it
  for a different address, and no token is shared by all servers.
- Records for recovering a managed operation live in the user's Omnigraph
  directory. They are limited in number and never dropped to make room. At the
  limit, new requests are refused and old ones can still be retried.
- One breaking release removed every older way to choose a destination, with no
  compatibility layer.

Two amendments followed:

- **Organization members.** `organization members set` replaces all service
  roles of an existing member. It does not invite anyone, define a role or
  change graph permissions. An email must match exactly one person. The resolved
  request is saved before it is sent, and a retry does not look the email up
  again.
- **Organization at first sign-in.** A new profile uses the person's only
  organization, or asks when there are several. When it cannot ask, it refuses
  and lists them. Before this, it took whichever one the browser had used last.

## Alternatives

- **Keep the older flags and add managed profiles.** Command families would
  still follow different rules, which was the problem.
- **A command that switches the current target.** It adds hidden state. A
  default in the file and a flag for one command are enough.
- **Require `--target` every time.** A default that someone set on purpose is
  safe, and automation can still pass the flag.
- **Require every destination to be registered.** It adds work for one-off
  commands and does not make a written address any clearer.
- **Let one name lead to storage or to a server by its address's scheme.** ADR
  0011 had removed an earlier `--target` for this. Declaring the kind is what
  made the name acceptable again.
- **A period in which old and new formats both work.** Two resolvers at once are
  harder to understand and to test than one break.
- **Merge several configuration files, as Kubernetes does.** A destination could
  then be assembled from parts of different files.
- **New command groups for workspaces, services or deployments.** They make the
  CLI larger and do not improve plan and apply.
- **Role definitions and local grants in the CLI.** The identity provider owns
  service roles, and the applied cluster policy owns graph permissions.

## Consequences

- Older binaries ignore keys they do not know, so they could not refuse a
  converted file. Operators kept a separate home for older binaries, upgraded
  binaries, configuration and scripts together, and kept a backup to roll back.
- Each operator file was converted on purpose. The conversion could suggest a
  default but never chose one, so until someone set `defaults.target`, only
  commands that named a destination worked.
- Before the switch, an operator had to find every folder that held records of
  managed operations, because the CLI looks only in the current folder.
  Unfinished work stayed where it was, or its records were moved after a check.
- Recovery does not depend on the ordinary configuration. With a missing or
  broken operator file, an operator uses a new, empty home and writes the
  storage root as an inline target.
- No graph format or ledger changed. Live discovery of what a target supports,
  a preview of what a caller may do, new recovery flags and access reporting
  were left out of this change.

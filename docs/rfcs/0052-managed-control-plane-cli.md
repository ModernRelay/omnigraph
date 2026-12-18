# RFC 0052: Managed control-plane CLI

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. Identity credentials and applied policy
authorization later replaced its sign-in protocol. RFC 0059 replaced its
`--managed` flag and its folder files with managed targets. Saved plans later
stopped holding a lock on changes.

## Problem

A managed service can plan and apply a customer's cluster configuration. Users
could reach it only with raw HTTP requests. The CLI had commands for clusters
people run themselves, and those have no notion of the service's identity, its
long-running operations or its saved plans.

## Decision

- A person chooses the managed service explicitly. The CLI never infers it from
  the current folder, a storage address or a known server.
- A failure of the service never falls back to direct storage. This covers a
  refusal, a network error and a broken local file alike.
- `apply` runs one exact saved plan. It does not commit files, upload anything,
  plan again or ask for a second approval. The service checks current
  permissions when it runs. A saved plan keeps the service's lock on changes
  until it is applied or abandoned.
- The service decides who the caller is. An actor flag, a token for graph data
  or a token for another server cannot stand in for a managed identity.
- Every submission has an idempotency key, which lets the service recognize a
  retry. The CLI makes one if the caller gives none, prints it, and uses the
  same key for each retry within the command.
- Waiting has a limit. When it ends, the operation continues in the service, and
  the exit code says that the wait ended.
- A person's credentials live only in the operating system's keychain.
  Automation supplies its own token together with the one service address it is
  for.
- Connections use HTTPS, except to the local machine. The CLI does not follow
  redirects, and it limits the time and size of each request.

## Rejected

- **Leave it at raw HTTP.** Every script would have to rebuild the waiting,
  identity storage and retry rules.
- **Pick the service when the current folder has a managed context file.** The
  same command would then use different protocols in different folders.
- **A separate top-level command family for managed clusters.** An earlier
  version had this, and it was removed. It repeated the same cluster ideas and
  workflows.
- **Infer managed mode from a storage address or a server name.** It could send
  a credential to the wrong place.
- **A browser sign-in each time short-lived access ends.** It would interrupt
  long commands.
- **A plaintext file when no keychain is available.** It would weaken the
  storage of a person's secret without saying so. Unattended use has its own
  explicit token.

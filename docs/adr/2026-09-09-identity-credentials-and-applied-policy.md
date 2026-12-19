# ADR: Identity credentials and applied policy authorization

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-09, as an RFC
- **Outcome:** accepted and shipped. ADR 0059 later replaced the way the CLI
  chooses the organization and the cluster. ADR 0003 took over the MCP endpoint
  that this RFC introduced.

## Context

The first signed credential of ADR 0053 listed what its holder was allowed to do. The
cluster's policy said the same thing again, so there were two lists of permissions.
A change to the policy could not give a user an action that the token lacked, and
the token had no way to express a schema change.

Removing the list from the token raised new questions. Who can change a schema or
the cluster's configuration? Can a new policy approve its own installation? How does
a user find out which graphs exist?

## Decision

**Permissions**

- A version 2 signed data credential identifies the caller and the cluster. The
  server refuses version 1 and any signed data credential that lists permissions.
- The applied policy alone decides what the caller can do. A policy change counts
  from the next request, with the same credential. Editing a policy file changes
  nothing until it is applied.
- Every admitted identity can list the id and display name of every graph, including
  a graph that is unavailable. This needs no permit and shows nothing else. The
  detailed list still needs the `graph_list` permission.
- A graph that exists but is unavailable answers "unavailable" to every admitted
  identity. If it answered "not found", the list would name graphs that the routes
  deny.

**Configuration changes**

- Changing the configuration, which includes policies and new graphs, needs a new
  cluster permission, `config_manage`. A schema change needs `schema_apply` on the
  graph's `main`. The older `admin` action on a graph was not given this meaning.
- Only the policy that is already applied can authorize a change. The proposed policy
  never can. Adding a permit and then using it therefore takes two changes.
- The permission is checked again under the cluster lock, for the whole set of
  changes. If one is denied, none is applied.
- The first setup of a new cluster needs explicit authority that is tied to the exact
  initial configuration. A missing policy on an existing cluster never counts as a
  first setup.
- A saved plan or a history entry can show schema details. Holding one is not a
  permission to read them: the reader must be allowed at the time of reading.

**Sign-in**

- People sign in through the identity provider's own device flow. The managed service
  no longer manages login sessions between the CLI and the provider.
- The CLI keeps one session per organization in the operating system's keychain. It
  retries a renewal only within the short time in which the provider accepts the same
  token again. A sign-in problem never causes a graph operation to be sent twice.
- The server can also accept OAuth access tokens from an outside provider (OIDC). The
  operator publishes a small public file with the provider's keys and the admitted
  users. The server reads it again regularly and never asks the provider. Each
  version of the file expires after a few minutes, so if publishing stops, access
  closes.
- An OIDC token must name exactly this server as its audience. The operator admits
  only human subjects. The server refuses tokens that indicate delegation or
  impersonation. If `sub_profile` is present, it must be `user`. The server ignores
  roles and permissions in the token.

## Alternatives

- **Keep the list of permissions in the credential.** It allows a narrower credential,
  but it keeps two lists and excludes schema changes.
- **Ignore the list in older credentials.** A restricted credential would silently
  become an unrestricted one.
- **Accept the old and the new credential side by side.** This was the first plan. It
  was dropped when the maintainer decided to remove compatibility interfaces.
- **Hide graphs that the caller cannot use.** A user could not tell "does not exist"
  from "no access". A later amendment did hide them, because the routes answered "not
  found" for some graphs that were listed. It was reversed, and the routes were
  changed instead.
- **Let the proposed policy authorize its own installation.** A caller could grant
  itself the permission it needs.
- **Let each caller of the library check the policy itself.** The rules would be
  written several times and would drift apart.

## Consequences

- Existing clusters had to install a reviewed management policy and its members
  before the new checks went live. No permission was carried over from the
  lists in old credentials.
- Version 1 credentials, their saved copies and old sign-in sessions stop
  working, with no automatic replacement: people ask for a new credential and
  sign in again. Going back means stopping version 2 issuance, letting issued
  credentials expire and removing policy settings the older binary cannot read.
- An older binary refuses a policy that uses `config_manage` rather than grant
  it. Programs that match on the public policy enums must handle the new
  cluster permission.
- The authorized apply cannot recover a cluster. It refuses while recovery
  records remain, and someone with direct storage access must clear them first.
- Machine and delegated OAuth tokens were left disabled. One compromised
  outside provider reaches every server that trusts it, while a native signing
  key serves one cluster.

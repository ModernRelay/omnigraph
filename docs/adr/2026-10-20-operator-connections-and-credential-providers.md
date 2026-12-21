# ADR: Operator profiles and credential providers

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-10-20, as an RFC
- **Outcome:** accepted and shipped. It replaced the configuration file format
  of ADR 0059, which had itself replaced those of ADR 0007 and ADR 0011. Later
  pull requests added a sign-in method for unattended workloads (PR #1154),
  inline S3 addresses for some direct commands (PR #1189), and readers that
  ignore fields they do not know (PR #1664).

## Context

One person can belong to several organizations, hold several identities in one
of them, run automation and use servers of their own. Work on an account, such
as listing clusters, has no cluster to point at. ADR 0059 put accounts and
resources in one list of targets, and sign-ins were kept per organization, so
two people's sessions in one organization were not independent. A credential
found by fallback, or a destination taken from the latest sign-in, can send a
token to the wrong place.

## Decision

- The personal file has two main sections. A profile is a managed service, an
  organization and one identity. A target is one resource. A managed target
  names its profile and fixes the exact cluster.
- Each profile and each standalone server target has exactly one way to
  authenticate. A second identity is a second profile or target.
- Account commands choose a profile and resource commands choose a target. The
  two flags cannot be combined, and neither default implies the other.
- The way to authenticate is written down: the managed sign-in, a token from
  secure storage, an environment variable or a file, a helper program, or
  explicitly none. If that one fails, the command fails. It never tries another
  source or profile, and it never starts an interactive sign-in by itself.
- These settings say how to get a credential. They never grant a permission.
- The file holds no secrets. If the system has no secure storage, sign-in fails
  and does not write a plaintext file.
- The whole file is checked strictly, without network access. One file is used.
  Files are not merged, included or found in parent directories.
- For graph data, the managed sign-in is exchanged for a credential that is
  bound to one cluster. The sign-in credential itself never goes to a graph
  server.
- A managed target's address comes from the service when the target is added,
  and stays fixed. Changing it is an explicit command, which refuses if the
  cluster was created again. Requests do not follow redirects.
- A credential belongs to one address including its path, not to a whole host.
- Names are local labels. The rename commands keep the credentials with the
  entry. Renaming it by hand does not.
- Records of unfinished operations are separate from the configuration. Removing
  a target never removes them.
- Proxy settings in the environment are ignored unless an entry asks for them.
- There is no importer and no compatibility with the earlier formats.

## Alternatives

- **Accounts as a kind of target.** It keeps one flag, and it mixes organization
  settings into the list of resources and repeats them for every cluster.
- **One active account for everything.** It fails with several organizations,
  automation and commands that run at the same time.
- **Several named identities inside one entry, with a default.** An earlier
  version had this. Repeating a server's address in two targets is simpler than
  another layer of names.
- **Separate lists of services, accounts, environments and transports that refer
  to each other.** Nothing needed that reuse.
- **Choose a destination from the project folder, or try credentials in turn.**
  Other tools do this. Here, a command can reach storage or a server, so the
  choice has to be explainable and fixed.
- **A target kind for clusters in a customer's own cloud.** Where a cluster runs
  is not a way to access it.
- **Ask the service for the address on every request.** It makes offline use
  harder and lets the destination move.
- **A list of addresses with automatic failover.** Reaching another address does
  not prove that it is the same safe writer.
- **An option to skip certificate checks.** A private certificate authority can
  be configured instead.
- **A target for the built-in catalogue.** The catalogue is a read-only view, so
  it got its own local command.

## Consequences

### Left out

- Registered direct targets in cloud storage, Unix sockets, client certificates,
  tunnels and private routes to clusters in a customer's cloud. Each needs its
  own design and tests, and an unsupported setting is refused.

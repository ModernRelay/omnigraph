# ADR: Remote load checks

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-12-14, as an RFC
- **Outcome:** accepted and shipped.

## Context

`omnigraph load --check` validates a batch without writing it. Over HTTP, the check was
a flag on the ordinary load request. A server that was older than the flag ignored it
and ran the load. An operator who checked a small sample as an overwrite lost the
stored rows, and the server answered 200. Client and server used the same HTTP contract
version, so nothing stopped the request.

## Decision

- Each load format has a route that can only validate: `POST /load/check` for JSON and
  `POST /load/ndjson/check` for NDJSON. The route itself means "check", whatever the old
  flag says.
- A check runs the code of the load route, with the same permissions, limits and
  validation. If the load would create a branch, the check needs the permission to create
  it.
- A check stores no rows, creates no branch and publishes no commit. A crash or a lost
  answer cannot turn it into a write. A successful check says `checked` and names no
  commit.
- The CLI sends a remote check only to a check route. If that route refuses, times out or
  gives a contradictory answer, the CLI never tries a load route instead. An older server
  does not have the route, so it refuses.
- The load routes keep the old flag for clients that already use it. The HTTP contract
  version does not change.
- Direct loads and MCP do not need this. They select the check inside one process.

The protection is in the client. An older CLI with an older server still has the problem.

This is the same shape as the separate routes for conditional writes in the RFC HTTP API
conventions: a server that does not know the safer request must refuse it.

## Alternatives

- **Ask the server for its version first.** That does not show which server behind a proxy
  will receive the upload.
- **Make new servers refuse fields they do not know.** That changes nothing on the servers
  that are already running.
- **A new HTTP contract version.** It would shut older servers out of every operation, and
  clients that never use the check would have to upgrade together with their servers.

## Consequences

- Servers are upgraded first. Proxies must let both check paths through
  without rewriting them.
- Until its server has the route, a new CLI cannot check a batch remotely: the
  server refuses. This also holds during a rolling upgrade and after a server
  is rolled back.
- Each load format needs a check route of its own. The cost stays with
  validation, and the encodings and their limits do not change.
- The change adds no storage operation, no recovery state and no Lance
  dependency.

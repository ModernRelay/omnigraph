# ADR: HTTP contract admission

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-30, as an RFC
- **Outcome:** accepted and shipped.

## Context

The CLI, the server and other clients can come from different builds and disagree
about the shape of requests and answers. The package version does not say which
shape a build speaks. Nothing refused a mismatch before a graph was touched.

## Decision

- There is one HTTP contract, named by one value in the `Omnigraph-Http-Api` header.
  The value is separate from the package version and from the storage format.
- A request to a graph or to the graph list must carry the header exactly once,
  with exactly that value. The server checks the caller's credentials first and the
  header next, before it finds the graph or reads the body. A wrong or missing
  value is a 400 with its own error code.
- Every ordinary response carries the header, errors and streams included. The
  public health, readiness and API description routes return it but do not ask for
  it. MCP and OAuth keep their own protocols.
- Before each data request the CLI asks the server's public health route for the
  header, without credentials and with a short time limit. If that fails, the CLI
  sends no data request and says so.
- The CLI checks the header on the response before it reads the body. If it is wrong
  at that point, the effects of the request are unknown. They are not "none".
- The CLI follows no redirects and adds no automatic retries.
- A configured server URL names the root of the service. The CLI never guesses a
  root by cutting a path, because the path may belong to a proxy.
- The header identifies a protocol. It grants no access.

The cost is one extra round trip for each data request. Clients and servers must be
upgraded together.

## Alternatives

- **Work out the contract from the package version.** The version does not say which
  contract a build speaks.
- **Support older clients, or negotiate a version.** One contract that everyone
  upgrades to needs no adapters, aliases or support matrix.
- **Check only from the client.** The server can change after the check, and a proxy
  can drop the header. The server's own check is still needed.
- **Remember the answer between requests.** The server behind the address can change
  from one request to the next.

## Consequences

- Proxies must keep the header in both directions. They must also let
  `HEAD /healthz` through without credentials, even when the data routes use
  Basic authentication.
- A configured server URL that names a graph must be replaced with the
  service root. The graph is then named with `--graph`, a profile's
  `default_graph` or an alias's `graph`.
- The header names the contract a build speaks. It does not show that the
  server has any other part of the server runtime work.
- The check adds no fallback and no protection against a write that runs
  twice. Exact receipts, and writes that survive a lost connection, were left
  to Server runtime and online deployment.
- The header itself converts no stored state.

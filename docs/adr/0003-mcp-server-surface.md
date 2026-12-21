# ADR 0003: MCP server surface

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-01, as RFC 0003
- **Outcome:** accepted and shipped. The server's `/mcp` endpoint replaced the
  separate npm package, which was retired.

## Context

MCP, the Model Context Protocol, is how AI agents call tools on a server.
Omnigraph had two implementations, and they drifted apart:

- An npm package ran as a local process next to the agent. It had many tools,
  writes included. Claude on the web cannot use a local process.
- The server had an endpoint with three read tools. It offered no schema and no
  free-form query, so a model could not answer a new question. It existed only
  with OIDC sign-in, so a server with static tokens had no MCP at all.

Sign-in had two faults. The server named an address for its sign-in information
but did not serve it, so every deployment needed a proxy rule. And a refused
token looked the same as a missing one, so a client could not know that it should
get a new token.

## Decision

- The server is the only MCP implementation. It has one endpoint, `POST /mcp`.
  A tool that works on a graph takes a `graph` argument.
- Each tool calls the handler of its HTTP route, with the same actor and the same
  policy action. The MCP layer has no permission rules of its own.
- Every tool is listed, and no setting hides one. A listed tool is not a
  permission. To limit an agent, give its credential less in the policy.
- `/mcp` is served whenever the server can check a credential: static tokens,
  signed data tokens or OIDC. Without any of these it is not served.
- The protocol is handled by the official Rust SDK, with no sessions. Every
  request carries its own credential.
- Every graph operation has a tool, except those that stream bytes: Blob content,
  `export` and the change-feed baseline. Schema changes, deployment and cluster
  configuration are never tools. They belong to the operator.
- `query` takes query source or the name of a stored read, and refuses anything
  that writes. `mutate` takes mutation source or the name of a stored mutation.
- A result is the route's JSON body, apart from a few named cases. When the route
  refuses, the tool's answer carries the route's status and error.
- The server never repeats a write. When its wait ends first, the write continues
  and the answer says that the outcome is unknown. The caller must look at the
  graph before it tries again. The wait is shorter than the default timeout of the
  MCP TypeScript SDK, so that the server's answer normally arrives.
- `mutate` can require that a named commit is still the newest one. An empty or
  malformed value is refused. It never becomes a write without the condition.
- Writes share one limit on concurrent calls with reads, so heavy reading can
  refuse a write. This was accepted because the refusal is explicit and the call
  can be retried.
- Every 401, on every route, carries a `WWW-Authenticate` header. It says
  `invalid_token` when a token was sent and refused.
- A valid token whose user is not admitted gets 403 without that header. Signing in
  again gives a token for the same user, so the header would send the client into
  a sign-in loop.
- With OIDC, the server serves its sign-in information at the exact address that
  the header names.
- Without OIDC, a request with a browser `Origin` header is refused. The server
  checks this itself, because the SDK reads an empty list of allowed origins as
  "allow all".
- The reference files of the `omnigraph` agent skill are built into the server and
  served as MCP resources, so they match the server's version.

## Alternatives

- **Keep the npm package as a local proxy to the server.** It is a second package
  to release, and it adds nothing that the server lacks. If a client needs a local
  process, that bridge belongs in the Rust CLI.
- **One endpoint per graph.** With one endpoint, a client finds graphs without new
  configuration, and OAuth has one resource per server.
- **One tool per stored query.** The policy could not allow a single stored query,
  so every caller would see all of them. Deferred until it can.
- **Startup switches for free-form reads and for writes.** These shipped first and
  were then removed. They limited MCP only, while the same credential could do the
  same work over HTTP. They also hid tools that the caller was allowed to use.
- **A tool list filtered by the caller's policy.** Being able to see a tool is not
  permission to use it, so the list is not the place to enforce policy.
- **A separate `read` tool for query source.** It was folded into `query`, so that
  there is one tool per effect and the arguments mean the same as in `mutate` and
  in the CLI.
- **A pair of plain HTTP routes to list and call tools,** as RFC 0041 sketched.
  That is not the MCP protocol.
- **Leave the schema out of MCP,** as RFC 0041 planned. Policy already decides who
  can read the schema.
- **Our own JSON-RPC layer.** The SDK already handles message framing, negotiation
  and cancellation.

## Consequences

### Left out

- A policy permission for one stored query, and the tool per stored query that
  would depend on it.
- A separate concurrency limit for MCP writes.

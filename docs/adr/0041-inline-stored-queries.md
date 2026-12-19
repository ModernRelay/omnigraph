# ADR 0041: Inline and stored queries

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-05-28, as RFC 0041
- **Outcome:** accepted; the renamed inline routes and stored queries checked at
  load shipped, with one `invoke_query` permission for the whole graph. The
  request and response envelope was not adopted, and a permission for one
  stored query was not built.

## Context

The server took queries at `POST /read` and `POST /change`. A write answered
with two counts only: no commit, no audit id and no snapshot, so an agent had
nothing to cite and a person could not repeat a read.

Policy gated `read` and `change` as a whole. A token could run any query of a
kind or none, with no way to say "this agent may run `find_user` and nothing
else". Agents also had no tool list, and SDKs no stable contract per operation.

## Decision

- `/read` became `/query` and `/change` became `/mutate`, and the CLI takes
  query text with `-e`. The old URLs kept working for a while, marked
  deprecated in OpenAPI, by a `Deprecation` header and by a `Link` to the new
  route.
- There are two paths into one engine. An inline query arrives in the request,
  is parsed on each call, is gated by `read` or `change`, and is not listed. A
  stored query is a `.gq` declaration that the server parses and type-checks
  against the live schema when it loads the graph. An invalid registry takes
  that graph out of service. `GET /queries` lists stored queries, and
  `POST /queries/{name}` runs one.
- A stored query carries `@description` and `@instruction` in its source.
  Whether the catalog lists it, and under which tool name, belongs to the
  catalog entry. Neither is an authorization.
- A new policy action, `invoke_query`, opens the stored surface. As shipped it
  covers the whole graph, and the query still passes the ordinary `read` or
  `change` check for what it does. A caller without `invoke_query` gets the
  same 404 for a denied query as for an unknown one, so names cannot be probed.
- The CLI runs a stored query by name, `omnigraph query <name>` or `omnigraph
  mutate <name>`, with no separate verb for it.
- The path from exploring to production keeps one source: try a query inline,
  write it to a `.gq` file, allow `invoke_query`, deploy with a restart, then
  deny inline queries to agents.

### Not adopted

- Request fields: an idempotency key, a precondition on the branch head, a
  deadline, a trace id, `expect`, `dry_run` and `fields`.
- A response wrapper with `result`, `audit_id`, `snapshot_id`, `commit_id`,
  `stats` and `warnings`. Clients use the typed read and change outputs.
- Deferred with no plan: per-query rate limits, a separate permission to read
  the schema, an `omnigraph call` verb and cache warming. Reloading the
  registry without a restart and managing it from a dashboard were out of
  scope.

## Alternatives

- **Per-environment override files.** A third file drifts. Documentation lives
  in `.gq`, catalog listing in the deployed configuration and authorization in
  policy.
- **A compiled query bundle.** `.gq` files are already declarative. Reviewers
  read the source, not compiled output.
- **Stored queries only.** Exploration and personal graphs need inline queries.
- **Query metadata in YAML beside the source.** Two files per query are harder
  to review and drift apart.

## Consequences

- A broken stored query fails when the server loads it, not when it is called.
- Because a stored query also needs `read` or `change`, denying those to an
  agent also closes its stored queries. The last step of the path above cannot
  be expressed yet.
- Later decisions changed the edges. The old URLs were removed. Server runtime
  and online deployment let a deployment change stored queries with no restart.
  ADR 0003 took the MCP surface. A conditional write on a named graph commit,
  and the commit id on reads and writes, arrived in other forms.
- The cluster's query registry has no listing flag or tool name, so every
  stored query is listed under its own name.

### Left out

- A permission for one stored query, a policy that allows stored queries while
  denying inline ones, and per-query catalog listing
  (#1748).
- A safe retry for a write whose answer was lost (#513).

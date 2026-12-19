# ADR 0005: Server boot from cluster state

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-10, as RFC 0005
- **Outcome:** accepted and shipped. Four later decisions changed it: ADR 0006,
  ADR 0008, Server runtime and online deployment, and Server state transitions
  and recovery.

## Context

`cluster apply` could plan and apply a whole deployment: graphs, schemas, stored
queries and policies. But the server still started from `omnigraph.yaml`, a file
kept by hand. An applied change showed in `cluster status`, while clients
reached a server that ignored it. "Applied" did not mean "serving".

One fact the server needed was missing from the cluster's state. Which scopes a
policy applied to (`applies_to`) was only in `cluster.yaml`. Reading it from
there would have made the server read the state and the configuration together.

## Decision

- `omnigraph-server --cluster <dir>` starts the server from the cluster. It
  cannot be combined with a graph URI, `--target` or `--config`: that is a
  startup error, not an order of precedence. In this mode the server does not
  read `omnigraph.yaml` at all.
- The bind address and the bearer tokens stay process settings, from flags and
  the environment. They differ from host to host and are not cluster facts.
- A cluster server always routes by graph, `/graphs/{graph_id}/…`, even when
  it serves one graph.
- The server serves the applied revision, not the desired configuration: the
  graphs the state ledger names, and the stored queries and policies at the
  digests it records, read from the content-addressed catalog. A change to
  `cluster.yaml` that is not applied is not served. `cluster.yaml` is read only
  to check that the directory is a cluster.
- `cluster apply` records each policy's bindings in the applied revision, as
  `cluster` or `graph.<id>`. A policy entry without them refuses boot. Stored
  queries need nothing more, because their address names the graph.
- One policy bundle binds one scope. A second bundle on the same scope refuses
  boot.
- Boot reads the state once and takes no lock. A newer applied state is picked
  up by a restart.
- A failure of the whole cluster refuses boot: missing or unreadable state, a
  query or policy whose stored content is missing or does not match its digest,
  a policy without bindings, or recovery records that cannot be read or tied to
  a graph.
- A failure of one graph quarantines that graph, logged at startup, and the
  other graphs serve. This covers a root that does not open, a stored query that
  fails type checking, an embedding provider that does not resolve, and a
  recovery record for that graph. `--require-all-graphs` makes each of these a
  boot error. When every applied graph fails, boot fails.
- An applied revision with no graphs serves an empty registry, when the ledger
  shows a real apply. An empty desired configuration is not enough. The server
  creates no graph of its own. This was added before implementation.
- The cluster's query registry has no `expose` flag, because which stored
  queries a caller sees was to be a policy decision. Until then, a cluster
  server listed every stored query. Running one still needed `invoke_query`.
- The server reads the state through a read-only API of the cluster crate, so
  the state format has one parser. That crate stays free of HTTP.

## Alternatives

- **Read both files, with one taking precedence.** Each fact would have two
  readers, and a deployment could serve a mix of both without anyone seeing it.
- **Serve the desired configuration.** What is served and what the ledger
  records could then disagree.
- **Read policy bindings from `cluster.yaml` at boot.** That is the combined
  read of state and configuration that the switch exists to prevent.
- **Refuse boot when any graph fails.** One bad graph would stop a healthy
  cluster again and again. It stays available as the strict mode.
- **A reader of the state format inside the server.** Two parsers of one format
  drift apart.
- **Reload a newer applied state while running.** It needs its own design for
  draining and cutover.

## Consequences

- A ledger written before the bindings were recorded needed one more
  `cluster apply` before a cluster server could start from it.
- Every stored query is listed by a cluster server. A permission for one stored
  query, which would end that, was not built (#1748).
  ADR 0003 left it out too.
- Graph roots were derived from the graph ID, `<dir>/graphs/<id>.omni`.

### Changed later

- ADR 0006 let `--cluster` name an object-storage root, not only a local
  directory.
- ADR 0008 removed server boot from `omnigraph.yaml`. The cluster became the
  only boot source, so the exclusive switch, the migration steps and the
  rollback to `omnigraph.yaml` no longer apply.
- Server runtime and online deployment made activation online and boot take
  cluster admission, and removed `cluster import` and `cluster refresh`.
- Server state transitions and recovery recorded each graph's root in the
  ledger. The derived root holds only for the earlier ledger.

### Left out

- Applied digests and the revision in `GET /graphs`, until a client needs them.
- New management endpoints.

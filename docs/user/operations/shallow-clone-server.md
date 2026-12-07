# Serve a graph shallow clone

`omnigraph-server --base URI` starts the server on an empty storage root that
reads another cluster root as its base:

```bash
OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-alice":"secret"}' \
  omnigraph-server --cluster file:///srv/omnigraph/run-1 \
    --base file:///srv/omnigraph/company-brain --bind 127.0.0.1:8080
```

The server serves the cluster the base holds: its graphs, policies and stored
queries. Every write lands under `--cluster`, the server's own lock and ledger
stamp included, and the base is never written. Both roots are `file://` or both
`s3://`, and neither contains the other. Removing the clone is stopping the
server and deleting its root.

The `omnigraph` CLI opens one graph the same way with its own `--base`; see the
[CLI reference](../cli/reference.md).

## What stays with the caller

Nothing enforces the first two:

- The base is a cluster at rest: applied, its server stopped, no deployment
  outstanding. Nothing serves it or applies to it while a clone of it exists.
- The server is the only process on its clone root.
- Every start of that root passes the same `--base`. A root that was served
  this way is refused without one, before any lock is taken.

## What a server on a clone root refuses

- `cluster plan` and `cluster apply` through it, with `409 conflict`: a clone
  root serves the cluster its base holds. `cluster status` still answers.
- `--base` beside `--bootstrap-handoff`, `--data-token-trust` or
  `--oidc-identity-trust`. Callers authenticate by static bearer tokens, or
  the server runs `--unauthenticated`.
- A `--cluster` that is a config directory: beside `--base` it is a URI.
- A base that is itself a clone root, roots of two kinds, and roots that
  contain each other.

## Status

The option comes from the draft
[graph shallow clone RFC](../../rfcs/2026-11-10-graph-shallow-clone.md). It has
no test on S3 yet and carries no stability promise until that RFC is accepted.

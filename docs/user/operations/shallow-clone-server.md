# Serve a graph shallow clone

A server can read an existing cluster’s graphs, policies and stored queries
while writing changes to a separate clone root. This feature is experimental.

Start from an applied cluster. Stop its server and check that it has no
outstanding deployment. Keep the base unchanged for the lifetime of every clone. Choose
an empty root for the new clone with the same storage type as the base
(`file://` or `s3://`). Neither root may contain the other.

```bash
OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-alice":"secret"}' \
  omnigraph-server --cluster file:///srv/omnigraph/run-1 \
    --base file:///srv/omnigraph/company-brain --bind 127.0.0.1:8080
```

The server writes only under `--cluster`, including its own lock. To discard
the clone, stop its server and delete the clone root.

The `omnigraph` CLI opens one graph the same way with its own `--base`; see the
[CLI reference](../cli/reference.md).

## What stays with the caller

Keep the base offline while any clone exists, and give each clone root to
one server process. Prevent other processes from writing to either root.
On every restart, pass the original `--base` URI. Starting the clone
without `--base` fails before the server takes a lock.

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

The served clone workflow has been tested on local storage. S3 support is
unverified. [Graph shallow clone RFC](../../rfcs/2026-11-10-graph-shallow-clone.md)

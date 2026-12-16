# Remote load checks

**Decides:** each HTTP load format has a route that can only validate, and the CLI sends a remote `load --check` to that route alone, so a server that does not know the check cannot run it as a load.
**Contract:** keeps E2, E4, E5, E6, E7, write:8
**Code:** `crates/omnigraph-server/src/handlers.rs`, `crates/omnigraph-server/src/ingress.rs`, `crates/omnigraph-api-types/src/operations.rs`, `crates/omnigraph-cli/src/commands/transfer/args.rs`

## Context

A load check was a `check` field on the load routes. A server older than the
field ignored it and ran the request as a load: a checked sample sent with
`overwrite` replaced the stored rows and answered 200, and the client saw
the fault only afterward, as a missing report field. Client and server spoke
the same HTTP contract version, so nothing refused the request before it
ran. An operator checks a small sample exactly when the graph behind it is
large.

## Decision

- Under `/graphs/{graph_id}`, `POST /load/check` validates JSON and
  `POST /load/ndjson/check` validates NDJSON. Each accepts the input of its
  load route.
- The path selects validation. A check route validates even when the legacy
  `check` field is absent or false.
- A check route runs the load handler with the same authorization, body
  limits, deadlines and validation. A check on a missing branch with a base
  needs the permission to create that branch.
- A check stages no record, creates no branch and moves no head. A crash or
  a lost reply cannot turn it into a publication.
- A successful check answers `status: checked` with no commit.
- The CLI sends a remote check only to a check route. A refusal, a timeout
  or a contradictory reply is never retried on a publishing route, so a
  server without the route refuses the check.
- The load routes keep the legacy `check` field for existing clients.
- Direct loads and MCP select the engine's check option in process.

## Rejected

- **Check the server's release at discovery:** it cannot say which backend
  receives the upload.
- **Refuse unknown fields in new servers:** it changes nothing on a server
  already deployed.
- **A new HTTP contract version:** it shuts older servers out of every
  operation and forces a coordinated upgrade on unrelated clients.

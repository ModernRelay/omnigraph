---
rfc: "2026-12-14-remote-load-checks"
title: "Remote load checks"
track: maintainer
status: draft
implementation: in-progress
authors:
  - Codex
created: 2026-12-14
updated: 2026-12-14
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Remote load checks

## Summary

Give each HTTP load format a route that can only validate. The CLI sends a
remote `load --check` only to the NDJSON check route. A server that cannot
recognize the check must be unable to execute the request as a load.

Contract: keeps E2, E4, E5, E6, E7 and write:8 in
[the contract](../dev/contract.md). This closes a violation at the HTTP
boundary. The engine already implements the promised check.

## Motivation

A 0.18.1 CLI sent a sample overwrite with `check=true` to a 0.17.1 server.
Both spoke HTTP contract `0.14`. The server ignored the unknown parameter,
replaced the two existing rows with the sample row and returned 200. Only
then did the CLI detect a missing report field. JSON loads have the same
failure mode. An operator can reasonably try a small sample against a much
larger graph before importing a full dataset.

## User and operational behavior

Keep the CLI syntax. Under `/graphs/{graph_id}`, use `POST /load/check`
for JSON and `POST /load/ndjson/check` for NDJSON. Each accepts the same
input as its load route. The path requires validation even when the
legacy `check` field is omitted or false. A successful check reports
`status: checked`, no commit and no branch creation. A refusal, timeout
or contradictory reply never prompts a retry on a publishing route.

## Design and invariants

Keep both paths on the existing load handlers with the same authorization,
body limits, deadlines and validation rules. The route selects the engine's
check option before execution. A check on a missing branch with a base
still needs permission to create that branch. No check can stage records,
create a branch or advance the head. A crash or lost reply cannot turn
validation into publication.

This follows the separate routes for graph-commit preconditions in the
accepted [HTTP API conventions](2026-10-19-http-api-conventions.md).
It preserves [invariants](../dev/invariants.md) 2, 3, 4, 10, 11 and 13.
There is no new storage operation, Lance dependency or recovery state.
Direct loads and MCP keep their existing in-process selection of the
engine option.

## Compatibility and rollout

1. Deploy servers and allow both paths through proxies without rewriting
   them. Keep the existing load routes and their 0.18 check behavior so
   existing clients still work. HTTP contract `0.14` is unchanged.
2. Upgrade clients. They send a check only to a check route, including
   during a rolling upgrade or after a server rollback. A server without
   the route, including 0.18.0 and 0.18.1, will refuse that request. A
   client rollback reintroduces the original risk with older servers.

## Alternatives

Checking the release at discovery cannot guarantee which backend receives
the upload. Rejecting unknown fields in new builds cannot change an old
server. A new HTTP contract version could exclude older servers from all
operations at the cost of a coordinated migration for unrelated clients.
Two explicit paths isolate the compatibility cost to validation and keep
the two existing encodings and transport budgets.

## Evidence and tests

The CLI transport test caught the original write path and now checks for
exactly one POST on route refusal. It also rejects contradictory success
reports. The server tests cover overwrites, missing branches, a false flag,
legacy checks, ordinary writes, policy enforcement and OpenAPI.

On disposable graphs the patched CLI received a 404 from 0.17.1, 0.18.0
and 0.18.1. Each retained its head and rows. The patched server returned
`checked` for both the patched CLI and the 0.18.1 CLI. Each check route
also kept the same head and rows with the flag absent, false and true.

## Decision log

- 2026-12-14 — Proposed dedicated routes after reproducing a published
  overwrite from a remote check.

# ADR 0009: Unified embedded and remote access paths

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-12, as RFC 0009
- **Outcome:** accepted and shipped. ADR 0011 replaced its rules for how a
  command is addressed and which commands need a server or direct storage.

## Context

The CLI can open a graph's storage itself (embedded) or call a server (remote).
Both ways reach the same engine functions, so the graph behaves the same. The
code around those calls did not have to agree. Each command had its own branch
for the two cases. The result of a load, for example, was built in three places:
in the server, in the CLI's remote branch and in its embedded branch. Only
discipline kept them equal, and almost no test compared them.

Which commands need a server and which need storage was also an accident of the
code. A wrong address failed with whatever error came out first.

## Decision

- Write the test first. A parity test runs each command with both an embedded
  and a remote form once against a local graph and once against a server, with
  the same data and the same policy. It compares the JSON output and the exit
  codes. It existed before the refactor, so the refactor could not change
  behavior unseen.
- The request and response types live in one shared crate, with the one mapping
  from an engine result to a response. The server and the CLI both use it. The
  crate holds plain data types and knows nothing about the HTTP framework. The
  engine does not depend on it.
- Each command is written once, against one client with two implementations.
  They differ only when they are created: an embedded client states its own
  actor, and a server works out the actor from the token. No command branches on
  this.
- Each command declares where it can run. A wrong address gives one deliberate
  error.
- The CLI's `--json` output is a contract. Changing it is a decision that goes
  in the release notes.
- Commands use the current HTTP routes, not deprecated ones. The deprecated
  routes were first kept as aliases and were removed later.

## Alternatives

- **Send embedded use through a local server process.** It would give the same
  parity, and it would lose the ability to use a graph and run tests with no
  server.
- **Generate the CLI's Rust client from the OpenAPI document.** The types would
  pass through a format that loses detail, when Rust code can share them
  directly. Generation stays for clients in other languages.
- **Use one trust model for both ways.** Someone with storage credentials states
  their own actor, and a server never lets a client do that. The difference is
  intended.

## Consequences

### Left out

- Maintenance through the server. This RFC made the existing limit explicit and
  did not change it.

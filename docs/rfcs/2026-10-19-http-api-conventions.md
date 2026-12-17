# RFC: HTTP API conventions

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped in PR #1131, PR #1132 and PR #1133.

## Problem

The HTTP API grew one route at a time, and each route chose its own style. Operation
names had six forms. The same actor was called `actor` in one answer and `actor_id` in
nine others. Two switches did the work of one choice. Only one list stated its maximum
in its schema. Every client and client library paid for each extra form, and nothing
stopped the next route from adding one more.

## Decision

**How the rules are kept**

- The rules are one table in the developer guide. A test reads that table and checks
  the generated `openapi.json` against it. An exception is a named row with a reason,
  and an exception that is not in the table fails the test.
- The table does not repeat what the code already owns. Error codes and their statuses
  stay in the registry of error codes. Operation names come from one shared list that
  HTTP, MCP and the CLI are all checked against.

**Style**

- An operation id is the operation's name in lowerCamelCase, with no prefix.
- A collection is a plural noun, a single resource is a singular noun, and an action is
  its command word. A path parameter names its resource: `branch_name`, not `name`.
- Request schemas end in `Request`, response schemas in `Output`, and enums have no
  suffix. The actor is always `actor_id`.
- A choice among values is one parameter with named values, not several switches.
- Every limit states its default and its maximum. A new list is split into pages from
  its first release.

**Behavior**

- A create answers 200 with its receipt. A limit above its maximum answers 413, which
  asks the caller to split the work. A limit of zero answers 400.
- The returned `disposition.action` tells the client what to do next. A status or an
  error code alone is never permission to retry. After a write with an unknown outcome,
  the client must read the target before it writes again.
- A write that depends on a named commit has its own route, and the ordinary route
  refuses that header. If a client drops the header, the write fails. It does not run
  without the condition. A later precondition with the same risk takes the same shape.
- All errors use one body. The change and diff routes publish a narrower version that
  lets only listed errors through, so a new internal error cannot show the name of a
  storage object to a client.
- Branch actions such as `merge` and `diff` share the path of a branch name. One
  dispatch sorts them out, so that a branch called `merge` can still be deleted.

**The renames**

- All renames shipped together, in an HTTP contract version that was not yet released.
  Old names were not kept.
- The two retired list switches are refused. If they were ignored, the client would get
  a different list without knowing it.
- The HTTP contract version does not cover MCP. MCP clients have to refresh their list
  of tools after such a change.

## Rejected

- **Fix each route when someone next changes it.** The breaking renames would be spread
  over many versions, and clients would have to migrate many times.
- **An external checker such as Spectral with a public set of rules.** It cannot check
  the rules that are specific to Omnigraph, such as the shared operation names and the
  statuses from the registry.
- **A table of statuses in the guide.** It would be a second list, and it would drift
  from what the server sends.
- **One mutate route with an optional commit header.** A client that drops the header
  would run a write without its condition.
- **Move the branch actions to other paths.** Every client would have to change only for
  the look of the path.
- **201 for a create, and 400 for a limit that is too high.** Both change what clients
  see. A create already returns its receipt with 200. A 413 tells the caller to split the
  work, while a 400 says that the request is malformed.
- **One published error schema for every route.** It would promise details about
  conflicts that the change routes cannot send.
- **Merge `/load` with `/load/ndjson`, or `/diff` with `/branches/diff`.** They take
  different input and mean different things.

## Left out

- Pages for the lists that already existed: graphs, branches, stored queries, and commit
  history when no limit is given. This changes what a client receives, so it needs its
  own design.
- One rule for when a resource that the caller cannot see answers 404 and when it
  answers 403. The question was left open.

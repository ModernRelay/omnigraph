# ADR 0055: Branch statements in GQ

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-04, as RFC 0055
- **Outcome:** accepted and shipped. RFC 0030 later added three branch
  statements that only read: `branch diff`, `branch merge-base` and `branch
  merge … dry run`.

## Context

Branches could be created, merged and deleted through HTTP routes and CLI commands,
but not in GQ, the query language. This had two costs:

- A script or an agent that worked on a branch had to switch between GQ for data and
  HTTP for branches.
- The logic tests are written in GQ and ran only on `main`. A merge bug, which needs
  a branch, two writes, a merge and a read, could not be written as a logic test.

## Decision

- There are four statements: `branch create <name> [from <parent>]`,
  `branch delete <name>`, `branch merge <source> [into <target>]` and `branch list`.
  Each one stands alone in its file. It takes no parameters and is never part of a
  mutation.
- The compiler decides whether a statement reads or writes, and that decides where it
  is accepted. Create, delete and merge go to `POST /mutate` and `omnigraph mutate`.
  List goes to `POST /query` and `omnigraph query`. A statement in the wrong place is
  refused with a message that names the right one.
- A statement names its own branches. A request that also names a branch, a snapshot,
  a query name, parameters or a required commit is refused. There is never a second
  source for the same name.
- A statement runs the same code as its HTTP route, with the same policy action,
  limits and errors. The routes and the CLI's branch commands stay.
- No word is reserved. `branch`, `merge` and `from` can still be property names. A
  branch name that is not a plain identifier is written in quotes.
- In the compiler, a file is either queries or one statement, as two variants of one
  type. All code that reads a file has to handle both.
- A branch write answers with the usual mutation result plus an `outcome`: created,
  deleted or merged. A merge conflict is an error, the same 409 that the route gives.
- The server parses the source before it checks permission, because the source
  decides which permission is needed. A caller without permission can therefore see a
  parse error first. This was accepted because parsing reads only the request itself.
- A statement cannot be saved as a stored query.
- The CLI asks for confirmation before a delete, as its branch command does.
- In a logic test, a step can name the branch it runs on, can hold a branch statement,
  and can check the result of a merge.

One effect needs attention: any client that offers a `mutate` call can also control
branches. The server's policy is what limits it.

## Alternatives

- **Add branch steps to the logic-test format only.** This is much cheaper and closes
  the test gap. But agents would still switch between GQ and HTTP, and the tests would
  use a branch syntax that the product does not have.
- **One entry point for reads and writes.** Deferred. A proxy that routes by path, and
  does not read bodies, must still be able to send every write to the writer. Merging
  the two would also mean retiring two routes and two commands. The rules above still
  hold if they are merged one day.
- **A "current branch" or a checkout statement.** The HTTP API keeps no session. Every
  request names its branch.
- **Branch operations inside a mutation.** A mutation is one commit on one branch, and
  a merge is a commit of its own. Mixing them needs a wider transaction that does not
  exist.
- **Reserve the keywords.** It breaks existing property names and gains nothing.
- **An optional field for the statement on the file type.** Code can overlook a field.
  It cannot overlook a variant.
- **A separate `POST /branch` route.** It removes several refusals, but it is a third
  entry point that the CLI and every client library must learn.
- **List only the branches that the caller can read.** The HTTP route lists all of
  them under one read check. Both would have to change together.
- **Answer a merge conflict with 200 and a conflict result.** Clients read 200 from
  `/mutate` as "applied", and one error would then be reported in two ways.
- **Cover load, schema, history and maintenance in the same RFC.** Each needs its own
  answer format and permission. The branch statements, which the tests needed first,
  would have waited for the largest of them.

## Consequences

### Left out

- A statement that merges a branch and then deletes it. Write two statements.

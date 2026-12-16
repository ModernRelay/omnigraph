# RFC: Engine catalogue

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. RFC 0059 later changed how the CLI opens the
catalogue without a graph.

## Problem

Nobody could ask a running engine which operators it has, which planning steps run
and in what order, or which settings exist and what their defaults are. The answers
were written in documents, and the documents fell behind the code. `explain` shows
which operators one query used, never which ones exist.

## Decision

- The engine describes itself in its own query language, as five read-only node types:
  - `@Operator`: the physical operators.
  - `@Pass`: the planning steps, in order.
  - `@Setting`: the session settings with their defaults.
  - `@Engine`: the version of the binary and the storage formats it supports.
  - `@LogicalKind`: the kinds of step in a logical plan.
- The `@` marks a name that the engine owns, as in `$p.@id`. A user's schema cannot
  declare such a type.
- Every value is read from the declaration that the engine itself runs on. There is no
  second list to keep up to date. The list of operators and the list of planning steps
  are generated from the same declaration as the code, so a new one cannot be missing.
- The rows are never stored, and the types are not part of a graph's schema or its
  hash. Reading them never touches Lance.
- In a graph, these types can be joined with the graph's own types in one query.
- The reserved name `og_catalog` serves them alone, with no store opened, both locally
  and on a server. On a server it answers only queries and the schema, under its own
  policy. The prefix `og_` is reserved for system graphs.
- Writes, loads, text search and vector search on these types are refused. Filters,
  joins, sorting and aggregates work as usual.
- In a plan, a table is marked as a stored dataset or as the catalogue by a typed
  field. Without it, every step that touches storage would have to recognize the
  catalogue by its name.
- A saved plan records a fingerprint of each catalogue table it read. A binary whose
  catalogue differs refuses to replay that plan.

## Rejected

- **Use `explain` only.** It shows what one query used, never what exists. Settings and
  planning steps would still have no answer.
- **A command that prints the lists as JSON.** It cannot be joined with a graph's data,
  it does nothing for a server, and it is one more surface to maintain.
- **Names that start with `__`.** That prefix marks a system dataset that is stored.
- **A separate system graph with ordinary type names.** One query could not join it
  with user data, and a client of a server would need a second request.
- **Functions such as `operators()` in a query.** They need new grammar and one function
  for each table, and there is no type to check the properties against.
- **Mark the catalogue with an empty dataset path.** An empty path already means a
  stored type that a snapshot does not have.
- **A list kept by hand beside each declaration.** A new entry that is missing from the
  list still compiles.

## Left out

- Edges between the catalogue's types.
- The CLI's commands as rows.
- Which operators each kind of logical step turns into.

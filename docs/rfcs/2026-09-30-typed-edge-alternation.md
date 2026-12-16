# RFC: Typed edge alternation and bounded wildcard traversal

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. It closed issue #659.

## Problem

A traversal could follow only one edge type. Running one traversal for each type
and joining the results misses every path whose steps use different types. It also
gets the shortest distance wrong. The search has to look at the neighbors through
all the types together, and still say which edge it followed.

## Decision

- A traversal can name several edge types, `$a (knows | likes) $b`, or take every
  type that fits, `$a * $b`. It searches them as one traversal.
- With no hop range, a traversal is exactly one hop. More hops need a range with a
  maximum, such as `{1,3}`.
- A traversal has one source type and one destination type, and every named edge
  type must fit them. A wildcard needs both types declared in the query.
- More than one hop, or both directions at once, needs the same node type at both
  ends. Otherwise it is refused. An earlier version capped it at one hop, which
  accepted a range that no path could reach, without saying so.
- An edge with no variable returns each pair of nodes once, however many edges join
  them. An edge with a variable returns one row for each edge, and can be used only
  for a single hop. Two types can use the same edge id, so a row is identified by
  its type and id.
- Distance means the shortest distance across all the selected types. A node
  reached in one hop is not returned by `{2,2}`.
- A property of an edge variable must exist on every selected type, with types that
  agree. It can be null if it can be null on any of them.
- The wildcard is resolved once for each call, from the schema that the call
  started with. If nothing fits, the result is empty.
- A wildcard on a past version is refused. The current schema does not say which
  edge types existed then.
- A query that uses these forms has a finite work limit, shared by all of its
  traversals. A setting can change it. Each table scan is charged before it starts,
  by the full row count of the table. Going over the limit is an error, never a
  short result presented as complete.
- These queries read edges through Lance's table scanner. They cannot use the
  in-memory graph index, because it can load more edge types than the query
  selected, and the limit cannot count that work.
- Selecting several types adds no new permission. The existing checks apply.

## Rejected

- **Separate queries, one for each type.** They cannot follow a path that mixes
  types.
- **Traverse each type fully, then combine.** It misses the same paths and gets the
  shortest distance wrong.
- **Give null for a property that some types do not have.** This could work. The
  strict rule was chosen because it promises less.
- **Require `{1,1}` on every traversal.** One hop by default is already exact and
  keeps queries short.
- **Use the result `limit` to bound the work.** Scans, sorting and grouping can do a
  lot of work before they return a few rows.

## Left out

- The in-memory graph index for these queries. It first needs a way to count its
  work before it loads data.
- Wildcards on past versions. They need the schema as it was then.
- A charge smaller than the full table for a selective lookup. Storage gives no safe
  bound on that work.
- Nodes of different types at one end, paths as results, changing edges through
  a multi-type selection, and paging through neighbors.

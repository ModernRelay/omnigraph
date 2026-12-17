# RFC: Index facts as planner input

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. It closed issue #854.

## Problem

The query planner did not know which indexes a table had. Lance decided on its own,
and silently, whether an index answered a filter. Three problems followed:

- A lookup by a `String` key read the whole key column. The index on the entity id
  could have answered it, but the planner did not know that.
- The plan could not say how a table would be read, so no test could check it.
- The planner assumed that every edge table had its index when it estimated the
  cost of a traversal. The engine corrected this while the query ran, and `explain`
  showed neither the assumption nor the correction.

## Decision

- The planner reads the list of indexes of every table in the query, with how much
  of the table each one covers. The list comes from the exact table version that
  the query is pinned to. It is not stored anywhere else.
- For a filter that is fully known at planning time, the planner builds the same
  Lance read that the query will run. It records which index Lance chose and what
  Lance still has to check on each row. If Lance uses no index, the plan says that
  the read is sequential.
- Execution follows the plan. It does not decide again.
- Some reads gain part of their filter only while the query runs, such as a vector
  search or a join. The plan says so, and Lance decides as before.
- The cost of a traversal uses the real state of the edge indexes. A saved plan from
  before this change keeps the old correction at run time.
- When the id index can be used, a lookup by a single `String` key also tests the
  entity id, so that index can answer it. The written condition stays in the query.
- Other keys are not rewritten. Numbers, dates and keys of several properties may
  have ids written in an older form. A comparison that converts types is not
  rewritten either, because two different keys can become equal after conversion.
- A missing or partial index never causes a refusal and never changes the rows.
  It changes only the cost.
- A failure to read index information is an error. It is not treated as "no
  indexes".

## Rejected

- **Keep correcting the plan at run time, and do it for every read.** The decision
  would live in two places, `explain` would show only the first, and no test could
  check what ran.
- **Copy Lance's rules for using an index into the planner.** The copy goes out of
  date with each Lance release. When two indexes meet in one read, it cannot name
  the one Lance picks.
- **Record an exact answer for every read.** For a read whose filter is completed
  later, this is a guess, or it means running part of the query while planning.
- **Store index state in the graph manifest.** Lance already holds it for the same
  version, so this would be a second copy to keep in step.
- **Use the index status report of RFC 0046.** It is a view for operators, its own
  rules forbid the planner from using it, and it lacks the detail Lance needs.
- **Tell old saved plans from new ones by the index list in `explain`.** That list
  existed before the cost used it, and it is not part of a saved plan.

## Left out

- Comparing the cost of an index lookup with the cost of a full scan. An index that
  matches most of a table can be slower. The planner has no estimate of how many
  rows a condition keeps.
- Pricing a vector search with no index as a full scan.

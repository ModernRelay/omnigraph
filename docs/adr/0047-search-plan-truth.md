# ADR 0047: Search plan validation and result guarantees

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-01, as RFC 0047
- **Outcome:** accepted and shipped, except the report of where a served read
  spends its time, which is issue #752.

## Context

Search gave wrong answers with no warning:

- Full-text search on a property with no index was case-sensitive and missed
  real matches.
- `rrf()`, which fuses two rankings, ignored the order keys written after it.
- An aggregate under a search order kept an arbitrary set of groups.
- Ranking a node reached by a traversal failed or worked depending on which
  variable the query declared first.

Refused queries did not say how to fix them, and some came back as a server
error. Reporting the chosen plan would not have helped: if planning drops a
filter, the report describes the wrong plan correctly.

## Decision

**Refusals**

- Every refused query carries a stable code, where the failure is, what was
  expected, and one fix. If there is no fix, it names the decision that rules the
  query out. Once published, a code never changes its meaning.
- A query refused because of its shape is a bad request, never a server error.

**Full-text search**

- A full-text call on a property that the schema does not index is refused when
  the query is compiled. The check reads only the schema.
- If the index is declared, but the table version being read has rows and no index
  segment, the query is refused as a conflict. An index that covers only some rows
  is never a reason to refuse.
- A filter never changes a `bm25` score. It applies before scoring only when the
  index covers every row, and after scoring otherwise.

**One total order**

- Every search order is total: the score, then the other order keys, then the id
  of every variable in the query. `limit` cuts rows after that.
- This orders what the search retrieved. `nearest` is approximate, so a tie at the
  edge of its candidate window may still leave a row out.
- The fused `rrf()` score can be returned like any other score.
- In an aggregate, the search picks the rows. The other order keys, then the
  group keys, order the groups. With no other order key, groups have no order.
- The scan starts at the ranked variable, whichever one is declared first. An
  `rrf()` that ranks two variables joined by a traversal is refused, because one
  scan cannot start at both.

**What a ranked read reports**

- One `ranking` object: the search function, which direction is better, which
  columns hold the score, and whether this run searched everything. The last is a
  fact about the run, not a label fixed for each function.

**Checking the plan**

- One validator in the planner accepts every plan. Execution, `explain` and the
  replay of a saved plan all go through it, and only it can produce a plan that
  execution takes.
- It compares the plan with requirements taken from the checked query, not from
  the plan. A dropped filter is refused, and so is one the query never had.
- For a small set of exact queries (one node type, simple filters, optional
  `bm25`, sort, limit) it also replays every optimizer rewrite from a closed,
  versioned list of rules and must reach the same plan. Other queries get only
  the general checks, and `explain` says which of the two applied.
- Checking has fixed limits. Running out is a resource error, never an unchecked
  run.
- A saved plan records the versions of its format, rules and meaning. If one does
  not match, the caller sends the query again. Old rules are never reinterpreted.

## Alternatives

- **Refuse to rank a node that a traversal reaches.** Declaration order has no
  meaning, and the suggested fix was a step the compiler can do itself.
- **Pick the top entities of a fusion, then cut rows.** It is a second cut rule
  that only fusions use, and it needs special handling for ties.
- **Warn that an aggregate is unordered.** The keys the query wrote can be
  applied, so the warning would describe a defect we could remove.
- **Record the search in the compiler's query form too.** The plan already states
  it, and two records can disagree.
- **Report every search step, each with a fixed recall label.** A read has one
  ranking, and a fixed label says nothing about what the run did.
- **Check only the final plan.** A plan that lost a filter can still be well
  formed and ordered.
- **Rely on local checks and tests.** They are needed, but they do not give normal
  runs and replay one shared check.
- **Prove every query shape equivalent first.** Approximate search, fusion,
  traversal and aggregation each need their own rules.
- **Save every intermediate plan.** It adds size and proves nothing more.
- **Require a built index before any full-text search.** It would refuse newly
  written rows that the analyzer can already search with a scan.

## Consequences

### Left out

- Time spent in each phase of a served read (issue #752).
- Starting a ranked traversal from its more selective end. This was to be a later
  speed improvement, and it first needs a rule showing that scores and candidates
  do not change.

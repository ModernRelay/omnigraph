# RFC: Shared expression model

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. It closed issues #660 and #651.

## Problem

Each part of GQ had its own small language for conditions. A filter and a
mutation `where` each allowed exactly one comparison, and an `order` key could only
be a property or an alias. So these could not be written:

- Delete the edge from `a` to `b`. Two statements removed every edge from `a` and
  every edge to `b`.
- Match a name that is `"Alice"` or `"Bob"`.
- Order by `count($d)`.

The compiler had four types for a condition, each with its own checks and
evaluation. Mutations also turned their condition into SQL text for Lance, which
the project's rules forbid. Adding `and` to one type would have left the others
behind.

## Decision

- GQ has one expression type. Filters, mutation `where`, assignments, inline
  matches, `return` items and `order` keys all use it. Each place adds only a check:
  which result type it needs and which kinds of expression it refuses.
- `or` binds loosest, then `and`, then `not`, then a comparison. Comparisons do not
  chain, so `1 < $x < 3` is an error.
- `and`, `or`, `not`, `is` and `null` became reserved words. This broke a few
  possible names and was accepted, because GQ made no compatibility promise yet.
- Null follows SQL. A comparison with null is null, and a filter keeps only rows
  where the result is true. `is null` and `is not null` are the only null tests.
  There is no `null` literal.
- `and`, `or` and `not` take only Boolean values. Nothing is converted to a Boolean.
- An assignment or an inline match takes a constant: literals, parameters and
  `now()`, and comparisons and Boolean operators over them. Its value is fixed
  before any retry. It cannot read a stored property.
- Writing a null result to a required property is an error that names the property.
- A comparison in `return` needs an alias.
- A search call can stand only as a condition of its own, alone or joined by `and`.
- An `order` key that is not a property, a system field such as `@id`, or the
  leading search must be in `return`, by its alias or as the same expression.
- The planner splits a filter at its top-level `and` and places each part on its
  own. Two filter lines and one line with `and` give the same plan.
- Reads and mutations translate an expression with the same code, and Lance
  receives a typed expression. No SQL text is built.
- No expression allowed here can fail while it runs, so the planner may reorder
  conditions freely. If one that can fail is added later, it must stay behind the
  conditions that guard it.

## Rejected

- **Add `and` to mutations only.** It makes a fifth kind of condition, and `or` and
  grouping are still impossible.
- **Allow a list joined by `and` everywhere.** It cannot express `or`. The tree is
  needed for `not` and grouping anyway.
- **Use DataFusion's expression type inside the compiler.** Graph variables, entity
  ids and search calls do not fit in it, and a dependency would then define the
  language.
- **Extend the SQL text to print `and` and `or`.** It keeps the forbidden text, and
  reads and writes would still disagree about null and types.
- **Build a DataFusion expression, then print it as SQL for Lance.** Lance accepts
  the expression itself. Printing only adds quoting problems.
- **Add a hidden `return` item for any `order` key, as some SQL engines do.** A
  hidden aggregate changes the grouping, and so the rows. A clear error is safer.
- **A separate `where` clause after `match`.** Graph users expect a condition beside
  the pattern it limits, and every existing query would need a rewrite.

## Left out

- Arithmetic and scalar functions.
- Selecting the rows of a mutation through the read planner.
- Deleting what a pattern matched, like Cypher's `MATCH ... DELETE`.

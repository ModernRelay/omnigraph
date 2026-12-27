---
rfc: "2026-12-27-graphql-as-the-query-language"
title: "GraphQL as the query language"
track: maintainer
status: draft
implementation: not-started
authors:
  - Andrew Altshuler (@aaltshuler)
created: 2026-12-27
updated: 2026-12-27
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - The typed core of GQ 3 (PR 1316) is merged. This RFC translates into it.
---

# RFC: GraphQL as the query language

## Summary

Make GraphQL the main language for reading and changing an Omnigraph graph.
GraphQL supplies the standard syntax, type system and validator. Omnigraph
generates each graph's query language from its accepted `.pg` schema, defines
what the operations mean and compiles the whole request as one program.

**For a database built for agents, the query language itself is a correctness
mechanism.** An agent can act on a plausible answer without noticing that it
asked the wrong question. The generated schema and seven additional checks
make common mistakes harder to express and require the agent to resolve
ambiguities before the request runs.

"Main" means the language we document first, show to agents and add features to.
GQ keeps working, and stays the default until the switch in phase 4. Removing GQ
needs its own RFC.

Contract: keeps E1 to E7, read:2, read:11, write:1, write:2, write:3; changes
read:1, read:3, read:4 and the definition of a commit's time; adds one statement about links ([Contract changes](#contract-changes)).

## Motivation

Omnigraph is built for agents that [share one model](../dev/workload.md).
An agent may need to reduce a million rows to a short list of services last
reviewed before January. Should a service that has never been reviewed make
the list? Either answer is plausible. The language can require the agent to
choose.

**Why GraphQL**

- **The schema defines the language.** Each `.pg` schema determines which
  properties an agent can select, which links it can follow and which filters,
  aggregates and mutations it can use. If `reviewed` is optional, its generated
  filter requires `ifMissing`. The standard GraphQL validator catches the
  missing choice just as it catches a misspelled property or an impossible link.
- **The result shape expresses intent.** An agent asks for a service, its owner
  and its open incidents. Nesting returns the service once, with the incidents
  in a list. Adding a second list, such as dependencies, leaves the incident
  count alone. In a flat result, a join can repeat each incident once per
  dependency and inflate a later count. In
  [one study](https://arxiv.org/abs/2611.29009) (a single-author preprint),
  agents made this mistake in 18.4% of runs.
- **Omnigraph defines the database semantics.** GraphQL gives us typed fields,
  arguments and directives. We use them to specify how missing values affect
  filters, how far a traversal goes, what an aggregate counts and when a
  mutation must fail.
- **The planner sees the whole operation.** Omnigraph compiles the selections,
  filters and limits together. The planner can use a filter on the service
  to narrow the work of finding its incidents. The engine can fetch children
  for many parents in one query.

Using the standard extension points keeps existing GraphQL parsers, validators,
editors and clients available without a fork or a new parser.

**Why plain GraphQL is not enough**

It has no filter, sort, limit, count or path of its own, and some requests that
it accepts are dangerous. `deleteServices(where: {name: {eq: null}})` is valid
GraphQL, and in many APIs a null silently removes the condition. In
[one test](https://arxiv.org/abs/2611.19982), 85.7% of a model's GraphQL
queries fit the schema, but only 58.4% matched the expected query.

## User and operational behavior

The examples use a small graph: services, the people who own them, and the
incidents that affect them.

### Ask for a thing and what surrounds it

```graphql
{
  services(where: {slug: {eq: "billing"}}) @expect(rows: ONE) {
    name
    ownedBy { name email }
    incidents(steps: [{orderBy: [{opened: DESC}]}, {first: 3}]) { title status opened }
  }
}
```

Each service appears once, with its three newest incidents inside it. If no
service or two services match, the request fails.

### Filter through links, and ask what is missing

```graphql
{
  risky: services(where: {ownedBy: {exists: false}}) { name }
  annsIncidents: incidents(where: {affects: {some: {ownedBy: {some: {slug: {eq: "ann"}}}}}}) { title }
}
```

### Say which step comes first

```graphql
{
  incidents(steps: [
    {orderBy: [{opened: DESC}]}
    {first: 10}
    {where: {status: {eq: open}}}
  ]) { title opened }
}
```

This means "of the last 10 incidents, which are open?" Moving `where` to the
front means "the last 10 open incidents". GraphQL arguments have no order, so
the steps are a list.

### Count, total and rank

```graphql
{
  incidentGroups(where: {status: {eq: open}}, steps: [{orderBy: [{count: DESC}]}, {first: 5}]) {
    affects { ownedBy { slug name } }
    count
  }
  services(steps: [
    {orderBy: [{incidentsTotals: {where: {status: {eq: open}}, by: {count: DESC}}}]}
    {first: 5}
  ]) {
    name
    incidentsTotals(where: {status: {eq: open}}) { count }
  }
}
```

The first part gives the owners with the most open incidents. The second gives
the services with the most.

### See what is affected

```graphql
{
  services(where: {slug: {eq: "payments-db"}}) @expect(rows: ONE) {
    dependents(hops: {min: 1, max: 5}) { name ownedBy { name } }
  }
}
```

### Decide about missing values

```graphql
{
  services(where: {reviewed: {lt: "2026-01-01", ifMissing: MATCH}}) { name reviewed }
}
```

`reviewed` can be missing, so the author must say whether a service that was
never reviewed counts. Without `ifMissing` the request is refused.

### Go back, and see what changed

```graphql
query @at(time: "2026-03-01T00:00:00Z") {
  services(where: {slug: {eq: "billing"}}) @expect(rows: ONE) { status ownedBy { name } }
}
```

A past state is read through today's schema, as `read:3` says.

```graphql
{
  serviceChanges(since: "51f0") { kind before { status } after { slug status } }
}
```

### Change things safely

```graphql
mutation {
  upsertPerson(values: {slug: "ann", name: "Ann Lee", email: "ann@example.com"}) { nodes }
  linkOwnedBy(from: {slug: {eq: "billing"}}, to: {slug: {eq: "ann"}}) @expect(rows: ONE) { edges }
}
```

Agents retry. Sending this twice leaves one Ann and one link. The whole request
is one commit, or none.

```graphql
mutation @branch(name: "review") @ifHead(commit: "51f0") {
  updateServices(where: {name: {eq: "billing"}}, set: {status: retired}) @expect(rows: ONE) { nodes }
}
```

This writes only if the branch is still at the commit the agent read, and only
if exactly one service matches.

### Where it is available

| Door | How |
| --- | --- |
| HTTP | `POST /graphs/{graph_id}/graphql`, with the usual body: `query`, `variables`, `operationName` |
| CLI | `omnigraph query` and `omnigraph mutate` with `--language graphql`, or a `.graphql` file |
| MCP | A `graphql` tool beside `query` and `mutate` |
| Stored queries | A `.graphql` file with one named operation, beside the `.gq` files |

A read needs the `read` permission. A mutation needs `change`, and `read` as well
when it selects by what is stored, because its answer reveals what matched. A
caller who may see the schema may see the GraphQL form of it.

Nothing guesses the language of a text. Each door is told.

### Answers and refusals

An answer arrives whole or not at all. Standard GraphQL can return part of the
data beside an error, and an agent may not notice. We never do that: a response
has `data` or `errors`, never both.

```json
{
  "errors": [{
    "message": "`$name` can be missing, which would silently drop this condition. Declare it with `!`",
    "locations": [{"line": 1, "column": 53}],
    "extensions": {"code": "NO_VANISHING"}
  }]
}
```

A successful answer names its commit in `extensions`, which the standard
reserves for this use. It also says where a limit cut a list, because "10
incidents" and "the first 10 of 400" are different answers.

```json
{
  "data": {"incidents": []},
  "extensions": {"commit": "51f0", "more": ["incidents"]}
}
```

## Design

```text
  accepted .pg schema
        |  1. generate a GraphQL schema
        v
  2. parse and validate        apollo-compiler, unmodified
        v
  3. our seven checks
        v
  4. translate                 to the typed core, never to GQ text
        v
  5. plan and run              unchanged
        v
  6. build the tree
```

We use the GraphQL compiler as a front end only. Most GraphQL servers run a
function for each field. We take the checked request as a whole, so the planner
can optimize all of it.

The work of steps 1 to 4 lives in one new crate, `omnigraph-graphql`. It
depends on `omnigraph-compiler` and has no access to storage.

### 1. Generate the schema

This schema:

```text
node Service {
    slug: String @key
    name: String @index
    status: enum(live, retired)
    reviewed: Date?
}
edge OwnedBy: Service -> Person @card(0..1)
```

becomes ordinary GraphQL types, shortened here:

```text
type Service {
  slug: String!
  name: String!
  status: ServiceStatus!
  reviewed: Date
  ownedBy: Person
}
input ServiceStep @oneOf { where: ServiceFilter  orderBy: [ServiceOrder!]  first: Int }
input OptionalDateFilter { ifMissing: Missing!  eq: Date  lt: Date  gt: Date }
```

Most of the checking comes from this step. `reviewed` can be missing, so its
filter type requires `ifMissing`, and the standard validator enforces that.

The `.pg` file stays the only source. The GraphQL schema is derived from the
accepted schema, cached under its identity, and never stored or edited.

| Case | Rule |
| --- | --- |
| Our own words beside a property | They start with `_`, which [`.pg` reserves](../user/schema/index.md), so they cannot hide a property |
| A link's other direction | Named by `@inverse("dependents")` on the edge. `.pg` already accepts this mark and keeps it as metadata. This RFC gives it a meaning. Without it, the name is `dependsOnIncoming` |
| A stored value GraphQL cannot spell, such as `anti-pattern` | Appears as `anti_pattern`, with the original in its description |
| Two generated names collide | GraphQL is refused for that graph, and `schema plan` names both types. A rename fixes it and keeps history |
| 64-bit integers | Their own type, `I64`, because GraphQL's `Int` has 32 bits |

### 2. The extensions

One rule decides the form of every extension:

> What one field returns is set by its **arguments**. What holds for the whole
> request, and what the engine must check, is a **directive**.

The validator checks arguments against the field they are on, and refuses two
copies of a field whose arguments disagree. It does neither for directives. We
tried limits and filters as directives, and it accepted "first 10" and "first 2"
on the same field.

| Word | Meaning |
| --- | --- |
| `where` | Keeps items that match. `some`, `none` and `exists` ask about links |
| `steps` | A list of one-key steps, run in order: `where`, `orderBy`, `first`, `search`, `nearest` |
| `hops` | Follows a link several times. Each item comes back once, at its shortest distance |
| `…Totals` | Count, sum, average, minimum and maximum over linked items. The same totals can be returned, tested in `where` and sorted by |
| `…Groups` | One result for each different combination of the fields selected. It follows only links to at most one item, so every item is counted once |
| `…Edges` | A link's own properties |
| `…Changes(since:)` | Items inserted, updated or deleted since a commit, before and after |
| `insert`, `upsert`, `update`, `delete` | As in GQ today, except that `where` can also follow links, which GQ 3's core adds. `clear` removes a value |
| `link`, `unlink` | Makes sure a link exists, or does not |
| `@expect(rows:, max:)` | `ONE`, `OPTIONAL`, `SOME` or `MANY`. Anything else refuses the whole request |
| `@at(commit:)`, `@at(time:)` | Reads a past state |
| `@branch(name:)`, `@ifHead(commit:)` | The branch, and the commit it must still be at |

**Names for items.** Most requests do not need them. Comparing two items does:

```graphql
query RiskyDependencies($app: ServiceRef, $dep: ServiceRef) {
  services(where: {
    _as: $app
    dependsOn: {some: {
      _as: $dep
      _expr: {int: {left: {service: {of: $dep, get: tier}}, op: GT, right: {service: {of: $app, get: tier}}}}
    }}
  }) { name tier }
}
```

This finds services that rely on something less critical than themselves. A name
is a GraphQL variable that never receives a value. Variables are the one thing
the validator checks as declared, used and correctly typed.

**In a group, the selected fields are the keys.** This is the one place where
selecting another field changes the numbers, as it does in GQ and Cypher. Select
the key as well as the name when two items may share a name.

**Nested lists never remove their parent.** `where` decides which items come
back. Nesting decides what is shown about them. A service with no incidents
appears with an empty list.

### 3. Our seven checks

GraphQL accepts some requests that are wrong for us. These checks run on the
already validated request.

| Check | Refuses |
| --- | --- |
| `NO_VANISHING` | `null`, an empty `{}`, or a variable that might not be sent, where it would silently drop a condition |
| `ONE_KEY` | Two choices where one is needed, such as two keys in one step |
| `FIRST_NEEDS_ORDER` | "First 10" with no order |
| `NAME_SCOPE` | A name used where it is not visible, or introduced twice |
| `NAME_HAS_NO_VALUE` | A value sent for a name |
| `SCALAR_FORMAT` | Text for a number, or 30 February |
| `BOUNDS` | Hops from 3 to 1, or "first 0" |

### 4. Translate to the core

| In the request | In the core |
| --- | --- |
| A type, a link | `Scan`, `Expand` |
| `where`, `_expr` | `Filter` |
| `some`, `none`, `exists`, `…Totals` | `Correlate`, a question asked for each item |
| `orderBy`, `first` | `Order`, `Cut` |
| `search`, `nearest` | `Score`, `ApproxTopK` |
| `…Groups` | `Group` |
| Writes | `Insert`, `Update`, `Delete` |

The translation builds typed structures. It never writes GQ text, which
[invariant 9](../dev/invariants.md) forbids.

### 5. Build the tree

The core returns flat rows, and it should stay that way. The GQ 3 RFC refuses
nested relations because every operator would need rules for them. It says that
nesting rows by a parent is the transport's job, and we follow that.

A request becomes one flat query for each list in it. Each query also returns
the id of the parent, and the last step puts the children under their parents. A
link to at most one item joins into its parent's query.

This is a known technique, called
[query shredding](https://arxiv.org/abs/1404.7078). It has two useful
properties:

- The number of queries depends on the shape of the request and never on the
  data. There is no "one query per row" problem.
- Two sibling lists never multiply each other.

All the queries of one request read one commit (`E1`). They share one plan
budget and one result limit (`E5`). A request over either is refused.

### 6. What an agent sees

The generated schema is large. The largest of seven example graphs, with 22 node
types and 92 edge types, becomes 6,000 lines. An agent should not read that. It
gets the `.pg` schema, which it gets today, and one page with the patterns above,
because everything else follows from them. Editors and client generators can use
the full schema through standard introspection.

### Contract changes

| Statement | Change |
| --- | --- |
| `read:1` | A GraphQL answer is a tree built from rows. An item appears once under each parent |
| `read:3` and "Commit" | A past state can also be named by time: the newest commit on the branch's first-parent history at or before that moment. The answer names the commit, and a caller that needs to repeat the read uses its id |
| `read:4` | A ranking step ranks what the steps before it left. A filter after it can return fewer results |
| New, under `write` | `link` leaves one link between two items however often it is sent, and sets the properties given |

`upsert` and `link` make a retry safe, but they do not close `G7`: a request
still has no identity of its own.

### Left out on purpose

| Left out | Why |
| --- | --- |
| Running totals, and arithmetic in the answer | The agent can do it from a small answer |
| Merging two lists into one | Two fields in one request return both |
| A general query inside a query | Nested conditions and steps cover the common cases |
| Cheapest route, and repetition written by the caller | Rare. If needed, a built-in function and not syntax |
| Flat rows | They bring back repeated items. GQ still returns them |
| Subscriptions, federation, one function per field | Not needed for this |

## Invariants

- **1 and 7:** no change to storage or indexes.
- **2 and 4:** a mutation publishes once. GraphQL runs the fields of a mutation
  in order, and `write:1` already gives inserts and updates that order. A
  request that mixes deletes with other writes is refused, as today.
- **3:** every query of a request reads one snapshot.
- **8 and 11:** no partial data. Lists, depth and total rows have limits.
- **9:** the request stays a typed structure from the validator to the core.
- **10:** the operation type decides the permission, before anything runs.
- **12:** the generated schema is derived state.
- **13:** see [Evidence and tests](#evidence-and-tests).

No deny-list item applies.

## Compatibility and reversibility

- **Storage:** no change.
- **HTTP:** one new route. Existing routes and clients are not affected.
- **GQ:** keeps working. Stored `.gq` queries do not have to move. After the
  switch in phase 4, GQ gets fixes and no new features.
- **`.pg`:** `@inverse` is optional. Older binaries accept it and ignore it.
- **Dependency:** `apollo-compiler` 1.34, licensed MIT or Apache-2.0. It brings
  14 crates that Omnigraph does not have today.
- **Reverting:** until phase 4, remove one route and one crate. After it, stored
  `.graphql` queries would have to be rewritten.

The lasting cost is two languages over one core until GQ is removed or this is
abandoned. Both must keep the same meaning, so both use the same core and the
same tests.

## Alternatives

- **Keep GQ as the main language.** The cheapest option. It returns flat rows,
  and we maintain every tool ourselves.
- **GQL or Cypher.** They can express more. They also return flat rows by
  default, and Cypher accepts a misspelled property and returns nothing. Making
  them strict would mean forking them.
- **SQL.** The language models know best. Links become joins, and a join written
  slightly wrong still runs.
- **Plain GraphQL, with a function for each field.** The usual design. It has no
  agreed meaning for filters, and the planner never sees the whole request.
- **Fork GraphQL and add syntax.** Shorter requests, but we would lose the
  validators, editors and clients that are the reason to choose it.
- **Store nested results in the core.** Every operator would need a rule for a
  nested value. Shredding gives the same answer without that.

## Evidence and tests

**What exists today** is a prototype of steps 1 to 3, outside this repository.

| Tested | Result |
| --- | --- |
| 64 requests on the unmodified `apollo-compiler` 1.34.0 and our checks | 27 correct ones accepted. 37 mistakes refused: 18 by the validator, 19 by our checks |
| The same requests in a second validator, `graphql-core` 3.3.2 | It agrees on all 64 |
| Schemas generated from seven example graphs | All valid. The largest loads in 10 ms |
| 15 of the 27 correct requests, written by hand in GQ 3 and run on its engine | All return the expected rows, including newest per parent, ranking by a total and groups across links |

The engine runs used PR 1316 at commit `40d45263`, which has changed since.

**What is not shown.** No request runs end to end, because the translator does
not exist. No agent has used the language. Search, time travel, changes and all
writes pass the validator, but their meaning has not been tested on the engine.

**What we will add**

- **Meaning:** GQT cases accept a GraphQL request beside or in place of a GQ
  one, so both languages share one corpus and one set of expected rows.
- **Translation:** random requests on random graphs, compared with GQ 3's
  reference interpreter.
- **Checks:** each check has a case that only it refuses. Switching the check
  off must fail a test.

## Rollout

1. **Reads, as a preview.** Generator, checks, translator and tree, for `where`,
   `steps`, nested answers, `hops`, totals, groups, `@expect`, `@branch` and
   `@at(commit:)`.
2. **Writes.** `insert`, `upsert`, `update`, `delete`, `link`, `unlink` and
   `@ifHead`.
3. **Time.** `@at(time:)` and `…Changes`.
4. **The switch.** The guide, the agent skill, the MCP tools and the examples
   show GraphQL first. The CLI default changes in a release that says so.

GQ remains available at every stop. `implementation` moves to `in-progress` with
phase 1, `partial` after it, and `complete` after phase 4.

## Unresolved questions

1. **GQ 3 first, or GraphQL directly?** Callers who rewrite their queries for
   GQ 3 may have to rewrite them again. *Proposed:* do not hold GQ 3. Its fixes
   for wrong answers and lost data are needed whichever text wins, and this RFC
   depends on its core.
2. **Must every update and delete say how many items it expects?** *Proposed:*
   yes. It is one short directive, and it is the difference between "retire
   billing" and "retire everything".
3. **Should `@inverse` be required for new edges?** *Proposed:* no, but the
   linter suggests it. `dependents` reads better than `dependsOnIncoming`, and
   agents choose by name.

## Decision log

- **2026-12-27:** first draft.

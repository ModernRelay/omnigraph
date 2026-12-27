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
  - Demonstrate OneOf validation, coercion and introspection on the chosen front end.
  - Demonstrate ordered, per-parent results and atomic per-field guards on the engine.
---

# RFC: GraphQL as the query language

## Summary

Make GraphQL the main language for reading and changing an Omnigraph graph.
**Omnigraph generates a typed query language from each graph's accepted
`.pg` schema.** A GraphQL operation describes a computation and the shape
of its answer. Omnigraph compiles the whole operation into a database plan.
One query can ask for a service, its owner, its three newest incidents and
its incident count, all at the same graph version.

GraphQL supplies the grammar, type system, validation and field collection.
Omnigraph's [extensions](#how-to-choose-an-extension) define what a filter,
traversal, ranking or write means. The same document has the same meaning
when run locally, stored by name or sent over HTTP. Existing `.gq` queries
keep working. The [rollout](#rollout) changes the default last.

**Proposed [contract](../dev/contract.md) impact.** Keep E1–E5, E7,
`read:2`, `read:5–6`, `read:10`, `read:12`, `write:1–3`, `write:6–7` and
`schema:1`. Extend E6, `read.sees`, `read:1`, `read:3–4`, `read:11`,
`write.sees` and the time boundary. Add per-field write guards and keyed links. See
[Contract changes](#contract-changes) for the scope of these decisions.

## Motivation

A service has three incidents and four dependencies. Joining both lists into
one set of rows gives twelve pairs. Counting the incidents in those rows
gives twelve unless the author compensates for the join. The graph already
tells us that incidents and dependencies are independent collections. The
query should preserve that fact.

```graphql
{
  services(where: {slug: {eq: "billing"}}) @expect(rows: ONE) {
    name
    ownedBy { name email }
    recent: incidents(steps: [{orderBy: [{opened: DESC}]}, {first: 3}]) {
      title status opened
    }
    incidentsTotals { count }
    dependsOn { slug }
  }
}
```

The answer contains one service. Each list belongs to that service. Adding
`dependsOn` leaves `count` at three. If a fourth incident arrives, `recent`
still contains three and `count` becomes four. The limit belongs to one
field. Moving it to the service would answer a different question.

Three properties make a second front end worth maintaining for the
[work Omnigraph serves](../dev/workload.md).

- **The schema rules out mistakes before execution.** The type of a link
  determines the fields legal on the other side. An optional date gets a
  filter that requires a decision about missing dates. A declared key
  generates an exact way to address one entity.
- **The result tree preserves what each row represents.** Nesting says
  which facts belong together. A condition on a parent, a restriction on a
  child list and a count over that list have distinct places in the query.
- **The planner sees the whole question.** It can narrow the services first,
  fetch children for many services together and enforce one snapshot and
  one budget. A mutation can check all its preconditions before publishing.

GraphQL supplies a standard way to express and check these structures.
It leaves open what a traversal reaches, what a count counts and what a
mutation commits. Those choices are the substance of this proposal.

## User and operational behavior

### Decide which services qualify and which incidents to show

```graphql
{
  services(where: {
    reviewed: {lt: "2026-01-01", ifMissing: MATCH}
    incidents: {some: {status: {eq: open}}}
  }) {
    slug
    incidents { title status }
  }
}
```

This returns services reviewed before January **or never reviewed**, provided
they have an open incident. `SKIP` excludes never-reviewed services. Omitting
`ifMissing` fails validation. The selection shows all incidents, including
closed ones. Moving the status test to `incidents(where: ...)` inside the
selection would restrict that list and keep services with an empty list.

### Ask whether the newest incident is still open

```graphql
{
  services(where: {incidents: {
    steps: [
      {orderBy: [{opened: DESC}]}
      {first: 1}
      {where: {status: {eq: open}}}
    ]
    exists: true
  }}) { slug }
}
```

A service with a closed incident today and an open one yesterday fails
this test. Move `where` ahead of `first` and it passes. The same steps on
the selected `incidents` field return the actual incidents. Each service
gets its own ordering and limit.

### Rank owners and services by open incidents

```graphql
{
  incidentGroups(
    where: {status: {eq: open}, affects: {some: {ownedBy: {exists: true}}}}
    by: {affects: {ownedBy: {slug: true}}}
    steps: [{orderBy: [{count: DESC}]}, {first: 5}]
  ) {
    affects { ownedBy { slug name } }
    count
  }
  services(steps: [
    {orderBy: [{incidentsTotals: {where: {status: {eq: open}}, by: {count: DESC}}}]}
    {first: 5}
  ]) {
    slug
    incidentsTotals(where: {status: {eq: open}}) { count }
  }
}
```

The first list excludes incidents on services without an owner. Two owners
called Ops with three and two incidents get separate groups because `by`
names the owner's key. Adding `name` in a fragment cannot change the counts.
The second list starts from services, so a service with zero open incidents
can appear. Both lists see the same commit.

### Follow dependencies in reverse

```graphql
{
  services(where: {slug: {eq: "payments-db"}}) @expect(rows: ONE) {
    dependents(hops: {min: 1, max: 5}) { slug ownedBy { name } }
  }
}
```

This asks which services depend on the database within five hops. A service
reachable along two paths appears once. Asking for `dependentsEdges` would
return the individual incoming edges of one hop.

### Ask what only the text can tell

```graphql
{
  incidents(
    where: {status: {eq: open}}
    steps: [
      {orderBy: [{opened: DESC}]}
      {judge: {model: "decision", ask: "Did customers notice this?", read: [title], atLeast: 0.8, atMost: 500}}
      {first: 5}
    ]
  ) { slug title _probability }
}
```

No property records whether customers noticed. The database finds the open
incidents and a model reads their titles. This returns the five newest with
at least 0.8 probability of yes. More than 500 open incidents refuses the
request instead of judging some of them.

```graphql
{
  incidentGroups(
    where: {opened: {ge: "2026-10-01T00:00:00Z"}}
    by: {_label: {
      model: "decision"
      ask: "What caused this?"
      read: [title]
      into: ["deployment", "hardware", "traffic", "unclear"]
      atMost: 5000
    }}
    steps: [{orderBy: [{count: DESC}]}]
  ) { _label count }
}
```

The model gives each title one label. The database counts the labels. An
agent cannot read five thousand titles, but it can use four numbers. See
[Use models where they help](#use-models-where-they-help).

### Read history and compare two states

```graphql
query @branch(name: "review") @at(time: "2026-03-01T00:00:00Z") {
  services(where: {slug: {eq: "billing"}}) { status ownedBy { name } }
  serviceChanges(since: "01KJ0QQC8K6GY2SDRBYMBN9YDY") {
    kind before { status } after { slug status }
  }
}
```

The time selects a commit by its recorded creation time. Both fields use
that commit as their target. The second compares it to the supplied
baseline. A service changed and then restored disappears from the comparison.
Use the returned commit id with `@at(commit:)` to repeat the read.

### Write by identity and guard the result

```graphql
mutation {
  upsertPerson(values: {slug: "ann", name: "Ann Lee", email: "ann@example.com"}) { nodes }
  linkOwnedBy(from: {slug: "billing"}, to: {slug: "ann"}) { edges }
}
```

The link can use the person just created. An existing link with the same
key remains one link. If billing already has a different owner, the outgoing
cardinality constraint refuses the entire mutation, including the upsert.

```graphql
mutation @branch(name: "review") @ifHead(commit: "01KJ0QQC8K6GY2SDRBYMBN9YDY") {
  updateService(key: {slug: "billing"}, set: {status: retired}) { nodes }
}
```

The key identifies billing. The singular update requires it to exist.
`@ifHead` protects the decision made from a previous read. For a set of
targets the caller must state the acceptable size of the set.

```graphql
mutation {
  updateServices(where: {name: {eq: "Legacy"}}, set: {status: retired})
    @expect(rows: SOME, max: 10) { nodes }
}
```

The mutation requires one to ten matches. Services already retired count
toward that limit. A single match by name could still be the wrong service.
Use the key when identity matters.

### Entry points and permissions

These are proposed entry points. Select the language explicitly and never
try a second parser after an error.

| Entry point | How the caller selects the language and operation |
| --- | --- |
| HTTP | `POST /graphs/{graph_id}/graphql` with `query`, optional `variables` and `operationName`. Keep the API contract header and normal authentication. |
| CLI | `omnigraph query` or `omnigraph mutate` with `--language graphql` or a `.graphql` source file |
| MCP | The separate `query` and `mutate` tools with `language: "graphql"` for source |
| Stored operations | One named operation per `.graphql` file, invoked by registered name and kind |

Authenticate and check graph admission before exposing diagnostics. Select
the operation by the GraphQL rules, requiring `operationName` for multiple
operations. Refuse a kind mismatch on any read-only or mutation-only entry
point before execution. HTTP dispatches by the selected operation. Apply the
limits, deadline and disconnect rules for that operation. Reject
conflicting context from the transport and the document.

A served query needs `read`. Introspection needs the same access as the
accepted schema. A served GraphQL mutation needs both `change` and `read`
on its target because even a key conflict can reveal stored data. Stored
calls additionally require `invoke_query` before lookup. The server derives
the actor from the credential. Engine policy checks still precede durable
effects. Direct reads retain the existing [policy boundary](../dev/contract.md#decisions).

### Answers and refusals

A successful read names its resolved commit. A mutation names the commit it
published, or returns `commit: null` if it published none. Result metadata
belongs in `extensions` so callers can select and alias data freely. For a
returned list cut by `first`, `more` identifies the response path and step
that omitted at least one item. Step numbers start at zero. Here `recent`
requested the newest title with `steps: [{orderBy: [{opened: DESC}]}, {first: 1}]`.

```json
{
  "data": {"services": [{"recent": [{"title": "Timeout"}]}]},
  "extensions": {
    "commit": "01KJ0QQC8K6GY2SDRBYMBN9YDY",
    "more": [{"path": ["services", 0, "recent"], "step": 1}]
  }
}
```

A [GraphQL request error](https://spec.graphql.org/September2025/#sec-Response-Format)
omits `data`. An execution failure returns `data: null` and `errors`, with
the response path when known. The operation fails as a unit. A missing
optional owner is ordinary data. No error returns a partly populated tree.

```json
{
  "errors": [{
    "message": "Declare $name as String! to compare it with name.",
    "extensions": {
      "code": "bad_request",
      "diagnostic": {"code": "NO_VANISHING", "expected": "String!"},
      "disposition": {"effects": "none", "action": "fix"}
    }
  }]
}
```

Keep the registered HTTP status. Put the shared code, diagnostic and
disposition in each error's `extensions`. A failed precondition has no
effects. A client losing the reply to an admitted write must report
`unknown` and `reconcile`. The write may still publish (`write:7`).

## Design

### How to choose an extension

GraphQL defines how to write, type-check and combine fields. A database
needs a vocabulary for computing them. **Put each decision where its scope
is visible and where the most specific check can enforce it.**

| Standard mechanism | Omnigraph use | Why it belongs here |
| --- | --- | --- |
| Fields and selection sets | Properties, links, `…Edges`, `…Totals`, `…Groups`, `…Changes` and mutation receipts | Each has a result type. Nesting and aliases say where each answer belongs. |
| Field arguments | `where`, `steps`, `hops`, `by`, `since`, keys and assignments | They determine the result or effect of one field. GraphQL checks their types and detects conflicting arguments on merged fields. |
| Input objects, enums, scalars and `@oneOf` | Comparisons, sort keys, alternatives and value domains | The generated schema can exclude illegal choices and expose the legal ones through introspection. |
| Directives | `@branch` and `@at` select the view. `@ifHead` and `@expect` assert preconditions. | They govern the operation or require it to fail. A successful assertion leaves the field's meaning intact. |
| Additional validation | Scope, bounds, safe inputs and cross-field rules | A type alone cannot say whether a preceding step established an order or a bound name is visible here. |
| Response `extensions` | Commit, cuts, ranking coverage and models used | A client needs these facts even when it selects no corresponding data field. |

For example, two fragments requesting `incidents` with different `steps`
under the same response name conflict under standard validation. A custom
`@first` directive would lose that check. To ask both questions, give them
different aliases. Omnigraph must check agreement on `@expect` itself.

### Generate the language from the accepted schema

The examples use this [property graph](../user/schema/index.md). The proposed
`@inverse` annotation names the field available from the other end of a link.

```pg
node Service {
  slug: String @key
  name: String @index
  status: enum(live, retired)
  tier: I32
  reviewed: Date?
  embedding: Vector(3)
}
node Person {
  slug: String @key
  name: String
  email: String?
}
node Incident {
  slug: String @key
  title: String
  status: enum(open, closed)
  opened: DateTime
}
edge OwnedBy: Service -> Person @card(0..1) @inverse("services") {
  @key(@src, @dst)
}
edge Affects: Incident -> Service @card(1..1) @inverse("incidents")
edge DependsOn: Service -> Service @inverse("dependents") {
  reason: String?
}
```

Here is part of the generated schema. A required value produces a non-null
output. A nullable date requires a missing-value policy in its comparison
input. A step permits exactly one operation.

```text
type Service {
  slug: String!
  reviewed: Date
  ownedBy: Person
  incidents(where: IncidentFilter, steps: [IncidentStep!]): [Incident!]!
  incidentsTotals(where: IncidentFilter, steps: [IncidentStep!]): Total!
}
input OptionalDateFilter { ifMissing: Missing!  eq: Date  lt: Date  gt: Date }
input IncidentStep @oneOf { where: IncidentFilter  orderBy: [IncidentOrder!]  first: Int }
```

Generate and cache this schema by accepted schema revision and generator
version. A rename can preserve identity while changing the public schema.
Introspection, validation and compilation use the same generated view.

- **Names.** Derive root collections from type names (`Service` becomes
  `services`) and use lower camel case for traversals. `@inverse("dependents")`
  names the reverse traversal of `DependsOn` without storing another edge.
  The default is `dependsOnIncoming`. `@card` constrains outgoing edges
  only. An upper bound of one yields an object, nullable if the minimum
  is zero. Reverse fields remain lists. A selected to-one field takes no
  `where`, `steps` or `hops`. Test it in the parent filter. This keeps a
  required object present and prevents a traversal from turning it into a list.
- **Encoding.** Reserve single-underscore system fields such as `_id`.
  Keep legal enum tokens unchanged except `true`, `false`, `null` and names
  starting with `__` or `_e`. Encode each exception and each invalid token as
  `_e` plus lowercase hexadecimal UTF-8 bytes. Thus `anti-pattern` and
  `anti_pattern` stay distinct. Include the original in the description.
  Refuse any remaining generated name collision within a GraphQL namespace
  with both origins. Never silently hide a property, link or type.
- **Values.** Use `Int` for `I32`. Give `U32`, `I64`, `U64`, `F32`, `F64`,
  `Date` and `DateTime` their own scalars. Both 64-bit integer types use
  canonical decimal strings in literals, variables and answers to survive
  JSON round trips. Check ranges, finite floats, dates, UTC millisecond
  precision and vector dimensions. Blob contents keep their dedicated API.

### One collection rule for projection, tests and totals

Start with the entities in scope, such as the incidents linked to **this**
service. Apply the field's `where` first, then each element of `steps` in
list order. GraphQL arguments and input object members have no semantic
order. A list of one-operation inputs makes order explicit and permits
repetition. Use the same typed collection in each of these contexts.

| Context | What consumes the collection |
| --- | --- |
| `incidents(...) { title }` | The selection projects each remaining incident. No matches gives `[]`. |
| `incidents: {steps: …, some: P}` | At least one remaining incident satisfies `P`. `none: P` means no such incident, including on an empty collection. |
| `incidents: {steps: …, exists: false}` | Tests emptiness. `exists: true` tests non-emptiness. A missing to-one target gives an empty collection for these tests. |
| `incidentsTotals(...) { count }` | Reduce the remaining incidents once for this parent. A filter or sort can consume exactly the same reduction. |

Choose exactly one of `some`, `none` and `exists` per link test. Predicates
in a single `some` must hold for the same child. Two separate `where` steps
on the parent can each have a `some` satisfied by different children. For
example, one dependency can be retired and another can lack an owner.
Sibling fields are independent, even when one ranks by open incidents and
another displays the total over all incidents.

- `where` conjoins its members. Ordinary comparisons keep true rows only.
  For a nullable property, `ifMissing` resolves the case of a missing
  stored value. `MATCH` accepts it and `SKIP` rejects it. A null supplied
  as a comparison operand is an error.
- `orderBy` takes a nonempty list of keys in priority order and replaces
  the previous order. Nulls sort first ascending and last descending.
  Break ties by canonical entity identity or the complete group key in
  ascending order, independently of the projected fields. Unordered lists
  promise no order.
- `first` takes a positive prefix of an ordered collection. Filtering
  preserves order. No optimizer may move a filter through a cut if doing
  so changes the answer. Every cutoff applies per parent occurrence.
- `hops` expands a list link before filtering targets. Follow one edge
  type in the named direction at shortest distance in a finite range
  `1 ≤ min ≤ max`. Above one hop the endpoints must have the same type.
  A direct self-loop reaches the start at one. A longer cycle cannot
  return it. A nearer target cannot qualify via a longer path.
- A node traversal returns each target once per start even for parallel
  edges. `dependsOnEdges { _id reason }` instead binds one edge per item,
  preserving parallel links and their properties. It has no multi-hop
  form. Counting these edges and counting the dependencies can differ.

### Search and ranking

```graphql
{
  matches: services(steps: [
    {search: {name: "billing"}}
    {first: 5}
  ]) { slug _score }
  similar: services(where: {status: {eq: live}}, steps: [
    {nearest: {embedding: [0.25, 0.5, 0.75]}}
    {first: 5}
  ]) { slug _distance }
}
```

`search` admits full-text matches and orders them by descending BM25.
Generate it only for eligible free-text node properties with a single-field
`@index` or `@key`. Refuse unavailable full-text search. `nearest` ranks
its input by ascending squared L2 distance and requires an immediately
following `first` to supply the candidate limit. A later `where` can remove
winners without replacement. Each ranking replaces the current order.
Break ranking ties by entity identity. `_score` and `_distance` expose
`F32` values from the last `search` and
`nearest` respectively on this list. A later sort reorders the rows with
their scores. Selecting a score without its ranking is an error.

Keep the [search contract](../user/search/index.md#what-a-ranked-read-reports).
`extensions.ranking` reports the function, order and actual `exhaustive`
flag for each ranked list by response path and step. Returned distances
are exact even when a nearer candidate may have been missed. `more`
reports known cuts in the evaluated stream. Its absence cannot establish
exhaustiveness. Scope ranking to returned collections in this proposal.
Refuse search inside predicates, aggregate inputs and write targeting,
where omitted candidates could silently change a truth value or a count.

### Use models where they help

Two kinds of model are useful here. A **regular LLM** writes text. A
**decision model**, such as [Jev](https://docs.typesafe.ai/models.md), only
chooses. It returns a probability for yes, or for each label in a list.
Those answers have types, so they fit a typed query.

| When | Regular LLM | Decision model |
| --- | --- | --- |
| Before the query | Write the GraphQL. The schema and the typed refusals guide it. | Pick one stored operation from a list. |
| Inside the query | `quote` a passage from each text. | `judge` yes or no, or `classify` into labels, for each text. |
| After the query | Explain the answer to a person and cite `_id` and commit. | Decide whether an answer is good enough to act on or needs review. |

Only the middle row changes Omnigraph. An agent can do the rest with the
answers it already gets. The test for the middle row is the same as for any
other step: use it when there is too much text for the agent to read.

A model call is one more step in the plan, as in
[Quail](https://github.com/fsdatalab/quail). The database does the cheap work
first and the model reads what is left. Links help here. "Open incidents on
services Ann owns that customers noticed" needs a model only for the last
condition.

| Step | Adds to each item | Model |
| --- | --- | --- |
| `judge` | `_probability` of yes. `atLeast` keeps the items at or above it. | Decision model, or an LLM that reports probabilities |
| `classify` | `_label`, one of `into`, and its `_probability` | The same |
| `quote` | `_quote`, a passage with its property and position, or null | Regular LLM |

- **Fixed input.** `read` names string properties of the item. The model
  sees their text and the question, and nothing else from the graph.
- **Fixed output.** Refuse an answer outside `into`. Refuse a quote that is
  not in the text word for word. There is no step that writes free text. The
  agent can write a summary itself from a small answer.
- **Bounded.** `atMost` is required and counts the items that reach the step
  as written. The planner may ask about fewer. It can apply a later stored
  filter first, stop once `first` is full and ask once for equal texts.
- **Whole or refused.** If a model call still fails after bounded retries,
  refuse the operation.
- **Placement.** Allow these steps on returned lists, and `_label` in `by`.
  Refuse them inside link tests, totals and write targeting, like `search`.
- **No direct writes.** To act on a judgement, read first and then write by
  key with `@ifHead`. To keep one, save it as an ordinary property together
  with the model and version.

The operator binds names such as `decision` to providers in
`cluster.yaml`, next to the [embedding provider](../user/search/embeddings.md).
Nothing is bound by default. Pin an exact model version and refuse an alias
that the provider can move. Text leaves the server and calls cost money, so
require a separate `use_model` permission.

**A model answer is not a fact.** One
[study](https://arxiv.org/abs/2611.11480) found that only 66% of the pairs
Jev scored above 0.9 were relevant. Choose `atLeast` from labelled examples
of your own, and repeat that when the version changes. Use the database for
counts and dates, which TypeSafe lists among
[Jev's weak points](https://docs.typesafe.ai/model-jaggedness.md). Stored text
can also try to steer the model.
[Scale](https://labs.scale.com/blog/to-jev-or-not-to-jev) reports that such
text reversed up to 49% of correct verdicts across models of this kind. This
is why a judgement cannot select a write.

**Repeating a read.** The same question can get a different answer. Save each
answer under the model version, question, labels and exact text, and reuse it.
Saved answers are a cache and not part of the graph. If one is lost, a repeat
can differ. `extensions.models` therefore reports, for each step, the exact
model, the number of items and how many answers were reused.

### Reductions and groups

`…Totals` preserves its parent. `count` returns the number of items as `I64`.
`sum` and `avg` return `F64` for numeric inputs. `min` and `max` preserve
the ordered property type. Property reductions skip nulls. With no values
they return null, while an empty collection has count zero. The input is
explicit wherever a reduction is used. For example,
`incidentsTotals: {where: {status: {eq: open}}, count: {gt: "2"}}`
tests a service. The same filter and `by: {count: DESC}` rank services.

`…Groups` changes the unit of the answer. Filter input items with `where`,
partition by the nonempty tuple of `true` leaves in `by`, compute reductions
per group, then apply group `steps` such as `orderBy` and `first`. Order
key components by canonical field path for tie-breaking. Every input
contributes to one group. Key paths may follow only to-one links.
A missing link gives a null key, and null keys group together. Empty input
yields no groups. Project only grouping values, reductions and properties
determined by a complete declared key at the same path. Thus grouping by
owner slug permits owner name, while grouping by name alone forbids slug.
Use a generated group result type and check the merged selection against
`by`. Never pick a representative row to fill an ungrouped field.

### Compare values across a traversal

Ordinary filters compare a property with a supplied value. To compare two
items, `_as` binds the current item and `_expr` builds a typed comparison.
This finds services with at least one dependency whose tier number is higher.

```graphql
query RiskyDependencies($app: ServiceRef, $dep: ServiceRef) {
  services(where: {
    _as: $app
    dependsOn: {some: {
      _as: $dep
      _expr: {int: {
        left: {service: {of: $dep, get: tier}}
        op: GT
        right: {service: {of: $app, get: tier}}
      }}
    }}
  }) { slug tier }
}
```

GraphQL variable declarations give references a name and a type checked
against the graph. The `ServiceRef` variables here are **symbols**. They
take no runtime value. Preserve their syntax before coercion can erase an
omitted variable. Reject literals, defaults, supplied values (even null)
and attempts to transport a reference inside an input variable. The binding
covers its filter and nested tests, regardless of input member order.
No duplicate bindings, shadowing, sibling capture or escape through a
fragment. Regular variables remain ordinary parameters. Compare only
compatible domains with explicit typed conversions. Nullable operands
require an explicit `ifMissing` choice for the comparison.

### Resolve a view and its history

`@branch(name:)` selects an existing branch for a read or write. Without
a selector a read uses the head of `main` and a write targets `main`.
`@at` is query-only and takes exactly one non-null selector. Time lookup
uses the selected branch, defaulting to `main`.

- `@at(commit:)` addresses a snapshot directly and excludes `@branch`.
  Check `read` on the commit's recorded branch, including for an addressable
  proposal or unattached snapshot.
- `@at(time:)` captures the authorized branch incarnation and head once.
  Follow its published first-parent history, including inherited history
  and excluding merge side paths. Choose the greatest recorded creation
  time at or before the cutoff, breaking ties nearest the captured head.
  Timestamps may run backwards. Stopping at the first eligible commit
  can give a wrong answer.
- Check access to each inspected commit's authoring branch before revealing
  history. Refuse if no candidate qualifies, missing history or a work limit
  prevents proving the choice, or the winning snapshot is unavailable.
  Never substitute the next available commit.

A proposal created at 09:00 and published at 11:00 can win a later lookup
for 10:00. The selector answers a question about recorded timestamps on
today's lineage. It cannot reconstruct what a reader saw at 10:00.

Validate historical reads through today's accepted schema (`read:3`).
Check all referenced types, properties and links, including hidden filter,
order and group inputs. Refuse added, renamed, dropped or recreated
references and incompatible type, nullability, enum or cardinality changes.
A stable id alone cannot justify promising a required field for old rows
where it was nullable.

`…Changes(since:)` is the existing [endpoint comparison](../user/branching/changes.md)
from the supplied commit to the operation's pinned target (`read:6`).
Authorize and pin both endpoints, even across branches. Retain schema and
retention refusals. Classify changes by complete logical row and endpoints
before projection. An insert has only `after`, a delete only `before`, an
update both. Images expose values and endpoint ids without live traversals.
A projection can show equal values on an update. Use the change feed for
intermediate commits (`read:5`).

### Validate and collect the operation

Parse and validate the complete document against the generated schema.
Keep literal and variable presence, coerce ordinary variables, defaults
and arguments, and check the resulting inputs again **on every invocation**.
A non-null `ServiceFilter!` variable can still contain `{}` or
`{slug: {eq: null}}`. Reject invalid predicates recursively, including
inside lists, relationship tests and stored operations. Validate every
ordinary variable used as a predicate or as the member of a OneOf input
as non-null at its declaration. An omitted member must never remove a
condition. A filter containing only `_as` has no predicate and is invalid.

| Check | What it prevents |
| --- | --- |
| `NO_VANISHING` | An omitted or nullable predicate variable, null operand, empty filter, empty logical list or comparison containing only `ifMissing` silently broadening a selection |
| `ONE_KEY` | Zero, multiple or null choices in a step, order term or other exclusive input. Check [OneOf](https://spec.graphql.org/September2025/#sec-OneOf-Input-Objects) before and after coercion. |
| `FIRST_NEEDS_ORDER` | Cutting an unordered collection, including inside a predicate |
| `NAME_SCOPE` and `NAME_HAS_NO_VALUE` | A reference escaping its binding or acquiring a caller-supplied value |
| `SCALAR_FORMAT` | Lossy integers, invalid dates or vectors of the wrong dimension |
| `BOUNDS` | Reversed hop ranges, nonpositive limits or contradictory cardinality bounds |

Follow [field collection](https://spec.graphql.org/September2025/#sec-Field-Collection)
through fragments, type conditions, `@include` and `@skip`. Merge active
selections by response name at each scope. Identical occurrences run once.
Two aliases are two fields. All active copies must agree on `@expect`,
including its presence and coerced arguments. Only read collections and
root mutation fields accept `@expect`. Only mutations accept `@ifHead`.
Check these rules and all active field inputs before executing any field.

### Guard one mutation before publication

`@expect(rows:, max:)` accepts `ONE` (1), `OPTIONAL` (0 or 1), `SOME`
(at least 1) or `MANY` (any count). `max` adds an inclusive ceiling.
On a read collection it checks the result after all steps, separately for
each parent. After `first: 1`, `ONE` proves existence only. On a write
it checks the **distinct direct targets of that collected field** before
assignment or cascade. An unchanged match counts.
Two aliases expecting one each must reject zero plus two. An
operation-wide count cannot distinguish that case from one plus one.

| Operation | Identity, effect and guard |
| --- | --- |
| `insert` | Create one new entity. Refuse an existing identity. |
| `upsert` | Require the complete declared key and all required values for creation. On a match patch only supplied values. |
| Singular `update` or `delete` | Require a complete declared key, or `_id` on an unkeyed type. Exactly one must match. The caller cannot weaken this guard. |
| Plural `update` or `delete` | Require a nonempty typed `where` and an explicit `@expect`, even when the caller intends `MANY`. |
| `link` | Resolve both endpoint keys to exactly one node each. Upsert one edge keyed by the pair. A conflicting owner fails cardinality. |
| `unlink` | Address that same edge. Absence counts zero and is allowed by default (`OPTIONAL`). `ONE` requires its presence. |

An insert, upsert or link addresses one intended identity even on creation.
Offer `link` and `unlink` only when both endpoint types have declared keys
and the edge key is exactly `@key(@src, @dst)`. For parallel edges, use
ordinary edge writes and preserve each edge's identity.

Assignments are constants per invocation. Omission preserves a value on a
patch, null clears a nullable property, and `clear` lists nullable properties
to clear explicitly. Reject an empty update, overlap with `set` and changes
to a key.

Execute one typed mutation in collected root order. Inserts, upserts,
updates and links see earlier staged rows, including when filtering through
links or resolving endpoints. Deletes and unlinks all select from the
starting snapshot. Refuse mixing these two modes. Validate endpoints,
cascades and final cardinalities over the complete change. Today's
[row filters](../user/mutations/index.md#statements) cannot select through
links. Enable those predicates only when the engine can evaluate them
against the correct staged view.

The engine must bind each guard to its field's target set inside the same
write attempt. The receipt's `nodes` or `edges` reports how many direct
entities the field changes relative to its input view. Cascades are excluded.
Overlapping deletes each report their own selection against the starting view.
Check every guard before the single publication. A preliminary read can
race a second match. A check on a published receipt arrives too late.

Compare `@ifHead(commit:)` at publication and verify the captured branch identity.
On a retry take a fresh accepted view, recheck authority under the admitted
policy, rebind to the schema and repeat selection and all guards. Keep
request constants fixed. Refuse a stale named head or a recreated branch.
Keyed writes prevent duplicate identities but supply no request identity
(`G7`). Replaying a patch after another edit can overwrite it.

### Compile once and assemble the tree

The proposed `omnigraph-graphql` crate owns generation, validation and
translation. It has no storage access. It lowers the collected operation
to typed scans, traversals, filters, correlated tests, reductions, sorts,
cuts, ranks and guarded writes. The planner sees these together with the
response shape. There is no query text generation or resolver per object.
A missing typed operation is implementation work and blocks that feature.

Use [query shredding](https://arxiv.org/abs/1404.7078) to keep relational
execution flat. Compile a bounded set of flat subplans from the collected
list fields. Join to-one projections into the parent where safe. Execute
each child plan for a batch of parents without joining sibling lists to
each other. More parents can mean more data and batches, never one new
plan or resolver call per row.

Carry a parent **occurrence** and child ordinal on the rows until assembly.
If A reaches D through both B and C in two nested selections, D appears
under each. Its children must attach to both occurrences in the requested
order. A map keyed only by D's id loses this distinction. A single bounded
`hops` traversal from A instead returns D once. Aliases have separate
occurrences, even if the planner shares work.

Hold the accepted read view through assembly, plus the explicit comparison
endpoints for `…Changes`. Charge one operation budget for document size,
fragment expansion, depth, aliases, plan work, memory, history, output
occurrences and encoded bytes. Check expansion before materializing it.
A hundred individually small fields can together exceed the budget.
Refuse before sending any data. Bound and validate mutation receipts before
publication so a formatting or size error cannot masquerade as a rollback.

### Contract changes

On acceptance, update the [contract](../dev/contract.md) before shipping.

| Statement | Decision for GraphQL |
| --- | --- |
| E6, `D9` | Project the shared failures into GraphQL errors and require read access for served mutations. Other entry points keep their policy scope. |
| `read:1`, `D10` | Return trees with separate target and edge multiplicities. Require a total order for cuts, including group ties. |
| `read.sees`, `read:3`, Commit and the time boundary | Add selection by recorded time and compatibility checks through today's schema. Keep the current rename refusal (`D18`). Neither publication time nor business validity (`D22`) follows from the timestamp. |
| `read:4` | A rank acts on the input at that step. Filters after its cut do not refill the list. Preserve search coverage reporting. |
| `read:11` and E6 | Add model answers to the values that come from outside the commit. Require `use_model` for them. |
| `write.sees`, `D3` and new write rules | Allow a named head on GraphQL mutations. Test each field inside the publishing attempt. Define links by the declared edge key. |

These decisions are scoped to this language. They do not settle the broader
open questions or close the existing search, no-op publication and retry
gaps (`G3`, `G6`, `G7`).

## Invariants

The [architectural invariants](../dev/invariants.md) apply unchanged.

- **1, 6, 7, 9 and 12.** Use accepted identities and typed plans. Lance
  owns dataset versions and indexes. No parallel catalog, history store,
  text-built predicates, inline index rebuild or dependence on layout.
- **2–5 and 10.** Authorize each protected view. Stage unreachable effects
  using the existing writer and publish once through `__manifest`. Never
  acknowledge a field independently or open a fresh head for a child.
- **8, 11 and 13.** Bound the whole operation, retain typed failures and
  test the public answer, publication boundary and work separately. No
  silent truncation, partial tree or eager product of sibling lists.

## Compatibility and reversibility

Ad hoc GraphQL adds a language and HTTP route without changing graph storage
or existing routes. Disabling it leaves `.gq` and the accepted graph usable.
New edges may carry `@inverse` metadata. Existing schemas work with derived
reverse names. The current migration planner does not generally allow
changing annotations on accepted edges. Adding or changing `@inverse` there
requires explicit migration support and revalidation of stored operations.

Stored queries cross a separate durable boundary. The cluster currently
persists `{digest}.gq` and can quarantine a graph on a parse failure.
Version the stored resource and include its language in its identity,
digest, deployment, activation, backup and recovery. Read legacy entries
as `.gq`. Require incompatible readers to refuse the format before use.
Until upgrade and downgrade tests pass, support source requests only.
After persistence, rolling back requires migrating or removing incompatible
stored operations and restoring a compatible cluster format.

## Alternatives

- **Keep the current language as the only front end.** This costs least.
  Adding tree construction there would still leave Omnigraph responsible
  for editor, validation and client tooling. Two front ends cost ongoing
  compatibility tests and a shared typed execution boundary.
- **Resolve fields independently.** This simplifies a small server.
  Coordinating per-parent cuts, one read view and atomic mutation guards
  would still require planning across fields.
- **Add grammar or infer intent from projections.** Dedicated syntax can
  shorten comparisons. Implicit grouping saves a `by` argument. The first
  costs standard tooling and the second lets a fragment change a count.
- **Carry nested values through every operator.** This simplifies output
  assembly at the cost of defining nested behavior throughout the planner.
  Flat subplans concentrate that work in collection and assembly.

- **Leave every judgement to the agent.** This works for tens of items.
  Thousands of texts would have to pass through the agent first.
- **Let a model write text inside the query.** Nothing can check the result,
  and it would sit beside stored facts. The agent can write it afterwards.

The proposed vocabulary has limits. It cannot express arbitrary correlated
subqueries, set inclusion between two dependency lists or a single total
across two to-many links that retains parents with no matches. Grouping
incidents by owner omits owners with none. General path algorithms, window
functions, subscriptions and federation are outside this decision.

## Evidence and tests

An external prototype reported agreement on 64 earlier validation cases
(27 accepted and 37 refused) and generated schemas for seven graphs.
The largest generated schema ran to about 6,000 lines. Provide a compact
guide to the patterns alongside introspection for editors and clients.

The revised examples pass standard document validation against a hand-written
schema. That checks their shape only. There is no end-to-end GraphQL
translator in this repository.

A focused check of `apollo-compiler` 1.34.0 rejected an undeclared `@oneOf`.
Declaring a custom directive let invalid two-key literals and variables
through and did not supply `__Type.isOneOf`. `graphql-core` 3.3.2 rejected
both and exposed the introspection flag, but accepted a nullable variable
declaration for a OneOf member at document validation. Check
[variable declarations](https://spec.graphql.org/September2025/#sec-All-Variable-Usages-Are-Allowed)
independently. Require a conforming front end or an explicit compatibility
layer covering validation, coercion **and** introspection.

Use the [existing test owners](../dev/test-ownership.md). Each phase
requires all applicable cases to pass.

| Owner | Required evidence |
| --- | --- |
| Front end and compiler | Check every example, enum escapes, lossless scalar round trips, null and omitted variables, nested empty filters, symbols, fragments and conflicting directives. Exercise every extra check with a case standard validation alone accepts where applicable. |
| `omnigraph-gqt-core` and `omnigraph-gqt/cases` | Compare complete typed, ordered trees and errors to independently computed results on small graphs. Include empty lists, equal names, ties, parallel edges, diamonds, aliases and filters on either side of a cut. Adding a sibling or display field must leave prior counts unchanged. |
| Engine `writes.rs` and `failpoints.rs` | Prove one publication for a changing success and zero for any refused guard. Distinguish 0 + 2 from 1 + 1. Race a second match and a moved head, test staged endpoint lookup, cascades, unchanged matches and lost acknowledgements. |
| Engine `schema_apply.rs`, `search.rs` and `integration/changes.rs` | Exercise incompatible history, reclaimed winners, equal and skewed timestamps, late proposals, fork and merge ancestry, reverts, coverage and unavailable search. |
| Server `auth_policy`, `data_routes`, `mcp`, `openapi` and CLI `cli_data` | Deny wrong-kind writes and unauthorized endpoints without effects or data leakage. Verify operation selection, response paths, limits, dispositions and API contract. |
| Cluster, `omnigraph-formats`, server `stored_queries` and `boot_settings` | Restart and restore mixed languages. Refuse unknown formats before activation. Exercise rollback and legacy stores. |
| Model steps, in the compiler, engine and server owners above | Use a mock provider with fixed answers. Refuse too many items, unknown labels, altered quotes, moving aliases, missing permission and every banned placement. Show that a repeat reuses its answers and that a failed call returns no data. |
| Benchmarks and DST | At fixed query shape, increasing parent count must not increase logical subplan count. Measure rows and peak bytes for sibling fan-out. Verify shared limits and account for changed storage operations in the cost golden. |

Reuse the existing [Lance 15.0.0](../dev/lance.md) integration for pinned
reads, detached writes and search under the [compatibility fences](../dev/lance-fences.md).
Graph lineage, field cardinalities and response assembly belong to Omnigraph.

## Rollout

1. **Opt-in reads.** Prove the front end and tree plan. Enable selections,
   filters, ordered steps, traversals, totals, groups, references, `@expect`,
   `@branch` and `@at(commit:)`. Omit unsupported fields from the schema.
2. **Guarded mutations.** Enable writes only with staged selection,
   per-field guards, policy checks, `@ifHead` and one publication.
3. **Ranking and history.** Enable search once coverage and cut reporting
   pass. Independently gate `@at(time:)` and `…Changes` on bounded history,
   authorization and endpoint tests.
4. **Stored operations.** Enable persistence after format, restart and
   downgrade checks. Keep explicit language selection for source.
5. **Default.** Document GraphQL first, update the CLI, MCP, examples and
   skill together and announce the default change. Preserve explicit
   `.gq` use. Removal would need a separate decision.

6. **Model steps.** Independent of the default. Start with `judge` and
   `classify` after phase 3, then `quote`. Before enabling them, measure
   wrong answers on labelled examples, including text that tries to steer
   the model.

Move `implementation` to `in-progress` with the first implementation,
`partial` when the preview ships and `complete` after the default changes.

## Unresolved questions

None beyond the evidence gates in `blocked_on`.

## Decision log

- **2026-12-27** — Initial proposal.
- **2026-12-27** — Review made grouping explicit, applied ordered steps
  inside link tests, separated identity from cardinality and placed guards
  inside publication attempts. It also specified snapshot time, response
  metadata and the compatibility gate for stored operations.
- **2026-12-27** — Added `judge`, `classify` and `quote` as separate, opt-in
  model steps. No step writes free text and none can select a write.

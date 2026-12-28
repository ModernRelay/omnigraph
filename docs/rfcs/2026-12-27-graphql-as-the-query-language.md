---
rfc: "2026-12-27-graphql-as-the-query-language"
title: "GraphQL as the query language"
track: maintainer
status: draft
implementation: not-started
authors:
  - Andrew Altshuler (@aaltshuler)
created: 2026-12-27
updated: 2026-12-28
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - Demonstrate OneOf validation, coercion and introspection on the chosen front end.
  - Demonstrate ordered, per-parent results and atomic per-field guards on the engine.
---

# RFC: GraphQL as the query language

## Summary

GraphQL becomes Omnigraph's only query language. GQ is retired once its stored
queries are converted or rewritten.

**GraphQL is the database language, not an API layer in front of one.** Each
graph's accepted `.pg` schema generates the types that define its valid questions
and changes. Omnigraph defines what each one means, and compiles the whole request
into one plan at one graph version.

The reason is correctness. Agents write queries that nobody reviews and act on
answers that nobody checks. **The language is therefore a correctness mechanism.**
It makes wrong questions hard to write and refuses ambiguous ones.

| Changes | Stays |
| --- | --- |
| Query text, parser and type checker | Storage, branches, commits and policy |
| Answers are trees instead of flat rows | The typed plan and the engine, extended with limits for each parent, tree assembly and a guard for each written field |
| HTTP, CLI, MCP and stored queries take GraphQL | |

**Proposed [contract](../dev/contract.md) impact.** Keep E1–E5, E7,
`read:2`, `read:5–6`, `read:10–12`, `write:1–3`, `write:6–7` and `schema:1`.
Extend E6, `read.sees`, `read:1`, `read:3–4`, `write.sees` and the time boundary.
Clarify [Not promised](../dev/contract.md#not-promised).
Add per-field write guards and a way to ensure a link exists on a branch.
Close `D25` and `G14`. See [Contract changes](#contract-changes) for the scope of these decisions.

## Motivation

### What agents lack

SQL, Cypher and GQL rely on a person to supply five things. An agent does not
supply them.

| The person supplies | With an agent | Moves to |
| --- | --- | --- |
| Knowledge of the data | It sees names and types, and guesses which values repeat or are missing | The vocabulary generated from the schema |
| Intent | It stays in the prompt. Nothing compares it with the query | Expectations in the request, checked by the engine |
| Doubt about a strange result | Zero rows is taken as the answer | Refusals, stated expectations and evidence in the answer |
| Review | Nobody reviews thousands of queries | Validation before execution |
| Memory | Each session starts without it | Past states and changes in the language |

### Wrong queries run

Most wrong queries raise no error.

- **SQL.** In [one study](https://arxiv.org/html/2503.11984v2), 98.8% and 98.7% of
  a model's errors on two benchmarks were semantic: valid queries with the wrong
  meaning.
- **Cypher.** In a [2026 benchmark](https://arxiv.org/html/2602.11745v2), queries
  from six large models parsed 95% to 97% of the time and were right 48% to 54% of
  the time.
- **Review.** A [direct review by a model](https://doi.org/10.14778/3836663.3836721)
  accepted 77.5% of wrong queries.
- **Explicit errors.** In [1,920 trials](https://arxiv.org/abs/2610.10062) with
  injected tool faults, agents treated the failure as a problem in 91.3% of cases
  after an error, and in 58.8% after a plausible wrong value.

**Design goal: turn a plausible wrong answer into an explicit refusal.**

We ran seven common mistakes on a small service graph, in SQLite and in GQ on
Omnigraph 0.18.1. SQLite is a permissive engine and reported none. GQ refused two.

| Mistake | SQLite | GQ today | Proposed behavior |
| --- | --- | --- | --- |
| Join three incidents and four dependencies, then count the incidents | 12 | 12 | 3, whatever else is selected |
| Spell `active` without the `i` in a status test | Nothing | Nothing | Refused by the generated enum |
| Ask for services not reviewed since January | Leaves out the one never reviewed | Leaves out the one never reviewed | Refused until the author says what a missing date means |
| Put no link between two types | All 15 pairs | All 15 pairs | Cannot be written. Links are fields |
| Take the first two with no order | Two arbitrary rows | Two arbitrary rows | Refused |
| Test for equality with null | Nothing | Refused | Refused. The test is `isMissing` |
| Compare a number with a word | Nothing | Refused | Refused |

An agent reads "nothing" as "no matches". The
[wrong-answer test](#wrong-answer-test) checks the last column.

### Questions agents ask

These come from the [workload](../dev/workload.md).

| Work | A real question | In the language |
| --- | --- | --- |
| Look up | "Everything about billing: its owner, incidents and dependencies" | A nested selection |
| Find | "Have we seen an error like this? Only open ones" | `where` on status, then `rank` by text or vector |
| Count and rank | "Which five services have the most open incidents?" | `…Totals`, `…Groups` |
| Find gaps | "Which services have no owner, or were never reviewed?" | `exists: false`, `isMissing` |
| Trace impact | "What breaks if the payments database goes down?" | Reverse links, `hops` |
| Read many texts | "What caused last quarter's incidents?" | [Future development](#future-development) |
| Look back | "What had we recorded by 1 March? What changed since I looked?" | `@at`, `…Changes` |
| Record | "Remember that Ann owns billing" | `upsert`, `link` |
| Change safely | "Retire this service, only this one, and only if nothing changed since I read it" | A key, `@expect`, `@ifHead` |

**Scope rule:** the language covers what an agent cannot do from a small answer.

| In the language | Left to the agent |
| --- | --- |
| Filter, count and rank large data | Arithmetic on returned values, including running totals |
| Follow links | Combining two answers |
| Search by text or meaning | Formatting and prose |
| Guarantee writes against concurrent changes | |

## Why GraphQL

### The language to build on

This is a choice of foundation. Every question and every change that an agent makes
passes through the query language, so it is the one place where all of them can be
checked before they run. The best foundation is the language that can check the most.

| A language for agents needs | SQL | Cypher and GQL | GQ | GraphQL as defined here |
| --- | --- | --- | --- | --- |
| Links in the language | No. Joins are written by hand | Yes | Yes | Yes, as generated fields |
| Unknown names refused | Yes | Cypher returns null. In GQL it depends on the graph type | Yes | Yes, by the standard validator |
| An explicit rule for missing values | No. They are dropped silently | No. They are dropped silently | No. They are dropped silently | Yes. The author decides |
| Answers that keep entities apart | No. Flat rows | Flat rows, nested by hand | No. Flat rows | Yes. A tree |
| Room for exact rules | Only by breaking its own | Only by breaking its own | With new grammar | Yes, in types, arguments and directives |
| Independent tools | Many | Some | None | Many |

**GraphQL is the only candidate that can meet every requirement.** Four properties make
this possible: the schema defines the language, the result shape expresses intent, the
specification leaves the meaning open, and the whole request can be compiled as one plan.

### The schema defines the language

The `.pg` schema generates the words that a request may use.

| In the schema | In the language |
| --- | --- |
| `node Service` | `services` |
| `edge DependsOn` | `dependsOn` and `dependents`, on services only |
| `status: enum(live, retired)` | Two legal values in a status filter |
| `reviewed: Date?` | A filter that requires a rule for missing dates |
| `slug: String @key` | An exact way to address one service |

Many wrong questions therefore cannot be written. The standard GraphQL validator
refuses unknown names, wrong types, illegal enum values and missing decisions, and
gives the line and column. Omnigraph adds the
[checks](#validate-and-collect-the-operation) that types cannot express.

### The shape of the result expresses intent

A service has three incidents and four dependencies. A flat join gives twelve
rows, and counting the incidents in them gives twelve. A tree keeps the two lists
apart.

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

- Each list belongs to its service. Selecting `dependsOn` leaves `count` at three.
- Each limit belongs to one field. With a fourth incident, `recent` still has
  three items and `count` becomes four.
- A condition on the parent, a condition on a child list and a count each have
  their own place.

In [one study](https://arxiv.org/abs/2611.29009) of eight agents, joins that
multiplied rows caused errors in 18.4% of baseline runs.

### Omnigraph defines the meaning

The GraphQL specification defines syntax, types, validation and field collection.
It does not define what a filter keeps, what a count counts, what a traversal
reaches or what a mutation commits. Omnigraph defines these exactly and keeps
standard syntax and tools.

SQL and Cypher fix their own rules for nulls, duplicates and order. A stricter
version would look the same and behave differently.

Habits from other GraphQL servers fail validation. `edges { node { … } }`,
`first: 10` as an argument, `order_by` and `_eq` do not exist in the generated
schema.

### The whole request is one plan

GraphQL does not require one database call for each field. Omnigraph compiles the
complete request, so the planner can:

- filter the services first
- fetch the incidents of many services together
- stop at three incidents for each service
- apply one snapshot and one budget
- check every write precondition before publishing

### What GraphQL lacks

Schema validation alone is not enough. In
[one test](https://arxiv.org/html/2611.19982v1), 85.7% of a model's GraphQL queries
fit the schema and 58.4% matched the expected query. Exact matching is strict, so
some of the others may be correct.

| A database needs to | Standard GraphQL | Here |
| --- | --- | --- |
| Filter, sort and limit | Undefined. Each server invents its own | One definition, generated for each type |
| Say which step comes first | [Arguments have no order](https://spec.graphql.org/September2025/#sec-Language.Arguments) | `steps`, a list that runs in order |
| Count, total and group | Undefined | `…Totals` and `…Groups` with reductions such as `countDistinct` |
| Follow a link several times | Write out each level | `hops` |
| Compare two items | Not possible | Names and `_expr` |
| State what should come back | Not possible | `@expect`, keys and `@ifHead` |
| Keep a condition the author wrote | A variable that is not sent removes its argument | `NO_VANISHING` refuses the request |
| Answer fully or not at all | Can return part of the data beside an error | `data` or `errors`, never both |

The costs:

- Requests are longer.
- The generated schema is large, so agents use a [guide](#agent-guide).
- Comparing two linked items takes several lines.
- Omnigraph still has to write the schema generator, its own checks and the translation.

## Principles

These rules also decide questions that this RFC does not cover.

1. **Agents are the main user.** Success means fewer plausible wrong answers and
   at least as many completed tasks.
2. **A wrong question does not run.** Types enforce what they can, and checks refuse
   the rest before execution with the place, the reason and the fix. Normalise a
   difference in spelling. Refuse a difference in meaning.
3. **Nothing important is silent.** Missing values, order, duplicates, direction and
   cuts are written in the request, refused, reported in the answer or listed under
   [Defaults](#defaults).
4. **Authors state what they expect.** The engine checks the count, the identity and
   the base commit. A mismatch fails the request.
5. **The shape is part of the meaning.** Each object is one entity, each list belongs
   to its parent, and adding a field never changes the rest of the answer.
6. **One request, one meaning, one plan.** Typed steps define the answer, whether the
   request runs locally, from storage or over HTTP. The planner changes only how the
   answer is found.
7. **An answer carries its evidence.** It gives its commit, its clock reading if used,
   its cuts and its ranking coverage. It arrives whole or not at all.
8. **The database does what the agent cannot.** The
   [scope rule](#questions-agents-ask) decides what belongs in the language.
9. **Facts and judgements stay apart.** A write selects its targets from stored facts
   and explicit inputs, never from a model's judgement in the same request.
10. **Extend the standard, never fork it.** Every request parses and validates in a
    conforming, unmodified GraphQL implementation.

## User and operational behavior

The examples use a small graph of services, the people who own them and the
incidents that affect them. The [schema](#generate-the-language-from-the-accepted-schema)
is in the design section.

### Filter a service and its incidents separately

```graphql
{
  services(where: {
    reviewed: {compare: {lt: "2026-01-01", ifMissing: MATCH}}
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

### Test for a missing value directly

```graphql
{
  neverReviewed: services(where: {reviewed: {isMissing: true}}) { slug }
  reviewedSinceJanuary: services(where: {
    _not: {reviewed: {compare: {lt: "2026-01-01", ifMissing: SKIP}}}
  }) { slug reviewed }
}
```

The second list contains only services with a review date on or after
January 1. A missing date leaves the comparison unknown. Negating it still
gives unknown, so the service stays out of the list.

### Test the newest linked item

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

### Read history and compare two states

```graphql
query @branch(name: "review") @at(time: "2026-03-01T00:00:00Z") {
  services(where: {slug: {eq: "billing"}}) { status ownedBy { name } }
  serviceChanges(since: "01KJ0QQC8K6GY2SDRBYMBN9YDY") {
    op before { status } after { slug status }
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

The link can use the person just created. If the link exists it stays
unchanged. If billing already has a different owner, the outgoing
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

### Ensure a link or add a parallel edge

`DependsOn` has no key. Two callers can both ensure that billing depends
on the ledger without creating a duplicate on the same branch.

```graphql
mutation {
  linkDependsOn(
    from: {slug: "billing"}
    to: {slug: "ledger"}
    onCreate: {reason: "settlement"}
  ) { edges }
}
```

Starting from no edge, the first call creates one. A repeat preserves its
id and reason and reports zero changed edges. To record a second reason
as a separate edge, ask for a new identity explicitly.

```graphql
mutation {
  insertDependsOnEdge(
    from: {slug: "billing"}
    to: {slug: "ledger"}
    values: {reason: "audit"}
  ) { edges }
}
```

Now the pair is ambiguous. Both `linkDependsOn` and `unlinkDependsOn`
refuse it. Read `dependsOnEdges { _id reason }` and use
`deleteDependsOnEdge(_id: "e17")` to remove just the chosen edge.

### Entry points and permissions

These are the entry points after the cutover. During the preview the caller
selects GraphQL explicitly, and no door tries a second parser after an error.

| Entry point | How the caller sends an operation |
| --- | --- |
| HTTP | `POST /graphs/{graph_id}/graphql` with `query`, optional `variables` and `operationName`. It replaces `/query` and `/mutate`. Keep the API contract header and normal authentication. |
| CLI | `omnigraph query` or `omnigraph mutate` with inline source or a `.graphql` file |
| MCP | The separate `query` and `mutate` tools, which take GraphQL source |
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
| Directives | `@branch` and `@at` select the view. `@ifHead` and `@expect` assert preconditions. `@now` binds a variable to the engine clock. | Each applies at its declared scope. The variable declaration tells the caller which input the engine owns. |
| Additional validation | Scope, bounds, safe inputs and cross-field rules | A type alone cannot say whether a preceding step established an order or a bound name is visible here. |
| Response `extensions` | Commit, request time, cuts and ranking coverage | A client needs these facts even when it selects no corresponding data field. |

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
input OptionalDateFilter @oneOf { isMissing: Boolean  compare: DateComparison }
input DateComparison { ifMissing: Missing!  eq: Date  lt: Date  gt: Date }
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
- **Values.** Use `Int` for `I32`. Give `U32`, `I64`, `U64`, `F32`, `F64`,
  `Date` and `DateTime` their own scalars. Both 64-bit integer types use
  canonical decimal strings in literals, variables and answers to survive
  JSON round trips. Check ranges, finite floats, dates, UTC millisecond
  precision and vector dimensions. Blob contents keep their dedicated API.

### Keep graph names readable and unambiguous

**Nodes and edges** occupy [separate namespaces](../user/mutations/shared-type-names.md).

- The edge object and the ordinary edge mutations get an `Edge` suffix. A node and an
  edge both named `Link` yield `Link` and `LinkEdge`, with `insertLink` and
  `insertLinkEdge`.
- `link` and `unlink` already identify an edge and need no suffix.
- Each generated name is bound to its kind and schema identity.

**Collisions** are resolved in this order within each GraphQL namespace.

1. Reserve the built-ins and system fields.
2. Keep property names.
3. Qualify every remaining collision, including a traversal that would hide a
   property and a node already named `LinkEdge`.

A qualified name has the reserved `_g` prefix, a role tag and the original name
components, separated by underscores. Each component is encoded separately as
lowercase UTF-8 hex. Include owner, kind, direction and operation where relevant.
The colliding edge type above becomes `_gEdge_4c696e6b`. Use the same escape for
invalid or reserved spellings.

- Expose the mapping through introspection.
- Report changed names during schema planning.
- Never choose by declaration order or silently retarget a stored operation.

**Enum members** keep a readable spelling when it is reversible.

1. Replace each hyphen with `__`.
2. Use the result if it is a legal GraphQL enum token, avoids the reserved `__` and
   `_e` prefixes, and decoding non-overlapping `__` pairs from left to right recovers
   the original exactly.
3. Otherwise use `_e` followed by lowercase hex of the original UTF-8 bytes.

The description always includes the original.

| Stored value | GraphQL token |
| --- | --- |
| `anti-pattern` | `anti__pattern` |
| `anti_pattern` | `anti_pattern` |
| `a__b` | `_e615f5f62` |
| `true` | `_e74727565` |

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

### Boolean logic and missing values

Each property's filter offers the tests that its type allows: `eq`, `ne` and `in`
for all comparable types, `lt`, `le`, `gt` and `ge` for ordered ones, `contains`
and `startsWith` for strings, and `has` for list properties.

All members of a `where` object must hold. `_and` and `_or` take
nonempty lists of filters on the same item. `_not` takes one filter.
For example, `_or: [{reviewed: {isMissing: true}}, {ownedBy: {exists: false}}]`
finds services missing a review, an owner or both.

Use the [three-valued rules](../user/queries/index.md#boolean-expressions-and-nulls)
of `read:10`. False wins in `_and`, true wins in `_or`, and otherwise an
unknown operand makes the result unknown. `_not` exchanges true and false
and leaves unknown alone. Only true qualifies an item.

A nullable filter offers exactly one choice. `isMissing: true` tests for
null and `isMissing: false` for a present value. Both give a Boolean.
`compare` requires a comparison and `ifMissing`. On a missing stored value,
`SKIP` preserves unknown and `MATCH` explicitly produces true. So `SKIP`
leaves the item out with or without a `_not` around it. `MATCH` would let the
item in, and under a `_not` it would do the opposite. Refuse `MATCH` under an odd
number of `_not`, and suggest the opposite comparison or
`_or: [{reviewed: {isMissing: true}}, …]`. This rule
also applies to nullable operands of `_expr`. A null comparison argument
is invalid. Use the same rules in reads and mutation filters.

### Order, limits and traversal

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

### Defaults

This table lists every default. A default that is missing from it is a bug.

| The request does not say | What happens |
| --- | --- |
| The order of a list | No order is promised, and `first` is refused |
| A limit | The whole list or a budget refusal. `nearest` and `fuse` require an immediate `first` |
| Secondary keys for `rank` | Break score ties by identity. With `thenBy`, use its keys before identity and before the cut |
| The `k` in `fuse` | 60. Each text arm includes all matches and each vector arm takes the following `first` as its window |
| What a missing value means in a comparison | Refused |
| `where` on a read | Every item |
| `where` or `@expect` on a plural update or delete | Refused |
| `@expect` on a read | No check |
| `hops` | Exactly one |
| Whether parallel links count twice | A link returns each item once. `…Edges` returns each link |
| Where missing values sort | First ascending, last descending |
| How other ties break | By identity, or by the whole key in a group |
| Which values to count | `count` includes every item. `countPresent` and `countDistinct` skip missing values, as do `sum`, `avg`, `min` and `max` |
| What group an item without the link belongs to | The group whose key is missing |
| Whether anything had to be found | An empty list is a true answer. Use `@expect(rows: ONE)` when one must exist |
| Whether `unlink` had to find a link | Finding none is allowed |
| `@ifHead` on a mutation | The change lands on the newest commit, and can overwrite one made since you read |
| The branch | `main` |
| The version | The newest commit at the start of the read, named in the answer |
| The value of a `DateTime! @now` variable | The engine reads its clock once for the operation. A caller value or default is refused |
| A value for an ordinary variable that is used | Refused, unless the declaration has a default |

Link direction has no default. It is part of the field name.

### Search and ranking

`search` in a filter tests every item. `rank` orders items, so that `first` can cut the
list. The same text can serve both.

```graphql
query Billing($q: String!) {
  servicesTotals(where: {name: {search: $q}}) { count }
  matches: services(steps: [
    {rank: {by: {search: {name: $q}}, thenBy: [{name: ASC}]}}
    {first: 5}
  ]) { slug _score }
  similar: services(where: {status: {eq: live}}, steps: [
    {rank: {
      by: {nearest: {embedding: {vector: [0.25, 0.5, 0.75]}}}
      thenBy: [{name: DESC}]
    }}
    {first: 5}
  ]) { slug _distance }
  combined: services(steps: [
    {rank: {by: {fuse: {arms: [
      {search: {name: $q}}
      {search: {slug: $q}}
    ]}}}}
    {first: 5}
  ]) { slug _rrf }
}
```

**Match: `search` in a filter**

- It tests for matching tokens with the
  [property's analyzer](../user/search/index.md#full-text-search). `contains` tests a
  literal, case-sensitive substring.
- It is generated only for free-text node strings with a single-property `@index` or
  `@key`. The usual missing-value rule applies.
- It evaluates every eligible row, including rows outside index coverage. It refuses
  if the property cannot be searched completely.
- It has no score and no implicit limit.
- It works under `_not`, in `some` and `none`, and in totals and groups. For example,
  `dependsOn: {none: {name: {search: $q}}}` tests every dependency.

If twenty services match in the example, the total is `"20"` and the ranked list
returns five.

**Rank: `rank` on a returned collection**

- `rank.by` chooses exactly one ranking and replaces the current order.
- The field's `where` and the earlier steps run first.
- Items are compared by score, then by the optional nonempty `thenBy` list of ordinary
  sort keys, then by canonical identity.
- Ties are resolved **before** `first`. A later `orderBy` cannot recover a discarded
  item. A later filter removes winners without replacement.

| Ranking | Candidates and order | Projected value |
| --- | --- | --- |
| `search` | All text matches, highest BM25 first | `_score: F32` |
| `nearest` | Present vectors, smallest squared L2 distance first | `_distance: F32` |
| `fuse` | Union of the two rankings, highest reciprocal rank sum first | `_rrf: F64` |

**Nearest**

- `nearest` and `fuse` require `first: N` as the very next step.
- Each vector property takes exactly one of `vector` and `text`.
  `nearest: {embedding: {text: $q}}` embeds the text as supplied through the
  [configured provider](../user/search/embeddings.md#schema-annotation).
- Check the recorded model when present, and the vector dimensions. Refuse an
  unavailable provider or an incompatible result.
- Bind the query vector once per input for the operation.

**Fuse**

- It takes exactly two arms on the same input collection. Each arm chooses `search` or
  `nearest`, so it covers title plus description, two vectors, and text plus vector.
  An arm cannot be a fusion.
- Each arm ranks each identity once, by its own score and then identity, starting at
  one. A text arm contributes all matches. A vector arm contributes its first N.
- An identity scores the sum of `1 / (k + rank)` over the arms in which it appears.
  Absence adds zero. `k` is a positive `U32` and defaults to 60.
- `thenBy` applies to the fused result, and then the first N are taken.

**Scores and placement**

- A score field refers to the last corresponding ranking on this list. A later sort
  carries the scores along.
- Refuse an unbound score, including one that exists only inside a fusion.
- Refuse ranking steps in link tests, reductions and write targets.
- Full-text predicates are read-only until the engine can search the complete staged
  write view.

**Reporting** follows the
[search contract](../user/search/index.md#what-a-ranked-read-reports).

- `extensions.ranking` gives the response path, step, function, order and actual
  `exhaustive` flag.
- A fusion reports the window and coverage of each arm. It is exhaustive for those
  windows only if both searches are.
- A returned distance is exact even when an unsearched partition might hold a nearer
  row.
- `more` reports known cuts. Its absence does not establish coverage.

### Reductions and groups

`…Totals` preserves its parent. `count` counts items. `countPresent(of:)`
counts non-null values and `countDistinct(of:)` counts different non-null
values. All three return `I64!` and give `"0"` on empty input. `sum` and
`avg` return `F64` for numeric inputs. `min` and `max` preserve the ordered
property type. These four skip nulls and return null with no values.

Each `of` selects one path to a comparable scalar, enum or `_id` with
a single `true` leaf. Follow only to-one links. A missing link gives null.
Use typed value equality for a property and stable entity identity for
`_id`. A distinct count has its own set per parent or group. It never
removes rows from another reduction.

The input is explicit wherever a reduction is used. For example,
`incidentsTotals: {where: {status: {eq: open}}, count: {gt: "2"}}`
tests a service. The same filter and `by: {count: DESC}` rank services.
Pair `of` with `test` in a filter or `order` in a sort key. For example,
`incidentsTotals: {countDistinct: {of: {status: true}, test: {gt: "1"}}}`
finds a service with both open and closed incidents. The reduction need
not appear in the selection.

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

For example, count dependency links and distinct destinations for each
source tier. An edge collection exposes `_from` and `_to` as required
to-one endpoints in the declared direction. Its `…EdgeGroups` and
`…EdgesTotals` use the same rules as node groups and totals.

```graphql
{
  dependsOnEdgeGroups(
    by: {_from: {tier: true}}
    steps: [{orderBy: [{countDistinct: {of: {_to: {_id: true}}, order: DESC}}]}]
  ) {
    _from { tier }
    count
    documented: countPresent(of: {reason: true})
    targets: countDistinct(of: {_to: {_id: true}})
  }
}
```

If four links in a tier reach three services and two links have a reason,
the counts are `"4"`, `"2"` and `"3"`. Grouping by destination instead
would produce three groups and lose the single total for the tier.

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

### Bind the request time

In the [Beads cookbook](https://github.com/ModernRelay/omnigraph-cookbooks/blob/2347ded76cf6cece4755501fc00633fbafe2816e/beads/queries/mutations.gq#L34-L37),
`reclaim_expired` tests a lease against `now()` and stamps the update with
the same time. Turning that time into a caller parameter would let someone
invoking the stored mutation reclaim a live lease by sending tomorrow's date.

```graphql
query AlreadyOpened($t: DateTime! @now) {
  incidents(where: {opened: {lt: $t}}) { slug opened _now }
}
```

Generate `directive @now on VARIABLE_DEFINITION`. It requires `DateTime!`.
Reject a default or a caller binding, even null. At admission, before
variable coercion, the engine reads its clock once in UTC at millisecond
precision. All `@now` variables and the `_now: DateTime!` field on each
result item share that instant. A successful operation that uses the clock
also reports `extensions.now`, even on an empty result.

The value works wherever a `DateTime!` variable works. For example, the
lease mutation can use `lease_expires_at: {compare: {lt: $t, ifMissing: SKIP}}`
and `set: {updated_at: $t, …}`. Every field, batch and internal retry shares
the instant. A historical read still uses request time. Replaying a bound
plan retains it, while a new invocation of the same document or stored
operation samples again. For a caller-chosen cutoff, declare an ordinary
`DateTime!` parameter.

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
Resolve a supported type rename by stable identity. After `Person` becomes
`Human`, a read using `Human` can still reach the old rows. A new type
called `Person` cannot inherit them. Properties follow the narrower
`read:3` rule. Refuse a referenced property added, renamed, dropped or
recreated since the snapshot. Check selections and hidden inputs to filters,
ordering and grouping alike. Refuse incompatible type, nullability, enum
or cardinality changes. A required field today may have been nullable then.

`…Changes(since:)` is the existing [endpoint comparison](../user/branching/changes.md)
from the supplied commit to the operation's pinned target (`read:6`).
Authorize and pin both endpoints, even across branches. Retain schema and
retention refusals. Classify changes by complete logical row and endpoints
before projection. `op` is `insert`, `update` or `delete`. Reserve `kind` for
the entity namespace (`node` or `edge`). An insert has only `after`, a
delete only `before`, an update both. Images expose values and endpoint ids
without live traversals.
A projection can show equal values on an update. Use the change feed for
intermediate commits (`read:5`).

### Agent guide

The largest of seven example graphs generates about 6,000 lines of GraphQL schema.
Agents do not read it. They get:

- **The `.pg` schema**, which Omnigraph already serves. The generated names follow
  from it.
- **One page of patterns.** It holds the examples in this RFC, the
  [defaults](#defaults), and common habits from other languages with the correct form.
  For example, `limit: 10` becomes `steps`, and `reviewed: null` becomes `isMissing`.
- **Refusals** with a code, a position and a fix.

Tests keep the page in step with the compiler. Every example on it must validate, and
every check code must appear on it. Editors and client generators use the full schema
through introspection.

### Validate and collect the operation

Parse and validate the complete document against the generated schema.
**An argument the author wrote cannot disappear during binding.** Preserve
which arguments and input members were written before coercion. Bind
`@now`, apply defaults and coerce variables, then verify the written inputs
recursively on every invocation, including stored operations. Reject an
ordinary variable reference that resolves to no value. Explicit null remains
valid where the operation defines it, such as clearing a nullable property.

Require non-null variable declarations for predicates, OneOf members and
controls such as `steps`, `hops`, limits, snapshot selectors and guards.
`@expect(rows: MANY)` deliberately leaves the count uncapped. Writing
`@expect(rows: MANY, max: $m)` requires `$m: Int!`. Omitting `m` without
a default or sending null even with a default refuses the request before
any field runs. Likewise `steps: $s` requires a non-null list such as
`$s: [IncidentStep!]!`. Reject an empty step list.

Check the contents too. A `ServiceFilter!` variable can still contain `{}`
or `{slug: {eq: null}}`. Reject empty tests, including a filter containing
only `_as` or a comparison containing only `ifMissing`. Symbolic references
have their own binding rules above.

| Check | What it prevents |
| --- | --- |
| `NO_VANISHING` | A missing binding, null control, empty filter or empty step list silently removing a condition, limit or guard |
| `ONE_KEY` | Zero, multiple or null choices in a step, order term or other exclusive input. Check [OneOf](https://spec.graphql.org/September2025/#sec-OneOf-Input-Objects) before and after coercion. |
| `FIRST_NEEDS_ORDER` | Cutting an unordered collection, including inside a predicate |
| `NAME_SCOPE` and `NAME_HAS_NO_VALUE` | A reference escaping its binding or acquiring a caller-supplied value |
| `ENGINE_TIME` | An `@now` declaration of the wrong type, a default or an attempt to supply its value |
| `SCALAR_FORMAT` | Lossy integers, invalid dates or vectors of the wrong dimension |
| `BOUNDS` | Reversed hop ranges, nonpositive limits or fusion constants, the wrong number of arms or contradictory cardinality bounds |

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
assignment or cascade. An unchanged match counts. An insert or upsert
addresses one identity even on creation.
Two aliases expecting one each must reject zero plus two. An
operation-wide count cannot distinguish that case from one plus one.

| Operation | Identity, effect and guard |
| --- | --- |
| `insert` | Create one new entity. Refuse an existing identity. |
| `upsert` | Require the complete declared key and all required values for creation. On a match patch only supplied values. |
| Singular node `update` or entity `delete` | Require a complete declared key, or `_id` on an unkeyed type. Exactly one must match. The caller cannot weaken this guard. |
| Plural node `update` or entity `delete` | Require a nonempty typed `where` and an explicit `@expect`, even when the caller intends `MANY`. |
| `link` | Ensure one edge. Create on zero matches, preserve the edge on one, refuse ambiguity. |
| `unlink` | Delete one matching edge. Absence counts zero and is allowed by default (`OPTIONAL`). `ONE` requires its presence. Refuse ambiguity. |

Assignments are constants per invocation, including `@now`. On a patch,
omission preserves a value. Null clears a nullable property. `clear` lists
nullable properties to clear explicitly. Reject an empty update, overlap
with `set` and changes to a key.

### Link identity and ordinary edge writes

Resolve `from` and `to` to exactly one node each by complete key or, for
unkeyed nodes, `_id`. A missing endpoint is an error. Within the edge type,
`link` and `unlink` use the same lookup.

- **Keyed edge.** Match the complete declared key. The endpoints suffice
  for `@key(@src, @dst)`. For `@key(@src, @dst, since)` the caller must
  also supply `key: {since: "2026-01-01"}`. Different stints remain distinct.
- **Unkeyed edge.** Match the directed pair in the current write attempt.
  More than one match refuses either operation, even with `MANY`. Choose
  a specific edge by `_id` or use a guarded plural delete to remove a set.

`link` takes any remaining properties in `onCreate`. Supply all required
non-key properties, even if the caller expects a match. On a match preserve
the id and every property. Both creation and reuse address one edge for
`@expect`. The receipt reports one change for creation and zero for reuse.
A competing owner still fails `@card(0..1)`.

The lookup and conditional creation run together inside the publishing
attempt. They see earlier staged edges and repeat together on a permitted
retry. Concurrent calls for the same link on one branch cannot both
create it. This adds no uniqueness constraint. Separate branches can still
create parallel unkeyed edges that survive a merge.

Preserve the rules for [edge mutations](../user/mutations/index.md#insert-and-update-identity).
An unkeyed `insert` creates a fresh id every time, subject to constraints.
A keyed `upsert` can change an existing edge. Generate no
edge `update` or unkeyed `upsert`. Changing an unkeyed edge requires
deleting it and inserting a new one in separate mutations, with a new id
and an observable gap. Each mutation must independently satisfy cardinality.

### Publish and retry

**Order.** One request is one typed mutation, executed in collected root order.

- Inserts, upserts, updates and links see earlier staged rows, including when they
  filter through links or resolve endpoints.
- Deletes and unlinks all select from the starting snapshot.
- Refuse a request that mixes these two modes.
- Validate endpoints, cascades and final cardinalities over the complete change.
- Today's [row filters](../user/mutations/index.md#statements) cannot select through
  links. Enable those predicates only when the engine can evaluate them against the
  correct staged view.

**Guards.** Each guard is bound to its field's target set inside the same write
attempt, and every guard is checked before the single publication. A preliminary read
can race a second match. A check on a published receipt arrives too late.

**Receipts.** `nodes` or `edges` reports how many direct entities the field changes
relative to its input view. Cascades are excluded. Overlapping deletes each report
their own selection against the starting view.

**Named head.** `@ifHead(commit:)` is compared at publication. A moved head is a
terminal `PreconditionFailed`.

**Internal retry** applies the [existing retry rules](../dev/writes.md) to the whole
mutation.

- A write that selects existing rows must keep the first attempt's branch incarnation
  and accepted schema identity. This covers update, delete, upsert, link, unlink and
  any batch that contains one.
- Refuse drift with `ReadSetChanged`, even if the text would still type-check.
- The engine's exception for pure inserts and replacements does not extend to a batch
  that reads existing rows.
- A permitted retry captures a fresh view, rechecks authority, repeats the selection
  and checks all guards again. Request constants, including `@now`, stay fixed.

**Caller replay.** A caller that resubmits after losing the reply starts a new
invocation, with a new clock reading. Writes have no request identity (`G7`), so a replay
can overwrite a later edit or insert another unkeyed edge.

### Compile once and assemble the tree

**Compiler.** The proposed `omnigraph-graphql` crate owns generation, validation and
translation. It has no storage access.

- It lowers the collected operation to typed scans, traversals, filters, correlated
  tests, reductions, sorts, cuts, ranks and guarded writes.
- The planner sees these together with the response shape. There is no query text
  generation and no resolver per object.
- Today's plan holds one pipeline, one order and one limit. It has to grow to hold
  several related lists.
- A missing typed operation is implementation work and blocks that feature.

**Saved plans.** A [saved plan](../../crates/omnigraph-planner/src/validate/replay.rs)
carries its source and operation name for revalidation.

- Version the replay envelope, compiler semantics and cache keys by language.
- At the cutover, refuse old envelopes as requiring a replan before parsing their
  source. Never try the new grammar on an old plan.

**Flat subplans.** [Query shredding](https://arxiv.org/abs/1404.7078) keeps relational
execution flat.

- Compile a bounded set of flat subplans from the collected list fields.
- Join to-one projections into the parent where safe.
- Execute each child plan for a batch of parents, without joining sibling lists to
  each other.
- More parents can mean more data and batches, never one new plan or resolver call
  per row.

**Parent occurrences.** Carry a parent occurrence and a child ordinal on the rows until
assembly. If A reaches D through both B and C in two nested selections, D appears under
each, and its children attach to both in the requested order. A map keyed only by D's
id loses this distinction. A single bounded `hops` traversal from A returns D once.
Aliases have separate occurrences, even if the planner shares work.

**One view and one budget.**

- Hold the accepted read view through assembly, plus the explicit comparison endpoints
  for `…Changes`.
- Charge one operation budget for document size, fragment expansion, depth, aliases,
  plan work, memory, history, output occurrences and encoded bytes. A hundred small
  fields can together exceed it.
- Check expansion before materializing it, and refuse before sending any data.
- Bound and validate mutation receipts before publication, so that a formatting or
  size error cannot look like a rollback.

### Contract changes

On acceptance, update the [contract](../dev/contract.md) before shipping.

| Statement | Decision |
| --- | --- |
| E6, `D9` | Project the shared failures into GraphQL errors and require read access for served mutations. Operations outside the language keep their policy scope. |
| `read:1`, `D10` | Return trees with separate target and edge multiplicities. Require a total order for cuts, including group ties. |
| `read.sees` and `read:3` | Add selection by recorded creation time. Keep supported type renames readable by identity and retain the refusal for renamed properties (`D18`). |
| Commit, the time boundary and [Not promised](../dev/contract.md#not-promised) | Permit comparing recorded timestamps to a cutoff on the captured lineage. The exclusion covers reconstructing past wall-clock visibility. Timestamps imply neither publication order nor business validity (`D22`). |
| `read:4` | Full-text predicates test every eligible row. Rank the input at that step and resolve ties before cutting. Preserve coverage reporting for each ranking, including both arms of a fusion. |
| `read:11` and `write:1` | Keep one engine clock reading per request, including retries. Expose it through `@now` and `_now`. Text embeddings also remain external inputs to a read. |
| `D25`, `G14` | Close both. They describe an earlier draft of the language. This RFC decides those statements, and a cut without an order is refused. |
| `write.sees`, `D3` and new write rules | Allow a named head on GraphQL mutations. Guard each field inside the publishing attempt. Ensure a link by full key or an unambiguous directed pair. Preserve unkeyed parallel edges and existing retry rules. |

These decisions become the contract for every query at the cutover. They do
not settle the broader open questions or close the existing search, no-op publication and retry
gaps (`G3`, `G6`, `G7`).

## What replaces GQ

Each GQ capability gets a GraphQL form, moves elsewhere or is dropped.

| GQ today | After the cutover |
| --- | --- |
| `match` with a type, properties and filters | A root field with `where` |
| Traversal in either named direction, and `{m,n}` | Link fields, `@inverse` and `hops` |
| `not { … }`, `exists { … }` | `none`, `exists` |
| `count { … } > n`, `sum(…) { … } > n` | `…Totals` inside `where` |
| Comparisons, `in`, `contains`, `starts_with` | The same tests in each filter |
| Aggregates and grouping in `return` | `…Totals` and `…Groups`. Use `countPresent(of:)` to count non-null property values |
| `return distinct` | Group by the projected tuple, including one group for a null key. Preserve the original input multiplicity until grouping |
| `count(distinct …)` | `countDistinct(of:)` within a total or group, using `_id` to count entities |
| Edge bindings and their properties | `…Edges` with `_from` and `_to`, including edge totals and groups |
| `search`, `match_text`, including in existence tests and counts | The exhaustive `search` predicate in `where` |
| `bm25`, `nearest`, `rrf` | `rank` by `search`, `nearest` with text or a vector, or `fuse` with two independent arms. `thenBy` breaks ties before `first` |
| `insert`, `upsert`, `update`, `delete` | The same words, one field per type, and also `link` and `unlink` |
| Branch, snapshot and expected commit as request options | `@branch`, `@at`, `@ifHead` |
| Flat rows | The tree. `export` still writes one record per line. One sorted list of pairs has no form |
| `now()` | `$t: DateTime! @now` for use in expressions and assignments, `_now` for projection |
| `branch`, `commit`, `show` and `set` statements | Commands, routes and request settings. Most exist already |
| `load csv`, `explain` and the engine catalogue | Commands and route options. They are operations and not questions about the graph |

Five capabilities still need a decision before the cutover. See
[Unresolved questions](#unresolved-questions). The [migration test](#migration-test)
also records where a flat result has no equivalent tree.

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

This is one breaking change. Query syntax has no stability promise before 1.0 (`D26`),
so it costs least now.

- **Stored graphs do not change.** There is no data migration.
- **Every query and every client that reads rows changes.** The text differs, answers
  are trees and the HTTP contract version moves.
- **Stored queries overlap for one release.** GraphQL is a preview until then. The
  release before the cutover stores both languages, so that operators can move a
  running cluster. No guide recommends GQ during that release.
- **Write-only credentials need one more permission.** A mutation needs `read` as well
  as `change`.
- **Conversion is conservative.** The overlap release supplies
  `omnigraph queries convert`. An operation without a checked mapping needs a rewrite
  and a review by its owner.

**Stored query format.** The cluster currently persists `{digest}.gq` and can
quarantine a graph on a parse failure.

- Version the stored resource. Include its language in its identity, digest,
  deployment, activation, backup and recovery.
- Require incompatible readers to refuse the format before use.
- During the overlap, keep one active definition per graph, name and kind. Activation
  switches that binding atomically. Never dispatch by trying both languages.
- The cutover release refuses to activate a cluster that still holds `.gq` entries,
  and lists them.

**Schemas.**

- [Edge keys](../user/schema/index.md#constraints) can be declared only at type
  creation. Existing graphs can use `link` without a key migration.
- New edges may carry `@inverse` metadata. Existing schemas work with derived reverse
  names.
- The current migration planner does not generally allow changing annotations on
  accepted edges. Adding or changing `@inverse` there requires explicit migration
  support and revalidation of stored operations.

**Reverting.**

| Stage | To go back |
| --- | --- |
| Before GraphQL operations can be stored | Turn off one route |
| During the overlap release | Remove the stored GraphQL operations, then turn off the route |
| After the cutover | Restore an older release, an older cluster format and the original query files |

The cutover is a one-way decision and has its own gate in the [rollout](#rollout).

### Conversion rules

Comparing sets of values is not enough. The
[membership example](../../crates/omnigraph-gqt/cases/issue_953_return_distinct.gqt)
returns six names, three of them Ann Lee. With `distinct` it returns three. A set
comparison would accept either query as a conversion of the other. The first converts to
`_to { name }` on the matching `HasMember` edges. Only the second groups those edges by
`_to.name`. Comparing final graphs has the same weakness: it misses a write that
succeeds with zero changes where the original refuses.

**Approve by rule, not by sample.**

- Start from the checked operation, its language version, the accepted schema and the
  invocation contract. Type-check the candidate against that schema.
- Compare the two typed plans using only reviewed rewrite rules whose conditions hold
  for **all legal inputs**.
- Check identities, types, parameter defaults, null handling, scope, ordering, limits
  and preconditions.
- Derive uniqueness from keys and cardinalities. A graph with no parallel links today
  proves nothing about later input.

**Map the result.** Emit a mapping from selected tree paths back to the source result
columns.

- It may rename, decode scalars and expand parent occurrences.
- It may not sort, deduplicate, invent values or run a second query to repair a result.
- Use an edge collection when one source row means one link.

**Refuse:**

- an unordered limit
- a global cut turned into per-parent cuts
- a flat ranking across bindings with no equivalent collection

Never invent `@expect(rows: MANY)`, a missing-value policy or permission to read.

**Test the rule.** Run both forms on the same snapshot with the same parameters, actor,
branch context and limits. Bind the same clock instant and embedding vectors. Use
boundary cases as well as the supplied examples. A passing sample cannot authorize an
unknown rule.

- **Reads.** Check column types and nullability even for empty answers.
  Distinguish a null from an absent field. Compare ordered rows position
  by position and unordered rows as bags, retaining every occurrence.
  Check ties, cuts, ranking coverage and snapshot identity. Verify new
  metadata such as `more` against the uncut input.
- **Writes.** Use isolated disposable copies of the same starting state,
  with no effects on the source graph. Compare direct targets per statement,
  counts, returned identities, cascades, endpoints and final values. Match
  ids for newly created entities one to one across all references. Check
  publication count and parentage. Exercise a miss, repeat, conflict and
  failed precondition. A refused write must publish nothing.
- **Both.** Compare success or refusal, the failure class, effects and
  whether retry is safe. A new guard, a change in required permissions or
  a result shape the mapping cannot express requires a caller migration.

On a failed check, missing evidence or unsupported construct, report the
operation, source location and first difference. Write no converted file
and leave the registered operation unchanged. An owner can revise the
contract and its expected results explicitly. Record that as a rewrite.

## Alternatives

### Another language

[The language to build on](#the-language-to-build-on) compares the candidates.

- **Improve GQ.** No migration. It needs new grammar for result trees, ordered steps,
  expectations and missing values, and Omnigraph stays its only implementer.
- **Keep GQ and add GraphQL beside it.** No migration. Every feature, guide, skill and
  test exists twice, and agents mix the two languages.
- **Put a GraphQL API in front of GQ.** The usual architecture. The request is
  translated into text, so its shape, its guards and its per-parent limits are
  lost before the planner sees them.
- **Design a new language for agents.** It could be shorter and cleaner. It would
  start with no validators, editors, clients or examples, and we would maintain
  all of them.

### Another way to use GraphQL

- **Resolve fields independently.** This simplifies a small server.
  Coordinating per-parent cuts, one read view and atomic mutation guards
  would still require planning across fields.
- **Add grammar or infer intent from projections.** Dedicated syntax can
  shorten comparisons. Implicit grouping saves a `by` argument. The first
  costs standard tooling and the second lets a fragment change a count.
- **Carry nested values through every operator.** This simplifies output
  assembly at the cost of defining nested behavior throughout the planner.
  Flat subplans concentrate that work in collection and assembly.

### Limits of the proposal

The proposed vocabulary cannot express arbitrary correlated subqueries,
set inclusion between two dependency lists or a single total across two
to-many links that retains parents with no matches. Grouping incidents by
owner omits owners with none. A global ranking of flat joined rows, fusion
across different bindings and reductions over a vector shortlist also need
a rewrite or a decision to retire the use. General path algorithms, window
functions, subscriptions and federation are outside this decision.

## Evidence and tests

The studies in [Motivation](#motivation) cover other languages. Two tests cover this
one: the [migration test](#migration-test) and the
[wrong-answer test](#wrong-answer-test).

### Results so far

An external prototype reported agreement on 64 earlier validation cases
(27 accepted and 37 refused) and generated schemas for seven graphs.
The largest generated schema ran to about 6,000 lines.

The seven [cookbook schemas](https://github.com/ModernRelay/omnigraph-cookbooks/tree/2347ded76cf6cece4755501fc00633fbafe2816e)
contain 289 edge types. Only 20 use the pair as their complete key. Two also
require `since` and 267 have no key. Of 686 enum member occurrences, 99
contain hyphens. All 686 round-trip with readable spellings.

The revised examples pass standard document validation against a hand-written
schema. That checks their shape only. With `graphql-core` 3.3.2, omitting
a nullable variable used for `max` or `steps` removed the argument during
coercion. The database must check presence independently. There is no
end-to-end GraphQL translator in this repository.

A focused check of `apollo-compiler` 1.34.0 rejected an undeclared `@oneOf`.
Declaring a custom directive let invalid two-key literals and variables
through and did not supply `__Type.isOneOf`. `graphql-core` 3.3.2 rejected
both and exposed the introspection flag, but accepted a nullable variable
declaration for a OneOf member at document validation. Check
[variable declarations](https://spec.graphql.org/September2025/#sec-All-Variable-Usages-Are-Allowed)
independently. Require a conforming front end or an explicit compatibility
layer covering validation, coercion **and** introspection.

### Migration test

**Manifest.** Freeze it before assessing conversion. Key each entry by graph, file and
declaration. Include:

- every step in the 576 logic-test files (573 regular and 3 slow)
- every registered operation in the migration inventory
- all 807 named operations in the
  [pinned cookbooks](https://github.com/ModernRelay/omnigraph-cookbooks/tree/2347ded76cf6cece4755501fc00633fbafe2816e):
  523 reads and 284 mutations, in 44 files across seven graphs

These are inventory counts. They say nothing about how many operations already work.

**Baseline.** Record the source release, fixture, parameters, expected typed result or
refusal, and expected effects.

- Use the [logic-test expectations](../../crates/omnigraph-gqt/FORMAT.md#expectations)
  for rows, ordering, errors and counts. Extend them for trees and metadata.
- Run the original first. The cookbooks target 0.13.0, so resolve differences such as
  the old keyed `insert` behavior before judging the translation.
- Include repeated calls, all 18 operations that use `now()`, both kinds of fusion and
  the four unordered limits in Beads.

**Outcome.** Every entry has one reviewed outcome.

| Outcome | Requirement |
| --- | --- |
| Converted | The [conversion rules](#conversion-rules) pass |
| Rewritten | A named owner approves the changed contract and the caller migration. The replacement passes its independent tests |
| Retired | The removed behavior, affected callers, their migration and the approving decision are recorded. A converter refusal alone cannot retire an operation. A required workflow needs a passing replacement |

Report counts and failures by graph and operation kind. A missing entry, an unexplained
baseline failure or an untested replacement blocks the switch. Keep the expected answers
and the GraphQL cases after removing the old runner.

### Wrong-answer test

**Regressions.** Turn each of the seven mistakes in [Motivation](#motivation) into a
regression with a correct control. Check the predicted answer or refusal, and run the
corrected request. Refusing both versions fails the test.

**Comparison.** Compare the two languages on the same held-out tasks drawn from
[the work](../dev/workload.md).

- Before the run, freeze the tasks, graphs, expected answers and effects, model versions,
  guides, budgets and number of trials.
- Pair trials by task, fixture and model.
- Use independent sessions with equal time and tool budgets and the same access to the
  schema and diagnostics.
- Give each language its own tested guide.
- Judge results against the task, never by matching query text or assuming that the old
  engine's answer is right.

| Outcome | What to record |
| --- | --- |
| Correct | The answer and effects meet the task, including any required refusal |
| Plausible but wrong | The author accepts an incorrect result as the answer, including a false empty result, or makes a wrong change |
| Refused | An unexpected diagnostic stops the request. Record whether the author can correct it within budget |
| Inexpressible | A reviewer confirms the language lacks a required operation. Record the missing capability |

**Scoring.**

- Score the first attempt and the final outcome separately. A corrected refusal can
  become a final success.
- Count every silent error and unintended write separately, even when corrected.
- Use **all assigned trials** as the denominator for both rates below. Report abstentions
  and timeouts as incomplete.
- Publish the paired results by task family, including new failures on tasks that
  previously worked.

**Pass only if** GraphQL produces fewer plausible wrong final answers
and at least as many correct completions, with zero unintended writes
on any attempt. Require the paired 95% confidence interval for the change
in wrong-answer rate (GraphQL minus GQ) to lie below zero. Estimate it by
resampling whole tasks with their paired trials. Inconclusive evidence
keeps the preview open.

### Checks by owner

Use the [existing test owners](../dev/test-ownership.md). Each phase
requires all applicable cases to pass.

| Owner | Required evidence |
| --- | --- |
| Front end and compiler | Check every example, shared node and edge names, suffix and traversal clashes, reversible enum escapes and lossless scalars. Reject omitted or null `max` and `steps` bindings before execution, including in stored calls. Cover nested empty filters, symbols, fragments and conflicting directives. |
| Executable definition of the core | Before the engine work, write down what each step returns on any small graph as a runnable definition in Lean. Use it as the expected answer on random graphs. Prove the planner rules that move a filter, a count or a limit. |
| `omnigraph-gqt-core` and `omnigraph-gqt/cases` | Compare complete typed trees and errors to independent results. Cover Boolean truth tables, missing values under negation, empty lists, equal names, ties, parallel edges, diamonds, aliases and filters around a cut. Adding a sibling or display field must preserve prior counts. |
| Counts and rankings in the logic tests | Keep [four likes on three comments](../../crates/omnigraph-gqt/cases/issue_954_count_distinct.gqt) in the same group. Cover nulls, empty input and ordering by an unselected distinct count. Count [all twenty text matches](../../crates/omnigraph-gqt/cases/issue_563_aggregate_uncapped.gqt) beside a short list. Test negated membership, [secondary keys](../../crates/omnigraph-gqt/cases/nearest_alias_secondary_key.gqt) at the cutoff, both text and vector arms, model mismatches and incomplete coverage. |
| Compiler, engine and replay | Reject clock overrides and defaults. With a controlled clock, check one instant across batches, guards, assignments and a forced retry. An unexpired lease stays held. A fresh call can see it expire. Replaying a bound read retains its clock and vectors. Reject old envelopes before parsing. |
| Engine `writes.rs` and `failpoints.rs` | Prove one publication for a changing success and zero on guard failure. Distinguish 0 + 2 from 1 + 1. Race a second match and a moved head. Cover staged lookup, cascades, unchanged matches, lost replies and `ReadSetChanged` on schema drift. |
| Edge mutation cases and engine failpoints | Race two `link` calls on an unkeyed pair. Check one surviving id, unchanged properties on reuse, refusal on parallel matches, explicit insertion and deletion by id, composite keys and parallel edges after merge. |
| Engine `schema_apply.rs`, `search.rs`, `integration/point_in_time.rs` and `integration/changes.rs` | Distinguish type renames, property renames and re-created identities. Assert `op` on changes. Exercise reclaimed winners, equal and skewed timestamps, late proposals, forks, merges, reverts, coverage and unavailable search. |
| Server `auth_policy`, `data_routes`, `mcp`, `openapi` and CLI `cli_data` | Deny wrong-kind writes and unauthorized endpoints without effects or data leakage. Verify operation selection, response paths, limits, dispositions and API contract. |
| Cluster, `omnigraph-formats`, server `stored_queries` and `boot_settings` | Restart, restore and downgrade across the overlap release. Refuse unknown formats before activation. At the cutover, refuse a cluster that still holds `.gq` entries. |
| Conversion | Run the [migration test](#migration-test). Deliberately drop a duplicate, swap tied rows, change a type on empty input or turn a refusal into a no-op. Each difference must block conversion. |
| Benchmarks and DST | At fixed query shape, increasing parent count must not increase logical subplan count. Measure rows and peak bytes for sibling fan-out. Verify shared limits and account for changed storage operations in the cost golden. |

Reuse the existing [Lance 15.0.0](../dev/lance.md) integration for pinned
reads, detached writes and search under the [compatibility fences](../dev/lance-fences.md).
Graph lineage, field cardinalities and response assembly belong to Omnigraph.

## Rollout

GQ takes fixes only from the day this is accepted.

1. **Reads, as a preview.** Prove the front end and tree plan. Enable selections,
   filters, ordered steps, traversals, totals, distinct counts, groups,
   references, `@now`, `@expect`, `@branch` and `@at(commit:)`. Omit
   unsupported fields from the schema.
2. **Guarded mutations.** Require staged edge lookup, per-field guards,
   policy checks, `@ifHead`, a fixed request clock, schema checks on retry
   and one publication.
3. **Ranking and history.** Gate full-text tests on complete membership.
   Gate ranking, text embeddings and fusion on ordering, coverage and cut
   reporting. Independently gate `@at(time:)` and `…Changes` on bounded
   history, authorization and endpoint tests.
4. **Stored operations and conversion.** Enable persistence after format,
   restart and downgrade checks. Ship `omnigraph queries convert` in this
   overlap release. Run the migration and task comparisons on that release.
5. **Cutover.** Require every [replacement decision](#what-replaces-gq),
   a complete [migration test](#migration-test) with passing checks
   and a passing [comparison of task outcomes](#wrong-answer-test).
   Until then keep the overlap release supported. Once all three pass,
   remove the GQ grammar, parser, type checker, linter, routes and stored
   format in one release. Move the documentation, agent skill, MCP tools
   and examples to GraphQL in that release.

Move `implementation` to `in-progress` with the first implementation,
`partial` when the preview ships and `complete` after the cutover.

## Unresolved questions

Five GQ capabilities remain open. Settle each before the cutover. None
blocks the preview.

| Question | Proposal |
| --- | --- |
| How do you follow a chain of single links, such as five managers above someone? | A single link gives an object, which has no room for several. Add a list field beside it, `reportsToChain(hops:)`, for links between items of one type |
| Is there a whole-record write, as `replace` is today? | Yes, as `replaceService(values:)`. It clears the nullable properties that are left out, and a sync needs that |
| How does a mutation store its result without publishing it, as `as commit` and `as unattached branch` do? | An operation directive, because it governs the whole request |
| Can a traversal ignore direction or cross several link types? | Allow either direction for links between items of one type. Drop the wildcard. Selecting several fields covers one hop |
| Does `fuzzy` text matching carry over? | Drop it. An agent can try another spelling, and `nearest` finds similar meaning |

One more question is about the design itself. Asking for a service by a key that
does not exist returns an empty list, which looks like an answer. *Proposed:* add a
singular read, `service(key: {slug: "billing"})`, that fails when nothing is
found. It matches the singular `updateService`.

## Future development

### Model-assisted queries

Some answers exist only in text. "What caused last quarter's incidents?" has no stored
property. A model can read each title, and the database can count the answers.

This extension is optional. Retiring GQ does not depend on it.

**Two kinds of model**

| | Regular LLM | Decision model, such as [Jev](https://docs.typesafe.ai/models.md) |
| --- | --- | --- |
| Returns | Text | A probability for yes, or for each label in a list |
| Fits a typed query | Only when the text can be checked against the source | Directly |
| Step | `quote` | `judge`, `classify` |

**Where each one helps**

| When | Regular LLM | Decision model |
| --- | --- | --- |
| Before the query | Writes the GraphQL, guided by the schema and typed refusals | Picks one stored operation from a list |
| Inside the query | Quotes a passage from each text | Answers yes or no, or picks a label, for each text |
| After the query | Explains the answer to a person and cites `_id` and commit | Decides whether an answer is good enough to act on or needs review |

Only the middle row changes Omnigraph. It applies when there is more text than the agent
can read. The agent does the rest with the answers it already gets.

**Execution.** A model call is one step in the plan, as in
[Quail](https://github.com/fsdatalab/quail). The database filters first, and the model
reads what is left. In "open incidents on services Ann owns that customers noticed",
only the last condition needs a model.

**Steps**

| Step | Adds to each item | Model |
| --- | --- | --- |
| `judge` | `_probability` of yes. `atLeast` keeps the items at or above it | Decision model, or an LLM that reports probabilities |
| `classify` | `_label`, one of `into`, and its `_probability` | The same |
| `quote` | `_quote`, a passage with its property and position, or null | Regular LLM |

### Model step examples

The five newest open incidents that customers noticed, with a score of at least 0.8:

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

Four counts from thousands of titles. The model labels each title, and the database
counts the labels:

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

This extends `by` with a computed grouping key.

### Model step rules

- **Input.** `read` names string properties of the item. The model sees their text and
  the question, and nothing else from the graph.
- **Output.** Refuse a label outside `into`. Refuse a quote that is not in the text word
  for word. No step writes free text.
- **Limit.** `atMost` is required. It counts the items that reach the step in the written
  order. In the first example, 501 open incidents are refused even if the first five
  titles qualify.
- **Early stop.** With 500 or fewer, finding five matches fills the list. Deciding whether
  to report `more` takes a sixth match or the end of the input. Optimizations must
  preserve both the refusal and the completeness report.
- **Failure.** If a model call still fails after bounded retries, refuse the operation.
- **Placement.** Allow these steps on returned lists, and `_label` in `by`. Refuse them in
  link tests, totals and write targets, like `rank`.
- **Writes.** To act on a judgement, read first and then write by key with `@ifHead`. To
  keep one, save it as an ordinary property together with the model and version.
- **Repeatability.** Save each answer under the model version, question, labels and exact
  text, and reuse it. Saved answers are a cache and not part of the graph, so a repeat can
  differ if one is lost. For each step, `extensions.models` reports the exact model, the
  number of items and how many answers were reused.
- **Providers.** The operator binds names such as `decision` to providers in
  `cluster.yaml`, next to the [embedding provider](../user/search/embeddings.md). Nothing is
  bound by default. Pin an exact model version, and refuse an alias that the provider can
  move.
- **Permission.** Text leaves the server and calls cost money, so require a separate
  `use_model` permission.

### Model risks

| Risk | Evidence | Response |
| --- | --- | --- |
| A high score can be wrong | In [one study](https://arxiv.org/abs/2611.11480), 66% of the pairs that Jev scored above 0.9 were relevant | Choose `atLeast` from labelled examples of your own. Repeat this when the version changes |
| Weak at counting and dates | TypeSafe lists both among [Jev's weak points](https://docs.typesafe.ai/model-jaggedness.md) | The database counts and compares dates |
| Stored text can steer the model | [Scale](https://labs.scale.com/blog/to-jev-or-not-to-jev) reports that such text reversed up to 49% of correct verdicts across models of this kind | A judgement cannot select a write |
| The same question can get a different answer | | Answers are saved, reused and reported |

**Before adoption:**

- Specify how `use_model` changes E6 and how model answers affect repeatability under
  `read:11`.
- Use a mock provider to test limits, permissions, cache reuse, invalid labels, altered
  quotes and failures.
- Measure errors on labelled data, including text that tries to steer the model.

## Where these ideas come from

- **Rust** makes risky choices explicit and gives errors that suggest a fix.
- **SQL** lets the author describe the result and the planner choose how to find it.
- **GQ** supplies typed links, bounded traversal, coded refusals and a consistent read view.
- [EdgeQL](https://docs.geldata.com/reference/reference/edgeql/cardinality) checks possible result counts at compile time.
- [Blood](https://github.com/anomalyco/blood) inspired [row expectations](https://github.com/anomalyco/blood/blob/dev/pkg/sql/README.md), [one page of defaults](https://github.com/anomalyco/blood/blob/dev/docs/blood-defaults.md) and [testing the guide against the compiler](https://github.com/anomalyco/blood/blob/dev/compiler/drive/skill_drift_tests.blood).
- [Query shredding](https://arxiv.org/abs/1404.7078) builds nested results from a fixed set of flat queries.
- [Quail](https://github.com/fsdatalab/quail) inspired the idea of planning model calls alongside other query steps.

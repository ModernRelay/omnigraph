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

GraphQL becomes Omnigraph's query language, and its only one. GQ is retired.
Its text, parser and type checker go, and stored queries are converted. Storage,
branches, commits and policy stay. The typed plan and the engine stay too, and
gain limits for each parent, tree assembly and a guard for each written field.

This is not a GraphQL API in front of a database language. **GraphQL is the
database language.** Each graph's accepted `.pg` schema generates a typed
vocabulary of valid questions and changes. Omnigraph defines exactly what each
of them means, and compiles a whole request into one plan against one version
of the graph.

The reason is correctness. Omnigraph's users are agents. An agent writes a
query that nobody reviews and acts on an answer that nobody checks. For that
user, **the language itself is a correctness mechanism**. It should make a wrong
question hard to write and an ambiguous question impossible to run. A
vocabulary generated from the schema can do that. GraphQL supplies the grammar,
the type system, the validators and the tools to build it on.

The argument is in [Motivation](#motivation) and [Why GraphQL](#why-graphql).
The [principles](#principles) decide every later question. The exact rules are in
[Design](#design), and [What replaces GQ](#what-replaces-gq) covers the change.

**Proposed [contract](../dev/contract.md) impact.** Keep E1–E5, E7,
`read:2`, `read:5–6`, `read:10`, `read:12`, `write:1–3`, `write:6–7` and
`schema:1`. Extend E6, `read.sees`, `read:1`, `read:3–4`, `read:11`,
`write.sees` and the time boundary. Clarify [Not promised](../dev/contract.md#not-promised).
Add per-field write guards and a way to ensure a link exists on a branch.
Close `D25` and `G14`. See [Contract changes](#contract-changes) for the scope of these decisions.

## Motivation

### A query language used to be half of a system

SQL was designed for a person at a terminal. The language found the rows. The
person supplied everything else, and Cypher and GQL kept that arrangement. An
agent supplies none of it, so each part needs a new home.

| What the person supplied | What happens with an agent | Where it has to go |
| --- | --- | --- |
| Knowledge of the data: which names repeat, which dates are missing | It sees names and types, and guesses the rest | The schema, and a vocabulary generated from it |
| Intent, held in mind while reading the result | The intent is in a prompt and the query is somewhere else. Nothing compares them | Expectations written in the request and checked by the engine |
| Doubt: "zero customers in Berlin can't be right" | Zero rows is taken as the answer | Refusals where a mistake can be recognized, a stated expectation where it cannot, and answers that say what they rest on |
| Review by a colleague | Thousands of queries, none reviewed | Validation before anything runs |
| Memory of last week | Every session starts cold | Past states and changes as part of the language |

### Wrong queries run

Models write fluent queries. The mistakes that remain are the ones that no
engine reports.

- In [one study](https://arxiv.org/html/2503.11984v2), 98.8% of a model's SQL
  errors on one benchmark and 98.7% on another were semantic. The query was
  valid and did not mean what was asked.
- In a [2026 benchmark](https://arxiv.org/html/2602.11745v2), six large models
  wrote Cypher that parsed 95% to 97% of the time and gave the right answer 48%
  to 54% of the time.
- Asking a model to review the query does not help much. In
  [another study](https://doi.org/10.14778/3836663.3836721), a direct review
  accepted 77.5% of the wrong queries.
- An explicit failure does help. In
  [1,920 trials](https://arxiv.org/abs/2610.10062) with injected tool faults,
  agents treated the failure as a problem in 91.3% of cases when the tool
  returned an error, and in 58.8% when it returned a plausible wrong value.

The last figure is the brief for this design: **turn a plausible wrong answer
into an explicit refusal.**

We ran seven common mistakes on a small service graph, as SQL in SQLite and as
GQ in Omnigraph 0.18.1. SQLite is a permissive engine and reported none of
them. GQ refused two.

| Mistake | SQLite | GQ today | In this language |
| --- | --- | --- | --- |
| Join three incidents and four dependencies, then count the incidents | 12 | 12 | 3, whatever else is selected |
| Test for the status `actve` | Nothing | Nothing | Refused. It is not a status |
| Ask for services not reviewed since January | Leaves out the one never reviewed | Leaves out the one never reviewed | Refused until the author says what a missing date means |
| Put no link between two types | All 15 pairs | All 15 pairs | Cannot be written. Links are fields |
| Take the first two with no order | Two arbitrary rows | Two arbitrary rows | Refused |
| Test for equality with null | Nothing | Refused | Refused. The test is `isMissing` |
| Compare a number with a word | Nothing | Refused | Refused |

"Nothing" is the dangerous result. To an agent it reads as "nobody matches".

### What agents ask

The language follows from the [work](../dev/workload.md), and not from the
feature list of an older language.

| Work | A real question | In the language |
| --- | --- | --- |
| Look up | "Everything about billing: its owner, incidents and dependencies" | A nested selection |
| Find | "Have we seen an error like this? Only open ones" | `search` or `nearest`, then `where` |
| Count and rank | "Which five services have the most open incidents?" | `…Totals`, `…Groups` |
| Find gaps | "Which services have no owner, or were never reviewed?" | `exists: false`, `isMissing` |
| Trace impact | "What breaks if the payments database goes down?" | Reverse links, `hops` |
| Read many texts | "What caused last quarter's incidents?" | [Future development](#future-development) |
| Look back | "What had we recorded by 1 March? What changed since I looked?" | `@at`, `…Changes` |
| Record | "Remember that Ann owns billing" | `upsert`, `link` |
| Change safely | "Retire this service, only this one, and only if nothing changed since I read it" | A key, `@expect`, `@ifHead` |

One test decides what else belongs: **could the agent do this itself from a
small answer?** An agent cannot read a million rows, follow links it has not
seen, search by meaning or keep a promise about concurrent writers. The
database must do those. An agent can do arithmetic, ask a second question and
write a paragraph. So running totals, report formatting, merged lists and
hand-written joins stay out. They solved problems that belonged to printed
reports and slow connections.

## Why GraphQL

GraphQL is known as a way for web pages to fetch data. Four of its properties
make it a strong foundation for a database language, and they reinforce each
other.

### The schema defines the language

A schema usually describes data. Here it also generates the language. `Service`
becomes `services`. The edge `DependsOn` becomes the fields `dependsOn` and
`dependents`, and only services have them. The status `retired` becomes a word
that is legal in a status filter and nowhere else. A date that can be missing
gets a filter that demands a decision about missing dates. A declared key
becomes an exact way to address one entity.

A general language checks a query against a schema. A generated language is made
from the schema, so many wrong questions have no spelling at all. The
standard GraphQL validator enforces the result. Much of the database's type
system comes for free: names, types, fixed values and required decisions, with
the line and column of each mistake. The [other checks](#validate-and-collect-the-operation)
are ours to write.

### The shape of the result expresses intent

A service has three incidents and four dependencies. Joining both lists into
one set of rows gives twelve pairs. Counting the incidents in those rows gives
twelve, unless the author compensates for the join. The graph already knows
that incidents and dependencies are independent. The query should preserve that.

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
still contains three and `count` becomes four. The limit belongs to one field.
Moving it to the service would ask a different question.

Nesting says which facts belong together. A condition on the parent, a
restriction on a child list and a count over that list each have their own
place. A whole class of mistakes disappears. In
[one study](https://arxiv.org/abs/2611.29009) of eight agents, joins that
multiplied rows spoiled 18.4% of runs before the authors gave the agents extra
information about the data.

### The meaning is ours to define

The GraphQL specification covers syntax, types, validation and how fields are
collected. It says nothing about what a filter keeps, what a count counts, what
a traversal reaches or what a mutation commits. For a web API this is a gap. For
a database it is the opening we need. We can define missing values, order,
duplicates, traversal and write safety exactly, and still use standard syntax
and tools.

SQL and Cypher do not offer that. Their rules for nulls, duplicates and order
are part of the language. A strict SQL would look like SQL and behave
differently, and a model would trust the rules it already knows. That is worse
than an unfamiliar language.

Models also know the habits of other GraphQL servers. Those fail loudly here.
`edges { node { … } }`, `first: 10` as an argument, `order_by` and `_eq` are all
refused by the standard validator, because the generated schema has no such
words.

### The whole request is one program

GraphQL has a reputation for one database call per field. That is how many
servers run it, and the language does not require it. Omnigraph compiles the
complete request. The planner can narrow the services first, fetch the incidents
of many services together, stop at three for each and enforce one snapshot and
one budget. A mutation can check every precondition before it publishes
anything.

### What GraphQL lacks

Validation alone does not make an answer right. In
[one test](https://arxiv.org/html/2611.19982v1), 85.7% of a model's GraphQL
queries fit the schema and 58.4% matched the expected query. Exact matching is
strict, so some of the others may be correct. The rest of the gap is why we need
our own meaning, guards and refusals.

| A database needs to | Standard GraphQL | Here |
| --- | --- | --- |
| Filter, sort and limit | Undefined. Each server invents its own | One definition, generated for each type |
| Say which step comes first | [Arguments have no order](https://spec.graphql.org/September2025/#sec-Language.Arguments) | `steps`, a list that runs in order |
| Count, total and group | Undefined | `…Totals` and `…Groups` |
| Follow a link several times | Write out each level | `hops` |
| Compare two items | Not possible | Names and `_expr` |
| State what should come back | Not possible | `@expect`, keys and `@ifHead` |
| Keep a condition the author wrote | A variable that is not sent removes its argument | `NO_VANISHING` refuses the request |
| Answer fully or not at all | Can return part of the data beside an error | `data` or `errors`, never both |

There are costs. Requests are longer, which matters to people and hardly at all
to agents. The generated schema is large, so an agent works from a
[shorter guide](#how-an-agent-learns-the-language). Comparing two linked items
takes several lines.

### Why replace GQ

GQ got a lot right: typed links, finite hops, refusals with a code and a fix,
and one commit for each read. All of that is meaning, and it stays.

Could we improve GQ instead? In part. A few new checks would stop the misspelled
status, the unlinked pair and the limit without an order. They would not stop the
wrong count, because GQ returns flat rows. An author who remembers
`count(distinct …)` gets three. The right answer should not depend on
remembering, and that needs a result tree. Ordered
steps, expectations and a stated treatment of missing values then each need new
grammar. At the end we would have designed a second GQ, and we would still be the
only people with a parser, a validator, an editor and examples for it.

GraphQL already has the tree and a place for each of the others. We still write a
generator, our own checks and the translation, so this does not remove work. It
moves our work from grammar to meaning, which is the part nobody else can do
for us. GQ's front end is about 8,800 lines without tests, and a grammar and
parser are the parts of it that we stop owning.

**GraphQL is not a second path beside GQ.** Two languages need two guides, two
skills and two sets of tests, and an agent will mix them. GQ gets no new
features once this is accepted, and one release removes it.

The best time is now. Omnigraph is before 1.0, and no document promises that
query syntax stays the same (`D26`). Every month adds stored queries, clients
and habits that would have to move later.

## Principles

These ten rules decide the design. When a later question is not covered by this
RFC, they decide that too.

1. **Agents are the main user.** They write quickly, read literally and act at
   once. An extra word costs them almost nothing. A wrong answer can cost
   everything they do next. So the language asks for more than SQL does, and we
   judge it by one thing: how often a request runs and is wrong.
2. **A wrong question does not run.** If a rule can be a type, the generated
   schema enforces it. If it cannot, a check refuses the request before
   execution. A refusal names the place, the reason and the fix, because it is
   often the only feedback the agent gets. Where only the spelling differs,
   normalise. Where the meaning could differ, refuse. Never guess.
3. **Nothing important is silent.** Missing values, order, duplicates, direction
   and cut-off results are written in the request, refused, reported in the
   answer, or listed in [one table of defaults](#what-silence-means).
4. **Authors state what they expect.** They say how many results, which exact
   entity, and which commit the decision rests on. The engine checks it. A
   mismatch is a failure and not a warning, because an agent can ignore a
   warning.
5. **The shape is part of the meaning.** Each object is one entity in one place.
   A list belongs to its parent. Adding a field adds to the answer and never
   changes the rest of it.
6. **One request, one meaning, one plan.** A request has the same meaning
   whether it runs locally, from storage or over HTTP. A small set of typed
   steps defines the answer. The planner may change how it finds that answer
   while preserving what the steps mean.
7. **An answer carries its evidence.** It names its commit, says what was cut
   and reports whether a ranking searched everything. It arrives whole or
   not at all.
8. **The database does what the agent cannot.** It shrinks a large graph to a
   small answer, follows links, finds by meaning and keeps guarantees. What an
   agent can do from a small answer stays out of the language.
9. **Facts and judgements stay apart.** A write selects its targets using
   stored facts and explicit inputs. A model's judgement cannot select
   those targets in the same request.
10. **Extend the standard, never fork it.** Every request parses and validates in
    a conforming, unmodified GraphQL implementation. The added power comes from
    generated types, arguments and directives.

## User and operational behavior

The examples use a small graph of services, the people who own them and the
incidents that affect them. The [schema](#generate-the-language-from-the-accepted-schema)
is in the design section.

### Decide which services qualify and which incidents to show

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
| Directives | `@branch` and `@at` select the view. `@ifHead` and `@expect` assert preconditions. | They govern the operation or require it to fail. A successful assertion leaves the field's meaning intact. |
| Additional validation | Scope, bounds, safe inputs and cross-field rules | A type alone cannot say whether a preceding step established an order or a bound name is visible here. |
| Response `extensions` | Commit, cuts and ranking coverage | A client needs these facts even when it selects no corresponding data field. |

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

Node and edge names occupy [separate namespaces](../user/mutations/shared-type-names.md).
Give the edge object and ordinary edge mutations an `Edge` suffix. A node
and an edge both named `Link` then yield `Link` and `LinkEdge`, with
`insertLink` and `insertLinkEdge`. The verbs `link` and `unlink` already
identify an edge. Bind each generated name to its kind and schema identity.

A suffix alone cannot handle a node already named `LinkEdge`. Within each
GraphQL namespace reserve the built-ins and system fields first. Keep
property names. Qualify every remaining collision, including a traversal
that would hide a property, using the reserved `_g` prefix, a role tag and
the original name components encoded separately as lowercase UTF-8 hex,
separated by underscores. Include owner, kind, direction and operation
where relevant. For example, the colliding edge type becomes
`_gEdge_4c696e6b`. Apply the same escape to invalid or reserved spellings.
Expose the mapping through introspection and report changed names during
schema planning. Never choose by declaration order or silently retarget a
stored operation.

For enum members, first replace each hyphen with `__`. Use the result only
if it is a legal GraphQL enum token, avoids the reserved `__` and `_e`
prefixes, and decoding non-overlapping `__` pairs left to right exactly
recovers the original. Otherwise use `_e` followed by lowercase hex of
the original UTF-8 bytes. Include the original in the description.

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

### What silence means

An agent will leave things out. This table is the complete list of what happens
then. A default that is not listed here is a bug.

| The request does not say | What happens |
| --- | --- |
| The order of a list | No order is promised, and `first` is refused |
| A limit | The whole list, or a refusal if it is over the budget. It is never cut without a report |
| What a missing value means in a comparison | Refused |
| `where` on a read | Every item |
| `where` or `@expect` on a plural update or delete | Refused |
| `@expect` on a read | No check |
| `hops` | Exactly one |
| Whether parallel links count twice | A link returns each item once. `…Edges` returns each link |
| Where missing values sort | First ascending, last descending |
| How ties break | By identity, or by the whole key in a group |
| What `sum`, `avg`, `min` and `max` do with missing values | Leave them out. `count` still counts the item |
| What group an item without the link belongs to | The group whose key is missing |
| Whether anything had to be found | An empty list is a true answer. Use `@expect(rows: ONE)` when one must exist |
| Whether `unlink` had to find a link | Finding none is allowed |
| `@ifHead` on a mutation | The change lands on the newest commit, and can overwrite one made since you read |
| The branch | `main` |
| The version | The newest commit at the start of the read, named in the answer |
| A value for an ordinary variable that is used | Refused, unless the declaration has a default |

The direction of a link cannot be left out, because it is part of the field's
name.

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

### How an agent learns the language

The largest of seven example graphs generates about 6,000 lines of GraphQL
schema. An agent should not read that. It needs three things.

- **The `.pg` schema**, which Omnigraph already serves. It is short, and the
  generated names follow from it by the rules above.
- **One page of patterns**: the examples in this RFC, the table of defaults and
  the common habits from other languages beside their correct form. For example,
  `limit: 10` becomes `steps`, and `reviewed: null` becomes `isMissing`.
- **Refusals that teach.** Each one has a code, a position and a fix.

Test the page against the compiler. Every example on it must validate, and every
check code must appear on it. Then the guide cannot drift from the language.
Editors and client generators use the full schema through introspection.

### Validate and collect the operation

Parse and validate the complete document against the generated schema.
**An argument the author wrote cannot disappear during binding.** Preserve
which arguments and input members were written before coercion. After
applying defaults and coercing variables, verify them recursively on every
invocation, including stored operations. Reject an ordinary variable
reference that resolves to no value. Explicit null remains valid where the operation
defines it, such as clearing a nullable property.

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

Assignments are constants per invocation. Omission preserves a value on a
patch, null clears a nullable property, and `clear` lists nullable properties
to clear explicitly. Reject an empty update, overlap with `set` and changes
to a key.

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

Compare `@ifHead(commit:)` at publication. A moved named head is a
terminal `PreconditionFailed`. Apply the [existing retry rules](../dev/writes.md)
to the whole mutation. A write that selects existing rows, including an
update, delete, upsert, link, unlink or a batch containing one, must retain
the first attempt's branch incarnation and accepted schema identity. Refuse
drift with `ReadSetChanged` even if the text would still type-check. The
engine's exception for pure inserts and replacements does not extend to a
batch that reads existing rows.

On a permitted retry, capture a fresh view, recheck authority, repeat
selection and check all guards again. Keep request constants fixed. An
internal retry is distinct from a caller replaying a request after losing
the reply. Writes have no request identity (`G7`). A replay can overwrite
a later edit or insert another unkeyed edge.

### Compile once and assemble the tree

The proposed `omnigraph-graphql` crate owns generation, validation and
translation. It has no storage access. It lowers the collected operation
to typed scans, traversals, filters, correlated tests, reductions, sorts,
cuts, ranks and guarded writes. The planner sees these together with the
response shape. The planner and engine never see GraphQL text, as they never see GQ text
today. Today's plan holds one pipeline, one order and one limit, so it has to
grow to hold several related lists. There is no query text generation or
resolver per object.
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

| Statement | Decision |
| --- | --- |
| E6, `D9` | Project the shared failures into GraphQL errors and require read access for served mutations. Operations outside the language keep their policy scope. |
| `read:1`, `D10` | Return trees with separate target and edge multiplicities. Require a total order for cuts, including group ties. |
| `read.sees` and `read:3` | Add selection by recorded creation time. Keep supported type renames readable by identity and retain the refusal for renamed properties (`D18`). |
| Commit, the time boundary and [Not promised](../dev/contract.md#not-promised) | Permit comparing recorded timestamps to a cutoff on the captured lineage. The exclusion covers reconstructing past wall-clock visibility. Timestamps imply neither publication order nor business validity (`D22`). |
| `read:4` | A rank acts on the input at that step. Filters after its cut do not refill the list. Preserve search coverage reporting. |
| `read:11` | Remove `now()` from the values that come from outside the commit. The caller supplies the time as a variable. |
| `D25`, `G14` | Close both. They describe an earlier draft of the language. This RFC decides those statements, and a cut without an order is refused. |
| `write.sees`, `D3` and new write rules | Allow a named head on GraphQL mutations. Guard each field inside the publishing attempt. Ensure a link by full key or an unambiguous directed pair. Preserve unkeyed parallel edges and existing retry rules. |

These decisions become the contract for every query at the cutover. They do
not settle the broader open questions or close the existing search, no-op publication and retry
gaps (`G3`, `G6`, `G7`).

## What replaces GQ

GraphQL is the only language after the cutover, so everything GQ does today needs
an answer: a form here, a home elsewhere, or a reason to drop it.

| GQ today | After the cutover |
| --- | --- |
| `match` with a type, properties and filters | A root field with `where` |
| Traversal in either named direction, and `{m,n}` | Link fields, `@inverse` and `hops` |
| `not { … }`, `exists { … }` | `none`, `exists` |
| `count { … } > n`, `sum(…) { … } > n` | `…Totals` inside `where` |
| Comparisons, `in`, `contains`, `starts_with` | The same tests in each filter |
| Aggregates and grouping in `return` | `…Totals`, `…Groups` |
| `distinct`, `count(distinct …)` | Not needed for items, which appear once. `…Groups` gives the distinct values of a property |
| Edge bindings and their properties | `…Edges` |
| `search`, `bm25`, `nearest` | The `search` and `nearest` steps |
| `search` inside `exists { … }` or `count { … }` | Dropped. A ranked search may leave matches out, which would silently change a test or a count. Start from the matching items, or use `contains` |
| `insert`, `upsert`, `update`, `delete` | The same words, one field per type, and also `link` and `unlink` |
| Branch, snapshot and expected commit as request options | `@branch`, `@at`, `@ifHead` |
| Flat rows | The tree. `export` still writes one record per line. One sorted list of pairs has no form |
| `now()` | The caller sends the time as a variable. The read can then be repeated exactly |
| `branch`, `commit`, `show` and `set` statements | Commands, routes and request settings. Most exist already |
| `load csv`, `explain` and the engine catalogue | Commands and route options. They are operations and not questions about the graph |

Seven more need a decision before the cutover, and each has a proposal in
[Unresolved questions](#unresolved-questions).

The logic tests decide when this is finished. `omnigraph-gqt` holds 576 case
files. Each one is ported to GraphQL, or removed with a recorded reason.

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

This is a breaking change, and it happens once.

- **Stored graphs do not change.** There is no data migration, and existing
  graphs open as before.
- **Every query and every client that reads rows changes.** The text is
  different, and an answer is a tree. The HTTP contract version moves with it.
- **There is one release of overlap for stored queries.** GraphQL is a preview
  until then. The release before the cutover can store both languages, so that
  operators can move a running cluster. GQ is already frozen, and no guide
  recommends it. The overlap is for moving, and it is not an alternative.
- **Credentials that can only write need one more permission.** A GraphQL
  mutation needs `read` as well as `change`.
- **Conversion is checked.** `omnigraph queries convert` starts from the checked
  GQ query and not from its text. For a read, it runs both on the same commit
  and compares the distinct items and their values. For a mutation, it runs each
  on its own temporary branch and compares the resulting graphs. Where the
  meaning cannot be carried over, it says so and writes nothing.

Stored queries cross a durable boundary. The cluster currently persists
`{digest}.gq` and can quarantine a graph on a parse failure. Version the stored
resource and include its language in its identity, digest, deployment,
activation, backup and recovery. The cutover release refuses to activate a
cluster that still holds `.gq` entries, and lists them. Require incompatible
readers to refuse the format before use.

[Edge keys](../user/schema/index.md#constraints) can be declared only at
type creation. Existing graphs can use `link` without a key migration.
New edges may carry `@inverse` metadata. Existing schemas work with derived
reverse names. The current migration planner does not generally allow
changing annotations on accepted edges. Adding or changing `@inverse` there
requires explicit migration support and revalidation of stored operations.

**Reverting.** Until GraphQL operations can be stored, turning off one route
returns everything to today's behavior. During the overlap release, stored
GraphQL operations must be removed first. After the cutover, going back means an
older release, an older cluster format and the original query files. Treat the cutover as a one-way decision.
That is why it has its own gate in the [rollout](#rollout).

## Alternatives

### Another language

| | SQL | Cypher and GQL | GQ | GraphQL here |
| --- | --- | --- | --- | --- |
| Links are part of the language | No. Joins are written by hand | Yes | Yes | Yes, as generated fields |
| A misspelled property | Refused | Cypher returns null. In GQL it depends on the graph type | Refused | Refused by the standard validator |
| A missing value in a negated test | Dropped silently | Dropped silently | Dropped silently | The author decides |
| The answer | Flat rows | Flat rows, nested by hand | Flat rows | A tree |
| Room for our rules | Only by breaking its own | Only by breaking its own | Yes, with new grammar | Yes, in types, arguments and directives |
| Tools we do not have to build | Many | Some | None | Many |

- **Improve GQ.** This costs least today, and nobody has to migrate. See
  [Why replace GQ](#why-replace-gq) for why it is not enough.
- **Keep GQ and add GraphQL beside it.** Also no migration. Every feature,
  guide and test then exists twice, for good.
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

The proposed vocabulary cannot express arbitrary correlated
subqueries, set inclusion between two dependency lists or a single total
across two to-many links that retains parents with no matches. Grouping
incidents by owner omits owners with none. General path algorithms, window
functions, subscriptions and federation are outside this decision.

## Evidence and tests

The studies in [Motivation](#motivation) show how other languages fail their
AI authors. They do not show that agents do better with this one. That has to
be measured once the preview runs, by counting requests that run and are wrong.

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

Use the [existing test owners](../dev/test-ownership.md). Each phase
requires all applicable cases to pass.

| Owner | Required evidence |
| --- | --- |
| Front end and compiler | Check every example, shared node and edge names, suffix and traversal clashes, reversible enum escapes and lossless scalars. Reject omitted or null `max` and `steps` bindings before execution, including in stored calls. Cover nested empty filters, symbols, fragments and conflicting directives. |
| Executable definition of the core | Before the engine work, write down what each step returns on any small graph as a runnable definition in Lean. Use it as the expected answer on random graphs. Prove the planner rules that move a filter, a count or a limit. |
| `omnigraph-gqt-core` and `omnigraph-gqt/cases` | Compare complete typed trees and errors to independent results. Cover Boolean truth tables, missing values under negation, empty lists, equal names, ties, parallel edges, diamonds, aliases and filters around a cut. Adding a sibling or display field must preserve prior counts. |
| Engine `writes.rs` and `failpoints.rs` | Prove one publication for a changing success and zero on guard failure. Distinguish 0 + 2 from 1 + 1. Race a second match and a moved head. Cover staged lookup, cascades, unchanged matches, lost replies and `ReadSetChanged` on schema drift. |
| Edge mutation cases and engine failpoints | Race two `link` calls on an unkeyed pair. Check one surviving id, unchanged properties on reuse, refusal on parallel matches, explicit insertion and deletion by id, composite keys and parallel edges after merge. |
| Engine `schema_apply.rs`, `search.rs`, `integration/point_in_time.rs` and `integration/changes.rs` | Distinguish type renames, property renames and re-created identities. Assert `op` on changes. Exercise reclaimed winners, equal and skewed timestamps, late proposals, forks, merges, reverts, coverage and unavailable search. |
| Server `auth_policy`, `data_routes`, `mcp`, `openapi` and CLI `cli_data` | Deny wrong-kind writes and unauthorized endpoints without effects or data leakage. Verify operation selection, response paths, limits, dispositions and API contract. |
| Cluster, `omnigraph-formats`, server `stored_queries` and `boot_settings` | Restart, restore and downgrade across the overlap release. Refuse unknown formats before activation. At the cutover, refuse a cluster that still holds `.gq` entries. |
| Conversion | For each GQ case, compare the converted query's values with the original at the same commit. Refuse to write a file when the meaning cannot be carried over. |
| Benchmarks and DST | At fixed query shape, increasing parent count must not increase logical subplan count. Measure rows and peak bytes for sibling fan-out. Verify shared limits and account for changed storage operations in the cost golden. |

Reuse the existing [Lance 15.0.0](../dev/lance.md) integration for pinned
reads, detached writes and search under the [compatibility fences](../dev/lance-fences.md).
Graph lineage, field cardinalities and response assembly belong to Omnigraph.

## Rollout

GQ takes fixes only from the day this is accepted.

1. **Reads, as a preview.** Prove the front end and tree plan. Enable selections,
   filters, ordered steps, traversals, totals, groups, references, `@expect`,
   `@branch` and `@at(commit:)`. Omit unsupported fields from the schema.
2. **Guarded mutations.** Require staged edge lookup, per-field guards,
   policy checks, `@ifHead`, schema checks on retry and one publication.
3. **Ranking and history.** Enable search once coverage and cut reporting
   pass. Independently gate `@at(time:)` and `…Changes` on bounded history,
   authorization and endpoint tests.
4. **Stored operations and conversion.** Enable persistence after format, restart
   and downgrade checks. Ship `omnigraph queries convert`. This is the overlap
   release.
5. **Cutover.** Remove the GQ grammar, parser, type checker, linter, routes and
   stored format in one release. Move the documentation, the agent skill, the
   MCP tools and the examples to GraphQL in the same release. The gate is:
   every row of [What replaces GQ](#what-replaces-gq) is settled, the corpus is
   ported, and every stored query we know of converts or has a recorded reason.

Move `implementation` to `in-progress` with the first implementation,
`partial` when the preview ships and `complete` after the cutover.

## Unresolved questions

GQ can do seven things that this design does not yet cover. Settle each before
the cutover. None blocks the preview.

| Question | Proposal |
| --- | --- |
| How are two rankings combined, as `rrf` does today? | Add a `fuse` step that takes a `search` and a `nearest`. Fused ranking is part of the [most common read](../dev/workload.md), so this one cannot be dropped |
| Can `nearest` take text, as it does today? | Yes, as `nearest: {embedding: {text: "…"}}` through the configured embedding provider. Agents have text and not vectors, so this one cannot be dropped either |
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

What caused last quarter's incidents? When the answer is buried in
thousands of titles, a model could classify them and the database could
count the results. This section sketches an optional extension. Retiring
GQ does not depend on it.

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

The graph records no property for whether customers noticed. A model
reads open incident titles and scores each one. The query asks for the
five newest incidents scoring at least 0.8.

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

The model gives each title one label. The database counts the labels.
This would extend `by` with a computed grouping key so the caller can
get four counts from thousands of titles.

### Limits and evidence

- **Fixed input.** `read` names string properties of the item. The model
  sees their text and the question, and nothing else from the graph.
- **Fixed output.** Refuse an answer outside `into`. Refuse a quote that is
  not in the text word for word. There is no step that writes free text. The
  agent can write a summary itself from a small answer.
- **Bounded.** Require `atMost` and count the items reaching the step in
  the written order. In the first example, 501 open incidents must trigger
  a refusal even if the first five titles qualify. With 500 or fewer,
  finding five matches fills the list. To decide whether to report `more`,
  find a sixth match or exhaust the input. Optimizations must preserve
  both the refusal and the completeness report.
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

Before adopting these steps, specify how `use_model` changes E6 and how
model answers affect repeatability under `read:11`. Use a mock provider
to test limits, permissions, cache reuse, invalid labels, altered quotes
and failures. Measure errors on labelled data, including text that tries
to steer the model.

## Decision log

- **2026-12-27** — Initial proposal.
- **2026-12-27** — Review made grouping explicit, applied ordered steps
  inside link tests, separated identity from cardinality and placed guards
  inside publication attempts. It also specified snapshot time, response
  metadata and the compatibility gate for stored operations.
- **2026-12-27** — Added `judge`, `classify` and `quote` as separate, opt-in
  model steps. No step writes free text and none can select a write.
- **2026-12-27** — Extended `link` to unkeyed edges, separated presence
  from insertion, and retained the engine's retry and rename rules. Added
  Boolean and missing-value tests, protected argument binding, qualified
  colliding names and made enum spelling reversible. Aligned `op` and the
  exclusion for past wall-clock visibility with the contract.
- **2026-12-28** — GraphQL became the only language and not a second front end.
  Added the argument, the principles, the table of defaults, the replacement
  of GQ and a cutover. Refused `MATCH` under a negation. Listed seven GQ
  capabilities that still need a form.
- **2026-12-28** — Moved model-assisted queries to future development.
  The cutover has no dependency on model calls or their permissions.

## Where these ideas come from

- **Rust** makes risky choices explicit and gives errors that suggest a fix.
- **SQL** lets the author describe the result and the planner choose how to find it.
- **GQ** supplies typed links, bounded traversal, coded refusals and a consistent read view.
- [EdgeQL](https://docs.geldata.com/reference/reference/edgeql/cardinality) checks possible result counts at compile time.
- [Blood](https://github.com/anomalyco/blood) inspired [row expectations](https://github.com/anomalyco/blood/blob/dev/pkg/sql/README.md), [one page of defaults](https://github.com/anomalyco/blood/blob/dev/docs/blood-defaults.md) and [testing the guide against the compiler](https://github.com/anomalyco/blood/blob/dev/compiler/drive/skill_drift_tests.blood).
- [Query shredding](https://arxiv.org/abs/1404.7078) builds nested results from a fixed set of flat queries.
- [Quail](https://github.com/fsdatalab/quail) inspired the idea of planning model calls alongside other query steps.

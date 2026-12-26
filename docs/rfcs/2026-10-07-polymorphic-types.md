---
rfc: "2026-10-07-polymorphic-types"
title: "Polymorphic types: interfaces, unions and polymorphic edges"
track: maintainer
status: draft
implementation: not-started
authors:
  - ragnorc
  - azimafroozeh
created: 2026-10-07
updated: 2026-12-18
discussion: "https://github.com/ModernRelay/omnigraph/pull/884"
supersedes: []
superseded_by: []
blocked_on:
  - "GQ 3 read semantics and compatibility baseline (PR #1316)"
  - "Differential tests of declared endpoint compatibility and correlated narrowing"
---

# RFC: Polymorphic types: interfaces, unions and polymorphic edges

## Summary

Let a read bind an interface or a union of node types. A declaration determines
which fields the caller can read. The accepted snapshot determines which
concrete rows participate. A node reference always denotes a pair of stable
concrete type ID and existing row ID within the graph's identity domain.

Start with reads over existing concrete tables. Treat the ability to store an
edge with more than one possible endpoint type as a separate decision. A graph
can use the first feature forever without adopting the second. Neither requires
an integer identity migration, a global row allocator or a table per interface.

This proposal follows the [GQ 3 language proposal](https://github.com/ModernRelay/omnigraph/pull/1316),
including its [amendment on polymorphism](https://github.com/ragnorc/omnigraph/blob/89d340f7fc97e37b5728957bdcbd346033243f60/docs/rfcs/2026-11-07-gq-3.md#L3943-L3958).
The examples describe proposed behavior. The GQ 3 baseline still refuses the
new forms. Accepting this document would authorize no change to stored graphs
until the corresponding evidence and compatibility gates are met.

**[Contract](../dev/contract.md).** Keep E1–E7, `read:10`, `read:11`,
`read:12`, `schema:1` and `schema:2`. Extend `read:1` to typed node
references under GQ 3's tie and multiplicity rules. Follow GQ 3's `read:3`
for historical snapshots. Keep the `schema:3` refusal of changed endpoints
through the read phase. The storage phase would change it only for the
validated cases below. Update that statement with the implementation.
The existing publication, authorization and recovery rules continue to apply.

## Motivation

A rule can mention an author or a book. Splitting `Mentions` into two edge
types forces a client to concatenate two reads. In another reported port, a
walk between rules and verses with one to four hops became fourteen reads
joined in Python. A historical schema survey found 23 variants of
`Identifies`. A limit of one target per edge type still allows a single
external ID to identify a person and an organization simultaneously.

Two needs follow. A caller should be able to read a common projection and
order the result once. An edge should eventually enforce a constraint over
all possible targets. The first is a language and planning problem. The
second changes stored identity, validation, migration and compatibility.

The workload ranges from one key in a small set of types to a wide read
with few results per table. Opening more tables to answer a selective query
is a real cost. Preserve one accepted snapshot, bound work across all arms
and make the cost observable. A small final limit alone bounds neither
table opens nor work.

## User and operational behavior

### Schema

An interface declares a contract. A union lists the alternatives explicitly.
Each node still belongs to exactly one concrete table. Existing interface
declarations and concrete edges suffice for the first examples.

```pg
interface Named { name: String }
interface Tagged { tag: String? }
node Person implements Named, Tagged {
  slug: String @key
  age: I32?
}
node Company implements Named { slug: String @key }
edge WorksAt: Person -> Company
```

Assume a person and a company have the same slug `alice`. Both can occur
in one read. A second way of reaching Person through Tagged does not
duplicate that table's rows.

```gq
query directory() {
  match { $x: Named | Tagged }
  return { $x.@type as $kind, $x.@id as $id }
  order { $kind, $id }
}

query people() {
  match { $x: Named, $x: Person }
  return { $x.name as $name, $x.age as $age }
}

query employers() {
  match {
    $x: Named,
    optional { $c: Company, $x worksAt $c }
  }
  return { $x.@type as $kind, $x.name as $name, $c.name as $employer }
}
```

`directory` cannot project `name` because Tagged does not declare it.
`people` can read `age` after narrowing. In `employers` each job produces a
row. A company or a person with no employer produces one row with a null
employer. Narrowing the outer population to Person would discard the
companies. This example is the reason to admit a traversal that fits only
some rows of its source.

Only the later storage phase adds declarations such as these.

```pg
node Rule { slug: String @key }
node Author { name: String }
node Book { title: String }
edge Mentions: Rule -> Author | Book
node ExternalID { value: String @key }
edge Identifies: ExternalID -> Named @card(0..1)
edge RelatedTo: Named -> Named
```

With the preceding declarations, a caller binds the target and reads its
type directly.

```gq
query mentions() {
  match { $r: Rule, $target: Author | Book, $r mentions $target }
  return { $r.slug as $rule, $target.@type as $kind, $target.@id as $id }
}
```

### Queries

**Types and populations.** A binding carries its declared bounds. A union is
a disjunction of named bounds. A second type declaration for the same
local name conjoins a bound at that point. A concrete bound fixes the one
possible concrete type. Preserve each interface bound even when it has zero
or one current member. A data `union` of reads still follows GQ 3's row
shape and multiplicity rules. It is a different operation from a type union.

Read a property through an interface only if that interface declares it or
inherits it. For a union, every alternative must provide it. Apply the
common-property rules of [typed edge alternation](../adr/2026-09-30-typed-edge-alternation.md)
to the declared property types. Require compatible scalar and list shapes,
take the nullable result if any arm is nullable, combine enum domains and
widen an enum with String to String. Refuse incompatible property types.
For a conjunction, any bound can supply a property. Multiple declarations
of that property must agree. `$x: Named, $x: Tagged` can read both `name`
and `tag`. An empty population still has a fully checked descriptor.

**Compatibility.** Decide whether two bounds can overlap using declarations.
A concrete type fits itself and its declared interfaces, including inherited
ones. Two different concrete types are disjoint. Two interfaces may overlap
even if no current node implements both. Incompatible required declarations
rule out that conjunction. For unions, keep compatible alternatives. Refuse
a narrowing or named traversal if every alternative is impossible. Detect
incompatible declared properties when checking the bounds, even if an
earlier match returns no rows. Bound the work to decide compatibility with
the plan budget. Do not materialize an exponential expansion of the formula.

Membership is evaluated against the current accepted catalog. A compatible
pair with no common rows yields an empty relation. This trades an early
diagnostic for legality that survives the addition of an unrelated
implementor. A misspelled type, a known disjoint concrete endpoint and an
unavailable property remain errors. Neither an empty population nor a
singleton makes an otherwise invalid operation legal.

**Scope.** `$x is Person` tests the concrete type and does not change
property access. It returns unknown on a null reference. A same-scope
`$x: Person` filters and narrows from that element onward. Earlier expressions
keep their type. Do not rebind an outer name inside a block. An edge tests
each actual endpoint against its declaration. A nonmatching outer row
contributes no inner match. The enclosing `optional`, `exists`, `not exists`,
`count` or aggregate then applies its ordinary GQ 3 rule. A separate local binding still has to satisfy the connected-pattern
rule. Equality alone does not grant permission to form a product. Equality of potentially overlapping references
compares both parts of the identity. Reject provably disjoint reference types.
Equality involving null retains the language's three-valued semantics.

**Projection.** `$x.@type` yields the concrete canonical name. `$x.@type_id`
yields the stable concrete type ID as a decimal String. A supported rename
changes the former and preserves the latter. The reference comparator orders
the numeric type ID, then the existing row ID using its declared order.
Explicitly sorting a projected string still uses string order. The public
`@id` alone is insufficient to identify an abstract result. Optional bindings
lift these fields to nullable. Reject unknown or impossible type literals
in a type test. Comparing a projected String follows the String rules.

Start with explicit projections. Refuse whole abstract nodes, including under
`distinct`, until their descriptor is defined and implemented on every
transport. The intended shape has `@id`, `@type` and exactly the readable
declared properties. Never let the first row determine columns or leak
member-only properties. Preserve the existing shape of concrete results.
A query call, `let`, `from` or row union that carries references must retain
their declared bounds, nullability and identities. Reject incompatible column
types until the caller supplies a common declaration.

### Traversal and order

Write the source first as in GQ 3. Do not infer the semantic direction of a
named edge from the current members. A planner may expand backwards from a
bound destination. This changes neither the direction nor which endpoint
is tested. Preserve GQ 3's selector rules for alternations and wildcards.
Determine the admissible orientations per declaration. An explicitly named
impossible edge is a diagnostic. Union admitted destination bounds and
deduplicate overlapping *types* when resolving tables. Keep the multiplicity
of matched *edges* that the selected GQ 3 operator requires.

One hop, distinct-neighbor expansion and bounded reachability keep their
own GQ 3 multiplicities. A range uses a typed frontier and visited set per
start. Crossing a type boundary at a later hop requires the same fit check
as the first hop. A range other than the single hop excludes its starting
reference through cycles. A different type with the same row ID is a
different endpoint. Never silently execute just one hop of a range.

Apply ordering, tie resolution, grouping, aggregate finalization, distinct
and cuts at the relation where GQ 3 places them. Preserve the distinction
between a reference still in the relation and a scalar already projected
out of it. Hidden node IDs cannot break ties after projection. Use the full
typed reference in every operator that consumes identity. An explicit
`return distinct` on names alone may collapse equal names. An abstract
reference compared to another reference may not collapse across types.

A continuation must fix the snapshot and the complete ordering tuple.
A filter on one component of a composite key cannot resume a page.
This proposal adds no paging protocol.

### Mutations and loads

Phase 1 refuses abstract targets and any mutation selection requiring
polymorphic execution. Concrete operations keep GQ 3 semantics. A later
endpoint write must carry a bound, typed node reference for each abstract
side in `@src` or `@dst`. For a bulk load require the concrete type along
with the existing address, even for an interface with one member. Refuse
a bare key regardless of how many matches exist. Export must round-trip
the same information. No `Type($id)` constructor, `@src_type` or `@dst_type`
query fields are added. Bind the endpoint to inspect its type.
Refuse projecting an abstract side as a bare address or returning a whole
edge that would lose the concrete endpoint type. Before enabling those
results, specify a typed descriptor and round-trip it through export, load,
changes and clients. The same address string can have two referents.

An operator can roll back a query-only deployment by removing unsupported
stored queries and restoring compatible plans. Before enabling new schema
syntax, preserve a whole-root backup. A one-way schema warning means an
older binary can lose access to the entire graph even when the data has
no polymorphic rows.

## Design

### Catalog model

Resolve all type and property names against one accepted schema. Carry
stable IDs in the checked representation, including edge references,
selectors, type tests, property references and change targets. Keep
canonical names for diagnostics. A plan records the identity domain and
schema dependencies it was checked against. An execution or retry cannot
mix a previous member closure with current table pins.

Compute interface membership as a derived view of declarations. Visit each
concrete member once and in stable type order. Validate properties at the
declaration even for an empty interface. Refuse ambiguous canonical names
across kinds, inherited property conflicts, cycles and redeclarations that
lose an inherited key, uniqueness or visibility obligation. Check existing
schemas for these conditions before enabling abstract reads. Do not repair
an ambiguous schema by choosing whichever declaration is visible first.
A concrete-only graph must remain readable so that its owner can migrate it.

Inheritance between interfaces and interface-wide constraints are separate
extensions. Until implemented, refuse the corresponding new declarations.
For inheritance, compute the transitive closure once per accepted schema,
deduplicate diamond paths and require agreement of all inherited
obligations. A key inherited from a property retains its per-table scope.

### Typing and IR

Represent a reference by its typed column and row ID. A constant concrete
type can be supplied by a scan. An abstract column carries the discriminator
through projection, joins and blocks until the last consumer of identity.
Null is absence of the entire reference. Never use a default discriminator
to turn a missing optional match into a real node.

Resolve the stable ID once in the typed IR and use it in the planner, engine
and reference interpreter in the same change. A string name may be printed
or resolved at an input boundary. A downstream operator cannot repeat name
resolution or reconstruct a type from column names. A typed comparison
cannot lower to an ID-only comparison unless the checker proves the same
concrete type for both operands. This proof includes the closing test of an
expansion with both ends already bound. See [the GQ 3 bind pass](https://github.com/ragnorc/omnigraph/blob/89d340f7fc97e37b5728957bdcbd346033243f60/crates/omnigraph-compiler/src/query/check/bind.rs).

The earlier plan in [issue #1079](https://github.com/ModernRelay/omnigraph/issues/1079)
predates the GQ 3 core. Do not change a frozen legacy IR, its pins or its
interpreter. A legacy adapter may erase a proven redundant ID for a
concrete-only query. It must refuse an abstract reference. The GQ 3
reference interpreter and any formal oracle need an explicit representation
or an explicit unsupported verdict. Comparing two evaluators after a lossy
lowering cannot detect the loss. Include source-to-row tests.

### Planning and execution

One logical binding has one set of declared bounds. Resolve a member's
property ID and projection against that member's accepted table. Use
per-table scans and a common output descriptor. A typed empty relation
needs no table open. Multiple declarations that reach the same member
must not multiply the relation. Preserve duplicates from the graph and
ordinary relational operators.

Prune by constant type and parameter values only where doing so preserves
errors, order, null extension and correlation. For example, a test after
a cut cannot generally be pushed into the arms before the cut. Filters
on an optional result cannot remove its outer row during expansion.
A keyed lookup on a common slug still probes every admissible member
unless an independent constraint justifies pruning.

Use the existing pinned Lance scanners for projections, typed filters and
index residuals. Supply the stable type ID as a constant for a concrete
scan. A deferred column read must keep its locator with its table version
and restore the caller's row order and multiplicity. Count from metadata
only for a complete, unfiltered visible population with no duplicate
members. A count of physical rows is insufficient when a predicate, a
visibility rule or a join can change the answer.

Bound planning by the shared plan budget. Charge all member scans, joins,
products, expansions and neighbors to the relevant operation-wide resource
limits, including GQ 3's read work limit. One limit per arm would multiply
the allowance. Bound concurrent opens, memory and cancellation, and fail
the whole read on a failed member. Never return the successful arms alone.
An explain plan shows the resolved members and pruned arms permitted by
the view. Use the then-current plan and explain compatibility procedures
when shapes change. This RFC reserves no version number.

Do not require every table to stay cached. A wide union can evict its own
handles. Measure cold and warm opens, bytes, requests, peak memory and
critical path by member count. Missing index coverage can increase these
costs but cannot omit rows. Use the pinned dataset for uncovered fragments.
Defer graph-index acceleration until its dictionary, adjacency, cache keys
and completeness proofs distinguish concrete types and schema revisions.

### Search across members

A query that selects a heterogeneous population cannot treat independent
per-table BM25 scores as comparable. A static binding determines the
visible corpus, including its declared bounds at the ranking site.
Ordinary filters restrict candidates without redefining document frequencies.
Resolve compatible analyzer and scorer profiles from the declarations.
An actor restriction limits the corpus as well as the results.

Lance 15 offers [global full-text statistics](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/scanner/fts.rs#L432-L505)
for one indexed column. They omit unindexed fragments and ignore scanner
filters. That payload cannot establish the exact caller-visible corpus
across tables. Keep the [exact scoring rule](https://github.com/ragnorc/omnigraph/blob/89d340f7fc97e37b5728957bdcbd346033243f60/docs/dev/lance-fences.md#exact-corpus-statistics)
for null, empty and token-empty values.

Keep abstract ranking unavailable in the first phase. For a later exact
implementation compute one corpus summary over the disjoint visible member
tables. Each qualifying document contributes once. An operator accepting
absolute corpus statistics receives the full summary, including its table.
An operator that adds its own statistics receives only the contribution
from other tables. Derive both from the same per-member facts. Never add
the current arm twice. Compare indexed, unindexed, partly indexed and
filtered paths with a single exhaustive scorer. Refuse unsupported profiles
or modes explicitly. Do not depend on an unverified upstream scanner API.

For vector ranking require compatible dimensions and metrics, enforce the
requested recall semantics per population and merge with the global tie
rule. For reciprocal rank fusion, deduplicate a target by typed identity
within each arm before combining ranks. An author and a book with the same
ID count separately. Preserve GQ 3's arm windows, weights, correlated
populations and rank constant. Cross-member ranking and type-variable
binding (`$x: $t`) remain separate work from the first read phase of Poly.

### Physical layout

Keep one dataset per concrete type and one per edge type. For each
abstract endpoint store the concrete stable type ID in a **required**
column beside the existing address, even for an interface with zero or
one member. Concrete sides stay unchanged. Identify the fields from the
accepted schema. A Lance field ID alone never conveys graph identity.
A missing optional match in a query makes the whole reference null.
It never permits a missing type on a stored edge.

A newly created abstract side requires the type from its first row. To
widen a concrete side, use its original stable type from the accepted
schema to populate the new column for every existing fragment. Preserve
the address. An edge that once pointed to Person `alice` still points to
that person if Company `alice` later becomes eligible. Do not infer the
type from a name, today's membership or an address lookup.

Prefer a column addition over rewriting entire rows. Through the existing
[write path](../dev/writes.md), stage a bounded stream of the original
type ID for each affected fragment. Lance 15's
[fragment column API](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/fragment.rs#L817-L900)
produces fragments and a schema without publishing a dataset head.
Check agreement on field IDs, types, nullability and column order.
Commit the staged fragments together in a detached `Operation::Merge`
with `preserves_nullability: false` for the required addition. Validate
the physical rows, including deleted slots, and the live typed endpoints
before graph publication. An empty table still needs the required
schema. Refuse widening if identity, complete coverage or safe staging
cannot be established. Follow the [compatibility fences](../dev/lance-fences.md)
for the file version, index coverage, Blob files and retention.

A cleanup token may release staged files only after a definitive failure
to commit. A lost response can follow a successful detached commit.
Resolve the outcome before reclamation. Graph publication remains the
only visibility boundary.

Reject missing, unknown, out-of-domain, removed or incompatible type IDs
and dangling endpoints. Required storage catches an omitted column on
the tested insertion paths. Only graph validation can check that the
integer names a permitted type and the corresponding node exists.
Historical images use the contract of the commit that supplied them.

Preflight the schema feature before reading the representation or admitting
a writer. A reader that lacks the feature must refuse. Check the same
contract at publication so an older writer cannot append against a new
schema. A failed stage leaves no visible table change. All pins, lineage,
feature declarations and schema identity are published together.

### Uniqueness, cardinality and keyed edges

Resolve logical endpoints before checking uniqueness, cardinality, referential
integrity, cascades or merge conflicts. A nullable type column cannot
serve as part of this identity. A surrogate uniqueness test admitted two
identical tuples with null tags.

Count degrees per typed source across all target types. Validate both ends
of an update, including the source that lost an edge. Validate the entire
prospective source population when a positive lower bound applies, even
on an `implements`-only change with no edge delta. If Person `x` satisfies
the minimum and newly admitted Company `x` has no edge, the schema change
must fail atomically. Recheck constraints on the combined state after a
merge, including fast-forward paths unless the corresponding proof covers
them. Two branches can each add one valid edge and jointly exceed a maximum.

**Refuse a key position that contains an abstract endpoint.** This includes
generalizing an endpoint that participates in an existing edge key. The
[current key writer](https://github.com/ragnorc/omnigraph/blob/89d340f7fc97e37b5728957bdcbd346033243f60/crates/omnigraph/src/loader/mod.rs#L4709-L4722)
derives a composite ID from strings. The old ID `["x","y"]` cannot distinguish
two source types with address `x`. An experimental encoding preserves the
old member's string and uses a pair for new members. Narrowing to a new
member would then change its derived ID even when no removed member has
any remaining row. Preserve the refusal until a separate identity decision
covers all writers, retries, exports, narrowing and old images. An ordinary
property key independent of the endpoint keeps its meaning.

An interface-wide `@unique` would need to validate the entire proposed
membership and all participating tables under one exact head precondition.
A per-table key or Lance fence cannot enforce it. Refuse this new form
until implemented, including under inheritance and merge.

Lance 15's [built-in indexes](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/index/api.rs#L503-L520)
key one field. Reuse the existing address index and check the type on
every candidate, including uncovered fragments. Measure residual work
under skew before adding an index on the type. The design needs no
synthetic composite address or custom index plugin.

### Schema migration

| Change | Admission rule |
|---|---|
| Add a compatible implementor | Recompute membership and validate every new obligation, including existing rows without a write delta. |
| Remove a member or narrow a side | Prove every retained endpoint resolves to the same typed identity and all stored dependencies remain valid. Otherwise refuse. |
| Widen a concrete endpoint | Require the storage feature, complete typed validation, safe writer admission and a fully populated required type column on the detached version. Keep the key refusal above. |
| Remove a discriminator | Prove every retained row has the single destination identity permitted by the new declaration and preserves every address. Projection alone is insufficient. |
| Rename a type or property | Preserve its stable ID. A drop followed by an add creates a new identity. |
| Combine separate edge families | Require an explicit migration with identity and conflict rules. No automatic folding or copy is implied. |

Resolve each desired declaration exactly once. If a desired `HeldBy`
renames `OwnedBy` and a second declaration also takes the accepted
`OwnedBy` identity, [the resolver](../../crates/omnigraph-compiler/src/catalog/schema_ir.rs)
rejects double consumption before stored-query checks. Refuse cross-kind
canonical name reuse in one apply. For separately valid changes, persist
the resolved kind, stable IDs, declared bounds and result descriptor of
stored queries. Recheck every affected dependency against the proposed
catalog, including traversal members, inner declarations and writes.
A later reuse of a name with a different identity cannot silently retarget
a stored query. A coordinated plan refuses an unapproved retarget. If an
independent schema apply cannot consult a registry, recheck at registration
and serving. Follow GQ 3's per-declaration unavailability rule and keep
unrelated declarations available. Allow an explicit replacement in the same validated bundle.

Ordinary membership growth can add rows to a live query without invalidating
its projection or type checking. Invalidate plans whose concrete scan arms
change. At a named commit use that commit's accepted schema and pins.
No historical read may substitute the current membership.

### Writes and validation

A future write that selects through a match requires both read and change.
Use one accepted snapshot, one typed change set and one graph publication.
Do not fan out into independently acknowledged operations. A later group
that might select a type changed earlier must satisfy the GQ 3 overlap
rule across all possible members. A retry resolves the new catalog and
restarts the entire attempt.

Evaluate identity, constraints and any actor-view checks over the proposed
in-memory changes and the committed before-images during validation,
before staging table changes. Use proposed values for inserts and updates
and committed values for deletions and cascades. Revalidate the captured
authority and write dependencies at the publication boundary. Early
revalidation concurrent with staging cannot replace this final check.
Refusals before publication leave all prepared data unreachable.
The [GQ 3 mutation path](https://github.com/ragnorc/omnigraph/blob/89d340f7fc97e37b5728957bdcbd346033243f60/crates/omnigraph/src/exec/mutation.rs)
and load path must enforce the same rule.

### Wire, API and descriptor

Explicit projections use ordinary result columns. Keep concrete descriptors
unchanged. Validate Arrow, JSON, HTTP, MCP and stored-query descriptors
against the same declared shape, including an empty population. A future
abstract whole-node shape must have a stable field order and use a
representable struct on all these paths. A client cannot infer a type
from the presence of a member-specific property.

Bind any catalog result and plan descriptor to the same identity domain
and schema revision as the read. Include declared bounds and the members
the operation may read or change. Future structured catalog responses
must expose each visible member's canonical name, stable type ID, property
types, key and constraints from the accepted catalog. A visible catalog
digest must cover exactly that view. No new HTTP route, header or
protocol version is allocated here.

A change-feed filter over an interface cannot silently skip membership
changes. Adding an implementor can admit existing rows without any row
write. Before enabling such filters, stop before a commit that changes
visible membership, return a typed membership-change refusal and the last
safe cursor, and require a new baseline. A snapshot export resolves one
catalog. A subsequent import must preserve both endpoint types and IDs.

### Policy

Use the existing graph and branch checks. If
[actor views](https://github.com/ModernRelay/omnigraph/pull/951) are
available, derive the bounds, members, corpus and descriptors against the
same authorized view. Hidden declarations behave like absent declarations.
Check a type literal and a type name in a binding the same way. A diagnostic,
a plan, an index count, a score, a catalog digest or a cursor must never
enumerate a hidden member or reveal its existence.

Choose any required visibility procedure and completeness signal from
the resolved visible population before data-dependent pruning. Do not
derive it from returned row counts, a selected physical arm or one execution
of an optional block. Filtering visible rows must not move a cut or
alter the result shape. A write must validate the committed and proposed
placements at the points described above. If a necessary view cannot be
enforced, refuse the operation.

## Invariants

The [architectural invariants](../dev/invariants.md) apply unchanged.

- The accepted catalog and table pins from one snapshot determine all rows,
  type membership and identity. The graph manifest is the only publication
  point. No member table or cache has independent authority.
- Every reference comparison, traversal endpoint, group, cut, constraint
  and replay uses the same typed identity. A rename preserves it. A new
  declaration cannot inherit a dropped ID by spelling.
- An absent index, an interrupted rebuild or a cold cache changes cost
  only. A partial member failure cannot yield a successful partial result.
- Unknown features, ambiguous identity, unsupported mixed versions,
  unauthorized access and resource exhaustion fail explicitly. Local
  and served paths have the same correctness requirements.

## Compatibility and reversibility

The first read phase admits formerly refused forms. Each must have a
baseline refusal and a positive source-to-row case. Existing legal GQ 3
queries keep their answer. A change to an already accepted form requires
its own compatibility decision. Flip only the specific refusal rows whose
full implementation ships. Keep the remaining refusals pinned.

Ship the type IDs, typed plan consumers and reference semantics together.
Invalidate incompatible bound plans and replay evidence through the
format registry. Do not reuse the numbers of the original proposal.
Upgrade readers and stored queries as a unit. A query-only rollback requires
a registry and plans the previous parser can read.

A later schema extension must register every newly stored construct,
including those on a declaration, in the compiler's one-way table. Plan,
apply and cluster plan must report the affected declaration and the first
release that actually reads it. Check the entire source to be published,
including a respelling on an unchanged declaration. A no-step apply
publishes nothing. An old binary must reject an unsupported contract before
opening it for use or recovery. A later apply restores compatibility only
if the actual stored source, features, endpoint data and every required
reader format are all compatible. Otherwise restore a verified whole-root
backup. Losing post-backup writes is a real cost of that rollback.

## Alternatives

| Choice | Benefit | Cost and decision |
|---|---|---|
| Keep one query and edge type per concrete member | No new storage or query semantics | Clients own deduplication and global ordering. Separate cardinalities cannot enforce a single family limit. Retain this option for unrelated types. |
| Check fit against today's members | Detects currently empty intersections | A new member can invalidate a stored traversal. Prefer declared compatibility with runtime membership checks. |
| Add one table per interface | A read can open one table | Membership changes would create another durable copy to publish, migrate and recover. Derive members from the accepted schema. |
| Introduce packed integer identity first | One scalar can carry both parts of an endpoint under that design | Requires an unrelated allocator and identity migration for every graph. Keep [Integer node identity](2026-10-12-integer-node-identity.md) and [Distributed sequence](2026-10-12-distributed-sequence.md) independent. |
| Add a nullable tag without data files | Cheapest widening initially | New writes can also omit the tag. Every read and rewrite would need a durable proof of which nulls are old. Pay once to populate the required column. |
| Rewrite all rows when widening | Every row has an explicit type | Rewrites unrelated columns and can copy large properties. Prefer adding the required column alone. Refuse unsupported layouts until a fallback is qualified. |
| Reserve a new typed key encoding now | More keyed edges could widen | Every writer and external address would inherit a permanent encoding. Defer this until preservation through narrowing and mixed-version operation is demonstrated. |

## Evidence and tests

### What the prototypes establish

The [October proposal](https://github.com/ragnorc/omnigraph/blob/24b60eba9e37e50c7f6af6d2d416a4d072b5b320/docs/rfcs/2026-10-07-polymorphic-types.md)
records the earlier workload survey, UI requirements and experiments.
Its measurements describe those builds. In particular its packed-identity
assumptions and Lance version do not qualify this design.

Two isolated experiments used [GQ 3 at 501903879](https://github.com/ragnorc/omnigraph/commit/50190387949c638bd7148689ecbd3c9a238636b7)
and synthetic data. These are exploratory results. No prototype code or
persisted feature ships in this RFC.

| Experiment | Observation | Boundary |
|---|---|---|
| Compiler and Rust reference interpreter | The final model and prototype agreed in 160,000 cases across 8,000 generated schemas. A held-out seed agreed in another 24,000 cases across 1,200 schemas. | These runs exercised the original subset rule with corrected identity. The proposed replacement rule has targeted examples only. |
| Identity control | Matching by bare endpoint ID produced 189 wrong results in 20,000 cases. A closing comparison paired a job with the wrong `alice`. A correlated count returned two instead of one. | This needs an abstract column. It does not show a wrong result on the concrete-only baseline. |
| Schema growth | A new Project implementing Identifiable broke a previously legal traversal over Subject. Removing a shared implementor made a narrowing fail. | Under declared compatibility the examples stayed legal. Disjoint concrete types still failed. |
| Correlated traversal | With declared compatibility the optional employer read kept four entities, including two companies with null employers. | Narrowing outside the optional removed the companies. Rebinding inside it violated block scope. |
| Scale | The checker and interpreter exercised up to 300 members and 20 rows per member. | No production planner, table-open or network latency claim follows. |
| Endpoint model | 64,000 operations across 2,000 histories and 11,664 key cases exercised cascades, merge limits, collisions and narrowing. | The candidate key encoding still changes an ID when narrowing to a different surviving member. |
| Engine and Lance 15 | Four Rust probes passed twice. For 131,072 skewed rows, 65,536 legacy nulls and four of five fragments covered, all 144 indexed ID bags matched an unindexed scan and the model. | Concrete graphs and detached Lance versions were tested. No polymorphic graph was published. |
| Physical counterexamples | Lance rejected a non-nullable metadata addition, accepted a later append without the nullable tag, and allowed projection to drop mixed tags. | A column alone enforces neither writer compatibility nor narrowing. |

The compiler experiment built source catalogs. It used the rank of the
type name as a stand-in for a stable type ID. It did not implement
`@type_id`, prove rename stability or run the production planner and
engine. The separate engine probes observed stable IDs on concrete
renames. Neither test covers the full path. In particular, validate
metadata counts, late property materialization and pipelined reads for
multi-table bindings before admitting any fast path.

The initial compiler experiment disagreed with its model in 95 of 4,000
cases. Three inspected examples concerned empty-interface diagnostics.
The experiment changed a compiler rule and the model's diagnostic
precedence without classifying the other 92. The final and held-out
runs measure agreement after those changes. The prototype also failed the
existing compiler test that requires refusal of the forms it enabled.
Leave that test intact on the baseline. These results do not establish
language acceptance.

### Populating a required endpoint column

A separate [reproducible Lance 15 probe](https://github.com/ragnorc/omnigraph/tree/6b1757b3bdc840c6a33553da5164936db5f8eff9/lance15)
tested the case the earlier metadata-only experiment did not cover.
The synthetic dataset had 8,192 addresses across four fragments, one
deleted row, stable row IDs and a BTREE on the address. It staged a
`UInt64` column with `NewColumnTransform::Reader` and
`FileFragment::add_columns_with_cleanup`. The two detached variants
differed in whether the column allowed null.

| Check | Observation |
|---|---|
| Reopen and scan | Each fragment gained a file containing only the new field. Original files, row IDs, fragment IDs, format and deletion metadata survived. All 8,191 live rows and the deleted slot held the expected type. The original head and schema stayed unchanged. |
| Indexed lookup | The indexed and index-disabled results agreed. After an append outside coverage, the bare address found two rows and the typed filter found one. |
| Missing field on insertion | Append and merge-insert admitted null on the nullable variant. The required variant refused omission. The merge-insert test requested and disabled index use separately. |
| Update without the type column | An update of another property kept the original type in both ordinary update and column patch modes. |
| Unknown type supplied | Both variants accepted an integer outside the modeled domain. The storage type alone cannot enforce graph membership. |

The probe ran twice with matching output and again from its standalone
lockfile. These are local detached datasets. They establish neither the
cost of a migration nor its correctness through graph recovery, policy,
merge or historical reads.

### Required evidence before shipping

Extend [the existing test owners](../dev/testing.md). Follow the
[Lance reading protocol](../dev/lance.md) for the actual pinned version
at implementation. Keep the baseline and the negative controls.

1. Add GQT cases for the examples above and for zero, one, many and
   overlapping implementors. For each membership-only change, compare
   legality and descriptors as well as result bags. Include an unused
   member, a missing property, an incompatible concrete narrowing and
   a nullable outer binding. Verify direct and served results against the
   reference interpreter.
2. Run an independent model of the proposed compatibility rule over at
   least the original 8,000 generated schemas and a fresh held-out range.
   Require zero unexplained differences in results, types and refusals.
   Classify every mismatch before adjusting either implementation.
   The ID-only control must fail on the minimized collision case.
3. Exercise forward and reverse expansion, cycle closing, bounded paths,
   optional and anti-joins, `let`, `from`, calls, `union`, grouping, ordering,
   projection and distinct. Compare a typed oracle with the source
   expectation even when the reference interpreter agrees with the engine.
   Test stable tie order across renames and correct string order for
   explicitly projected strings.
4. Force both indexed and scan paths, partial coverage, cache eviction,
   a failed arm and exhausted work. Compare full bags and typed errors.
   Measure 1, 8, 75 and 300 member populations with warm and cold opens.
   Record storage effects in the DST cost golden when the implementation
   changes I/O. Probe denial and invisible members on every served surface.
5. For storage, run actual old and new binaries over populated roots.
   Include failed apply, stale writes, compaction, crash before and after
   publication, branch divergence, merge, rename, drop and re-add,
   widening, narrowing and rollback. Assert the exact visible head,
   historical endpoint identities, typed constraints and complete data
   after every reopen. Test empty and fully deleted fragments, both sides
   widened together, partial updates, Blob-bearing edges and a missing
   or invalid tag after a writer loses a publication race. Measure the
   new files and confirm that unrelated columns were not rewritten.
6. For search and writes, separately qualify membership-sensitive
   authorization, corpus statistics, complete validation and transaction
   atomicity before lifting any refusal. A model or a successful detached
   dataset experiment alone cannot discharge these gates.

## Rollout

1. **Groundwork.** Audit existing declarations, validate canonical names,
   and carry stable type IDs through every typed consumer. Keep existing
   read refusals. Ship no graph migration.
2. **Read-only bindings.** Admit explicit scalar projections from interfaces
   and type unions, local narrowing, type tests, typed identity and compatible
   traversal over concrete edges after the read gates pass. Keep abstract
   mutations, whole-node returns, abstract rankings and persisted abstract
   endpoints unavailable. This is a useful stopping point.
3. **Endpoint storage.** Require a separately reviewed format, backfill,
   support and migration plan. Admit only the certified endpoint shapes,
   corresponding typed writes and round-tripping exports. Retain the
   refusal of abstract endpoint key positions.
4. **Further features.** Evaluate interface inheritance, interface-wide
   uniqueness, abstract mutation targets, cross-member ranking and
   whole-node results independently. Each requires a contract and evidence
   before its refusal is removed.

Advance `implementation` to `in-progress` when groundwork lands, then to
`partial` when the read phase ships. Experiments outside the product do
not change that status.

## Unresolved questions

- Is accepting an empty relation for compatible interfaces with no common
  current member the right trade for stable stored queries? The full
  declared-compatibility differential run is required before acceptance.
- Does the first read phase need fresh local narrowing of a correlated
  outer binding beyond the traversal example? Decide with concrete
  connected-pattern examples and refusal tests before adding a new form.

The first read phase does not depend on resolving the physical representation
of new endpoint data. Widening remains refused until the storage decision.

## Decision log

- 2026-12-18. Rebase the design on the GQ 3 proposal. Retain the declared
  property contract, one visible snapshot and stable type identity. Use
  declared compatibility for traversal and narrowing, with the wider
  differential gate above. Separate read-only adoption from endpoint
  storage. Prefer a required type column populated through detached
  fragment additions after testing omitted tags and partial updates.
  Withdraw the dependency on packed identity, inferred direction,
  endpoint type pseudo-properties, version reservations and unconditional
  widening of keyed endpoints. Keep the two sibling RFCs independent.
  Supersede the October staging description. Validate changes before
  staging and revalidate at publication. The October entries below record
  earlier decisions, including alternatives superseded here.


2026-10-07: use type sets over per-concrete-type tables, with one union scan
per abstract binding and typed endpoint validation.

2026-10-08: exclude polymorphic edges from the graph index until it has a
global ordinal space; refuse an untyped expansion and give named polymorphic
edges their own traversal policy. The former tag-column storage design is
superseded by the identity dependency below.

2026-10-09: equal endpoint sets keep outgoing direction; only unequal
overlapping sets need disambiguation. Multi-hop continuation compares sets.

2026-10-12: require integer identity before abstract bindings and polymorphic
endpoints. Packed references replace tag columns and their migrations, so
endpoint generalization is metadata-only even for keyed edges. Folding still
copies rows. Type tests retain Boolean expression semantics. Interface-wide
uniqueness ships with its own feature fence and schema-admission validation;
export/load preserves the identity RFC's logical-key contract across graphs.

2026-10-12: added the contracts from a review against interface-bound UI
components, which packed references do not cover: declared-type result
schemas, `@type_id` as an expression separate from `@type` over the packed
type half, a union-scan node resolved per arm (every single-table shortcut
broke on main), pruning after parameter binding for reads and interface-wide
mutations, the catalog route's fields and schema hash, per-commit feed
expansion with a membership refusal, refusal of policy-denied members,
interface-property migration rows, the inherited-key refusal, one namespace
with stored-query pinning, and concurrent arms with a handle cache sized to the
catalog.

2026-10-12: adopted
[Actor views and subgraph sharing](https://github.com/ModernRelay/omnigraph/pull/951)
for per-type visibility. Abstract type sets resolve against the actor's schema view, and `view.restricted` replaces the
`policy_denied_member` refusal and the `policy_filtered` marker, which
disclosed hidden members. An inherited placement cannot be dropped or added
per member. This resolves the question of interface-named policy rules: access
is defined by facts on securables, never by rules naming types.

2026-10-17: multi-member `bm25` is admitted only under one corpus contract:
the resolved type set after the actor's view, unindexed rows counted for
every arm, the statistics source Actor views selects, and filters and pruning
changing no score. It depends on an upstream Lance scanner option rather than
engine-built plans, and stays refused until that ships. Hidden type ids are
refused like unknown ones; paging by filters needs a unique public ordering
tuple; a warm reopen is answered by the commit handler from the pin.

2026-10-18: the corpus contract has one collection procedure per actor
class. Bypass actors, and reads no view restricts, sum index statistics and
unindexed rows; restricted actors use Actor views' view statistics for every
arm, which that RFC adopted in place of public or uniform statistics. A warm
reopen after eviction still sends a HEAD and a GET today; answering a
detached pin from its recorded manifest location is a phase-1 change, not
current behavior. The public paging tuple names every key property, and a
hidden type id's refusal matches an unknown id apart from the echoed value.

2026-10-18: stored-query pinning covers every type and edge name a query
resolves, not only bindings: the migration table refuses only cross-kind
reuse in one apply, so a same-kind rename and re-add, including a move under
Schema namespaces, is caught by pinning. Type references share Schema
namespaces' qualified spelling. Item 14's fix is worded without "namespace",
which that RFC now uses for qualified names.

2026-10-18: phase 0 also resolves type references to `StableTypeId` below
the compiler (issue #1079), with or directly after the identity RFC's
`NodeRef`. The prototype's first draft chose between two identity rules per
site and got four of them wrong (P1, P2, P4, P6), so plans and rows should not
use different vocabularies.

2026-10-20: an interface-wide mutation is checked against the actor's view
where Actor views checks every write, in attempt validation and the commit
revalidation, not before staging, which could not see staged placement values.

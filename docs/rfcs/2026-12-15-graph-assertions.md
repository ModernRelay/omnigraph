---
rfc: "2026-12-15-graph-assertions"
title: "Graph assertions and publication checks"
track: maintainer
status: draft
implementation: not-started
authors:
  - Codex
created: 2026-12-15
updated: 2026-12-16
discussion: https://github.com/ModernRelay/omnigraph/issues/1713
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Graph assertions and publication checks

**Table of Contents**

- [Summary](#summary)
- [Motivation](#motivation)
  - [Scope](#scope)
- [Goals](#goals)
- [Non-Goals](#non-goals)
- [Design](#design)
  - [Assertion Syntax](#assertion-syntax)
  - [Checks Derived from the Schema](#checks-derived-from-the-schema)
  - [User and operational behavior](#user-and-operational-behavior)
  - [Validation Report](#validation-report)
  - [Query Execution](#query-execution)
  - [Configuration](#configuration)
  - [Publication](#publication)
  - [Baseline Comparison](#baseline-comparison)
  - [Measurements](#measurements)
- [Impact Analysis](#impact-analysis)
  - [Component Responsibilities](#component-responsibilities)
  - [Invariants](#invariants)
  - [Storage and Maintenance](#storage-and-maintenance)
  - [Authorization](#authorization)
- [Operations](#operations)
  - [Performance and Cost](#performance-and-cost)
  - [Incremental Validation](#incremental-validation)
  - [Observability](#observability)
  - [Studio and MCP](#studio-and-mcp)
  - [Compatibility and reversibility](#compatibility-and-reversibility)
- [Evidence and tests](#evidence-and-tests)
- [Rollout](#rollout)
- [Alternatives](#alternatives)
  - [Stored Queries and an External Runner](#stored-queries-and-an-external-runner)
  - [Additional Schema Constraints](#additional-schema-constraints)
  - [Store Rules as Graph Data](#store-rules-as-graph-data)
  - [Validate Changed Records Only](#validate-changed-records-only)
- [Unresolved questions](#unresolved-questions)
- [References](#references)
- [Decision log](#decision-log)

## Summary

This RFC proposes adding assertions to Omnigraph. An assertion is a named
query that returns a row for each violation of a data quality rule. It passes
if the query completes and returns no rows.

Users can run assertions against a graph snapshot. Graph owners can also
require a clean result before Omnigraph publishes a change to a branch.
For graphs with existing violations, owners can instead require that a
change introduce no new violations.

## Motivation

Omnigraph supports schema constraints on properties and relationships.
For example, we can require that each pair of tasks has at most one
`DependsOn` edge in a given direction. This still allows both `A -> B` and
`B -> A`. We can find these pairs with a query, but we have to run it from
a client and decide what to do with the result.

This is a common pattern in data quality tools. [Great Expectations] lets
users group checks into a suite, [run the suite] against a batch of data
and inspect the failures. We can do much the same thing with stored queries
and a script that runs them against one graph snapshot.

The problem with checking a branch in isolation is that the result of a
merge can violate a rule that holds on both branches. The following sequence
is sufficient to reproduce this for reciprocal dependencies.

1. Create a branch `review` from `main`. Neither task depends on the other.
2. Insert `A -> B` on `main`.
3. Insert `B -> A` on `review`.
4. Run the query on each branch. Both results are empty.
5. Merge `review` into `main`. The two edges have different keys, so there
   is no write conflict. The query now returns a row on `main`.

A client can already prepare the merge as an [unpublished commit], check
that commit and publish it if the check passes. This works as long as every
writer follows the same protocol. We propose moving the check into the
engine so a graph owner can enforce it for all writers to a branch.

### Scope

There are several places to check data quality in Omnigraph. The distinction
is when a rule must hold and what information we need to evaluate it.

| Mechanism | What it checks | Example |
|---|---|---|
| Property type | A single value | A span offset is an integer. |
| Schema constraint | A structural requirement | Each span belongs to exactly one document revision. |
| Assertion | A condition over a snapshot | A span starts at or before its end. |
| Monitor | A measurement over time | The fraction of documents with extracted text has fallen. |
| Enforcement policy | Which results prevent a write | Reject new invalid spans on `main`. |

A monitor can run assertions on a schedule and compare reports. Scheduling
and retaining those reports can happen outside the database. Enforcing a
rule on every write requires the engine to participate.

## Goals

- Define a data quality check once and use it for both audits and writes.
- Return the records that caused a check to fail.
- Run all checks in an audit against the same version of the graph.
- Guarantee that the graph state we publish is the one we checked.
- Let owners prevent new violations while they repair existing data.
- Give CLI, Studio and agent clients the same results for the same check.

## Non-Goals

- Replace schema constraints or introduce a second query language.
- Run a scheduler, retain reports or repair violations inside the engine.
- Infer statistical thresholds from previous snapshots.
- Evaluate assertions incrementally in the first implementation.

## Design

The first two phases cover explicit validation and enforcement on a branch.
The later phases add comparisons, incremental evaluation and measurements.
The assertion syntax, configuration and validation output below are proposals.

### Assertion Syntax

We propose a new top-level declaration in `.gq` files. The body uses the
existing read query syntax.

```gq
assert reciprocal_dependencies {
    match {
        $a: Task
        $a dependsOn $b
        $b dependsOn $a
        $a.slug < $b.slug
    }
    return { $a.slug as task, $b.slug as prerequisite }
}
```

The two traversals bind the same tasks in opposite directions. Since
`Task.slug` is a unique key, the comparison returns each pair once. This
assertion only detects cycles of length two.

The same syntax covers missing properties, missing edges and comparisons
between fields. These checks identify the record to repair.

```gq
assert missing_task_title {
    match {
        $t: Task
        $t.title is null or $t.title = ""
    }
    return { $t.slug as task }
}

assert missing_citation {
    match {
        $c: Claim { status: "published" }
        not { $c cites $s }
    }
    return { $c.slug as claim }
}

assert invalid_span {
    match {
        $s: Span
        $s.start > $s.end
    }
    return { $s.slug as span, $s.start as first, $s.end as last }
}
```

The citation check starts at each published claim. Starting at the
`Cites` edge would omit precisely the claims we want to find.

### Checks Derived from the Schema

An audit can also check existing data against structural constraints.
For instance, `SpanOf: Span -> Revision @card(1..1)` already specifies
that a span needs a revision. The compiler can derive a check for spans
without that edge from the lower bound. If the upper bound is exceeded,
the report should identify the span and the observed count.

We propose exposing these checks in the validation report under the
identity of the schema constraint. Derive them from the schema at the
requested snapshot. A rename retains that identity. Dropping and
recreating the constraint gives it a new identity. This avoids maintaining
a parallel set of orphan queries as the schema evolves. Disabling an
audit check cannot disable enforcement of a schema constraint.

### User and operational behavior

We propose adding a `validate` command to the CLI.

```bash
omnigraph validate --target local --graph tasks --branch review
omnigraph validate --target local --graph tasks --snapshot "$COMMIT" --assertion reciprocal_dependencies --json
```

The first command resolves the head of `review` once and runs all assertions
defined at that commit. The second runs a single assertion using the
definition in effect at `$COMMIT`. Both operations are read-only.

The report includes the graph, commit ID and contract revision. For each
assertion it includes the name, definition digest, outcome, violation count
when known, a bounded sample of rows and an indication of whether additional
rows exist. The sample has no guaranteed order. Users can run the query
body against the same snapshot to investigate the result.

| Outcome | Condition |
|---|---|
| Passed | The query completed and returned no rows. |
| Failed | The query returned at least one violation. |
| Error | Evaluation stopped before the engine could determine the outcome. |
| Skipped | The assertion was outside the requested scope. |

The CLI distinguishes success, violations and execution errors. Errors take
precedence when a run has both failures and errors. An unknown assertion or
an unavailable contract is an error. An empty suite returns `no_assertions`.

### Validation Report

The following is an abbreviated JSON response for one assertion. The
sample limit is one row. The count covers both violations.

```json
{
  "graph": "tasks",
  "snapshot": "hb1.…",
  "contract_revision": "…",
  "results": [
    {
      "assertion": "missing_task_title",
      "definition_digest": "sha256:…",
      "severity": "warning",
      "outcome": "failed",
      "violation_count": 2,
      "violations": [{ "task": "task-123" }],
      "has_more": true
    }
  ]
}
```

The report also records the evaluation context, including any baseline
commit, comparison mode and explicit time used for measurements. A rule's
severity tells clients how to present the finding. Its outcome describes
what the query found. The branch binding determines whether the write can
proceed. A failed advisory check can therefore appear as a warning.

For large results, clients can request pages of violations when the query
declares a unique ordering key. Bind each cursor to the snapshot, definition
digest, evaluation context and last key. Recheck permissions on each request.
If the snapshot expires, return an error. Continuing on the latest head
would mix two different results. A sample alone cannot support pagination.

### Query Execution

We compile an assertion as a parameterless read. It has a distinct operation
kind and uses the existing type checker, planner and executor. The result
must have explicitly named scalar columns. We count rows, including
duplicates. Authors can use `distinct` to count unique violations.

Ordinary query semantics apply. For instance, a comparison with a null
property can exclude the row. A rule that treats missing values as
violations must check for null explicitly. A rule that requires a minimum
number of records must check the count, since an empty graph can pass
every per-record check.

We allow joins, negation and deterministic aggregates. We reject writes,
external reads, volatile functions, ranking, explicit result limits and
expressions that depend on physical layout at registration time. Required
assertions also need exact predicates. An aggregate that can silently round
or overflow cannot be used to enforce a bound.

An audit counts all violations even if the sample size is zero. If the
query stops after returning a violation, the result is `failed` with an
unknown count and the reason it stopped. A write requiring a clean result
can stop at the first violation. A comparison must establish whether the violation is new.

### Configuration

Query files contain the definitions. The cluster configuration selects
the checks to run on each branch. A project might use this layout.

```text
tasks/
├── schema.pg
├── queries/
│   └── tasks.gq
├── assertions/
│   ├── dependencies.gq
│   └── documents.gq
└── cluster.yaml
```

The following fragment belongs to the graph entry in `cluster.yaml`.

```yaml
assertions: assertions/
validation:
  rules:
    - assertion: reciprocal_dependencies
      branch: main
      severity: error
      enforce: publish
    - assertion: missing_citation
      branch: main
      severity: error
      enforce: merge
    - assertion: missing_task_title
      branch: review
      severity: warning
      enforce: observe
```

A binding is the combination of an assertion and an exact target branch.
Reject duplicate bindings and unknown names when installing the contract.
An unbound assertion is available for explicit validation.

| Mode | When the assertion runs | Effect |
|---|---|---|
| `observe` | On request, including requests from a scheduler | Return findings. |
| `publish` | On every publication to the target | Refuse a change that fails the check. |
| `merge` | On the combined result entering a merge-only target | Refuse a merge that fails the check. |

We can implement `merge` as a required publication check on a branch that
already disallows direct writes. Installing this mode requires that branch
protection. If protection changes, the publication check remains in force.
This lets an importer build incomplete intermediate states on a working
branch without providing a way around validation on the target.

The owner installs assertions and bindings through schema or cluster
administration. The engine resolves the names and records the normalized
definitions, language semantics, schema identities and bindings in one
immutable revision of the graph contract. We retain that revision with
the snapshots that reference it. Editing an ordinary graph record or a
stored query cannot change an installed rule.

By default, enabling or tightening a required assertion validates the
existing target state. If validation fails, the previous contract remains in effect. An
operator can first install the assertion in advisory mode, repair the data
and then require it. A schema change and any accompanying assertion changes
must typecheck and validate together. Removing a binding requires the same
authority as installing it.

### Publication

The branch head is the commit currently visible to readers. The candidate
is the complete graph that would become visible if the write succeeded.
For the merge above, the engine evaluates the following views.

```text
main      A -> B  ──┐
                    ├── candidate   A -> B, B -> A   failed
review    B -> A  ──┘
```

The failed merge leaves `main` at its original head with only `A -> B`.

We propose the following sequence for a write.

1. Resolve the target head, contract revision, authorization and any other
   inputs to the operation, including the source commit of a merge.
2. Resolve conflicts and apply the existing schema checks. Construct a
   single read view using the proposed table versions for changed tables
   and the target snapshot's versions for the remaining tables. Include all
   statements in the batch, deletes and cascades.
3. Evaluate the target's required assertions on this view. Refuse the write
   if any policy rejects the result or the engine cannot determine whether
   it passes. A rejected candidate remains addressable only if the caller
   explicitly created a readable proposal.
4. Publish using the existing atomic manifest update. Require the exact
   target head, contract revision and other required inputs from step 1.
   If a precondition fails, discard the results. Rebuild and recheck the
   candidate if the operation permits a retry. Otherwise return a stale
   write error.

The exact head check matters even when concurrent writers touch disjoint
tables. An assertion may read a table that the current write leaves
untouched. Reusing the result after that table changes could admit a
violation.

This applies to mutations, loads, branch creation at a protected name,
fast-forwards, three-way merges, schema changes and publication of an
unpublished commit. A load that skips invalid input runs assertions on
the surviving batch. A policy refusal rejects the entire batch since
the engine cannot in general identify a single input row to remove.

A dry run or a successful audit of an unpublished commit grants no approval
to publish it later. The target's current rules apply at publication. If
the commit was already published, a retry returns the original outcome.
Recovery after a lost reply follows the same rule.

### Baseline Comparison

Existing graphs often contain violations when an owner introduces a rule.
Requiring a clean graph immediately would block unrelated writes and partial
repairs. In phase 3 we propose an optional `no_regression` acceptance policy
for required checks. The default remains `clean`.

The author selects result columns that identify a violation. For
`missing_task_title` the key is `task`. For `reciprocal_dependencies` it is
the ordered pair `(task, prerequisite)`. Mutable diagnostic fields such as
the observed count stay out of the key. Keys must be non-null and unique
within each result. A duplicate or missing key is an evaluation error.

Let `B` be the set of violation keys at the current target head and `C` the
set for the candidate. A write passes this policy if `C - B` is empty.

| Target | Candidate | Introduced | Resolved | Decision |
|---|---|---|---|---|
| A, B | A | — | B | Allow |
| A, B | A, B | — | — | Allow |
| A, B | A, B, C | C | — | Refuse |
| A, B | A, C | C | B | Refuse |

The last row has the same number of violations on both sides. A check on
counts alone would let the new defect through. Conversely, an existing
violation can grow worse without changing its key. A bound on the magnitude
of the change needs a separate measurement.

Installing this policy evaluates the existing target to establish that
the rule runs and the keys are valid. Existing violations are allowed.
For each subsequent write, use the immediate target head as the baseline.
Once a violation is fixed, a later write cannot reintroduce it. A required
comparison with no readable baseline fails closed. A new branch with no
baseline must first pass a clean check.

Both sides use the same definition, key columns and evaluation context.
Validate their compatibility at installation and after any rule change.
If either snapshot cannot run the selected definition, refuse comparison.
A concurrent advance of the target invalidates both results. Recompute
against the new target on retry. Never compare samples or accept a partial
scan as proof that no new key exists.

```bash
omnigraph validate --target local --graph tasks --branch review --against main
```

This command compares two fixed branch heads using the target's rules.
It reports introduced, resolved and remaining keys. It does not construct
a merge. The publication check compares the actual merged candidate with
the target, which can produce a different result. Reports retain the raw
assertion outcome alongside the policy decision so an allowed repair still
shows the remaining failures.

### Measurements

Some checks need a number even when the check passes. A query returning
tasks without titles cannot tell us whether the graph contains any tasks.
We propose allowing a bound on a named scalar query in phase 5.

```gq
query task_count() {
    match { $t: Task }
    return { count($t) as total }
}

assert nonempty_tasks on task_count expect total >= 1
```

The compiler checks the column and comparison types and binds the query
definition to the assertion revision. The comparison produces no violation
when it holds and one row containing the observed value and bound otherwise.
The report includes the measurement in either case.

- The query must produce exactly one row with a non-null scalar. Zero rows,
  multiple rows and null are errors. A count of zero is a valid measurement.
- Ratios require an explicit population and a nonzero denominator. Compare
  exact quantities before rounding for display. Undefined ratios, overflow
  and incompatible units are errors.
- Fixed bounds cover counts, coverage, uniqueness ratios, distribution
  buckets and reconciliation tolerances. A change relative to a previous
  snapshot requires a compatible baseline and the same unit on both sides.
- A freshness check takes an explicit evaluation time recorded in the report.
  Time can advance without a graph write. External monitors run these checks
  on a schedule. The first release excludes clock-dependent rules from
  publication.

Operators can use the measurement history to learn thresholds or detect
anomalies outside the engine.

## Impact Analysis

### Component Responsibilities

| Component | Responsibility |
|---|---|
| Compiler | Typecheck declarations, result keys and measurements. Derive checks from schema constraints. |
| Planner | Identify dependencies and select a full or incremental plan. |
| Query engine | Execute ordinary reads against the selected graph view. |
| Graph contract | Version definitions and branch bindings together. |
| Publication coordinator | Check the complete candidate and reject stale decisions. |
| Authorization layer | Control installation, execution and access to diagnostics. |
| Engine API | Return a common report to embedded, HTTP, CLI and MCP callers. |
| Studio | Display reports, comparisons and affected records. |
| External services and agents | Schedule audits, send notifications and propose repairs through normal writes. |

### Invariants

Contract: keeps E1–E7 in [the contract](../dev/contract.md).

The [architectural invariants] apply to both audits and writes.
Explicit validation reads one snapshot and
leaves the graph unchanged. Enforcement adds a reason to refuse a write
before any part of it becomes visible.

The [write path] still publishes table versions, schema and lineage in one
manifest update. Rejected writes leave staged data unreachable under the
existing cleanup rules. The report goes to the caller. Writing it into the
validated graph would itself create another change to validate.

### Storage and Maintenance

The assertion definitions and bindings require versioned graph metadata.
The proposal requires no changes to Lance transactions, file formats or
retention semantics. Index coverage must have no effect on the result.

Maintenance can reuse a previous result only when the operation guarantees
that the logical rows, schema and bindings are unchanged. Otherwise the
engine must evaluate the required assertions again.

### Authorization

An explicit audit requires read access to all data referenced by the
selected assertions, including both snapshots in a comparison. The engine checks access before running the queries.

For writes, the engine evaluates required assertions over the complete
candidate. Filtering rows by the writer's read permissions could hide a
violation. Installing a required rule therefore requires both administrative
access and read access to all referenced data. Deployments that cannot
provide these guarantees must refuse activation.

Even a generic refusal can reveal that a write violated a rule. The owner
accepts this disclosure when enabling enforcement. Writers without access to
the evidence receive a generic refusal. Only authorized readers can see rule
names, counts and example rows.

## Operations

### Performance and Cost

We expect working branches to receive frequent small writes and protected
branches to receive fewer, larger merges. The initial implementation runs
each required query against the complete candidate. A single edge insertion
can therefore incur a graph scan. The number of rows in the report bounds
response size but says little about the cost of the query.

All checks share the operation's time, memory, I/O and concurrency budget.
Cancellation propagates to the executor. Graphs without required assertions
incur no assertion scans on writes.

### Incremental Validation

Full evaluation is the reference implementation. In phase 4 the planner
can use the types, properties and traversals in a compiled assertion to
avoid unnecessary work.

| Assertion | Inputs that can change the result |
|---|---|
| `missing_task_title` | Task existence, key and title |
| `invalid_span` | Span existence, key, start and end |
| `missing_citation` | Claim existence, key, status and outgoing citation edges, including cascaded deletions |
| `reciprocal_dependencies` | Task keys and dependency edges in either direction |

We propose adding optimizations in order of increasing complexity.

1. Reuse a complete result for the exact base snapshot if the definition,
   context and all dependencies are unchanged. Report the reused outcome.
   A skipped check cannot authorize a write.
2. Reevaluate affected keys when the planner can derive the complete set
   from the old and new graph. Deleting the last citation must revisit the
   claim even if no property of the claim changed.
3. Maintain aggregate state only for operations with a proven update rule
   and a measured benefit. Include group changes, deletes and empty groups.

A full scan remains necessary when a dependency is unknown, the base result
is unavailable or the planner cannot prove equivalence. A merge uses the
difference between the target and the combined candidate. A list of rows
written on the source branch alone is insufficient.

### Observability

Report execution time and work per assertion to authorized operators.
Keep example rows out of logs. Operators can retain audit reports outside
the graph and use the commit ID and definition digest to reproduce a result
while the snapshot remains available.

### Studio and MCP

Studio's Quality view would display the selected snapshot, the assertion
outcome and the decision for the selected branch. A comparison can group
violations by whether they were introduced, resolved or remain open.

```text
Quality    review against main                    Run validation

Assertion                    Outcome     New   Resolved   Remaining
reciprocal_dependencies      failed        1          0           0
missing_task_title           failed        0          1           1
invalid_span                 passed        0          0           0
```

Selecting a violation opens its result row and query definition. Where
the result identifies graph records, Studio can open them at the checked
snapshot and show the relevant changes. Resolved violations link to the
baseline. Clients must not silently open the latest version.

MCP exposes the same read-only report and permission checks as the CLI.
An agent can inspect a failure, propose a repair on a working branch and
validate the revised proposal. The engine repeats required checks at
publication. Retained reports can support historical views without adding
validation records to the graph under test.

### Compatibility and reversibility

Reserve `assert` only in declaration position. An older compiler must reject
an unsupported declaration. Expose validation through a distinct read-only
HTTP route with capability negotiation. A client must fail if the server
does not support validation.

Before enabling required assertions, introduce a contract version that
excludes writers that cannot enforce them. This includes embedded clients
and offline writers opening the graph directly. Until we can establish that
guarantee, only advisory validation can ship.

Removing a required binding is an administrative change. Older readers may
still be unable to open retained snapshots that contain newer metadata.
Downgrading may require an explicit export to a compatible graph.

## Evidence and tests

Use synthetic graphs and extend the existing suites in the [testing map].

- **Compiler and graph query tests.** Reject unsupported expressions.
  Compare violation rows with the equivalent read for nulls, empty graphs,
  duplicate rows, missing edges and overflow.
- **Embedded and served execution.** Check identical outcomes and counts
  with and without indexes. A reciprocal pair returns exactly one row.
  Setting the sample size to zero still reports failure.
- **Writes and merges.** Run the merge sequence in both orders. The first
  edge succeeds and the second fails. Exercise the same invalid state with
  direct writes, loads, fast-forwards and unpublished commits. Check exact
  aggregate totals at and above a bound.
- **Concurrency and recovery.** Change a table read by the assertion or
  replace a rule between evaluation and publication. A stale result must
  never authorize a write. Verify that a refusal leaves the target head,
  visible table versions, lineage and accepted schema unchanged.
- **Authorization and compatibility.** Exercise restricted writers and older
  clients. Check that errors and logs disclose no restricted values.
  Inject cancellation, budget exhaustion and lost replies.
- **Deterministic simulation and benchmarks.** Record operation counts for
  small edits and bulk merges with zero, one and several required assertions.
  Verify zero assertion scans without bindings.
- **Comparisons.** Replace one violation with another at the same count.
  Reject the change. Verify partial repair, reintroduction, duplicate keys,
  incompatible definitions and a baseline that advances during evaluation.
- **Incremental evaluation.** Compare complete violation sets and counts
  with full evaluation after deletes, cascades, negative traversals, joins,
  merges and changes of aggregate group. Missing optimization state must
  never change the answer.
- **Reports and measurements.** Check zero counts, nulls, empty populations,
  overflow, expired cursors and restricted evidence. Verify that CLI, Studio
  and MCP agree on the snapshot, outcomes and counts.

## Rollout

1. Add assertion declarations and explicit validation to the compiler,
   embedded engine, server and CLI. Advertise advisory validation only.
2. Ship versioned bindings, writer compatibility checks and enforcement
   together once every publication path passes the concurrency and failure
   tests.
3. Add stable violation keys, explicit comparisons and the no-regression
   policy. Keep clean enforcement as the default.
4. Add dependency pruning and local evaluation where full-scan benchmarks
   justify them. Require parity with the full evaluator.
5. Add scalar measurements, historical report views and Studio integration.
   Expose the same diagnostics through MCP.

## Alternatives

### Stored Queries and an External Runner

This is sufficient for audits and works with unpublished commits. It also
requires every writer to run the checks and publish exactly the result it
inspected. A writer that omits the check can violate the rule.

### Additional Schema Constraints

Keys, bounds and cardinalities remain the simplest way to express local
constraints. Adding a new decorator for each combination of relationships
would duplicate features we already support in the query language.

### Store Rules as Graph Data

Rules stored as nodes are easy to inspect and annotate. A writer with
access to those nodes could also change the rules governing its own write.
Protecting the nodes would require a separate administrative contract.

### Validate Changed Records Only

This reduces the cost of small edits. It also misses cases where deleting
one edge invalidates an untouched node. We can revisit this optimization
once we can compare its results with complete evaluation.

## Unresolved questions

- Which contract version boundary can reliably exclude older writers,
  including clients opening the graph directly?
- Which aggregate expressions can the compiler certify as exact across all
  execution plans?

## References

- [Great Expectations] and [running validations][run the suite]
- [Unpublished graph commits][unpublished commit]
- [Omnigraph write path][write path]
- [Architectural invariants][architectural invariants]

[Great Expectations]: https://docs.greatexpectations.io/docs/core/define_expectations/
[run the suite]: https://docs.greatexpectations.io/docs/core/run_validations/
[unpublished commit]: 2026-10-10-unpublished-graph-commits.md
[write path]: ../dev/writes.md
[architectural invariants]: ../dev/invariants.md
[testing map]: ../dev/testing.md

## Decision log

- 2026-12-15 — Specified baseline comparisons, derived checks, measurements
  and client behavior. Kept later phases separate from the initial
  full-snapshot evaluator.

- 2026-12-15 — Proposed named assertions and branch-level enforcement.
  Separated explicit validation from enforcement so we can ship audits
  while establishing compatibility with older writers.

---
rfc: "2026-12-15-graph-assertions"
title: "Graph assertions and publication checks"
track: maintainer
status: draft
implementation: not-started
authors:
  - Codex
created: 2026-12-15
updated: 2026-12-27
discussion: https://github.com/ModernRelay/omnigraph/issues/1713
supersedes: []
superseded_by: []
blocked_on:
  - "Enforcement requires a new graph format, so existing graphs must be rebuilt by export and load."
  - "Installation requires crash recovery and historical resolution of the exact accepted assertion revision."
---

# RFC: Graph assertions and publication checks

## Summary

An **assertion** is a named, parameterless [GQ read](#write-the-checks).
Each row identifies a violation. A complete, empty result passes.
An [audit](#inspect-audit-or-preview) reports violations on one snapshot.

A [requirement](#require-checks-on-a-destination) makes an assertion
mandatory on a destination. The first enforcement release supports
`main`. Omitting the operation filter covers every publication there.
Adding `operation: merge` restricts it to incoming merges. Before the
complete result becomes visible, Omnigraph must establish that every
applicable assertion holds. A violation and an unavailable decision both
stop publication, with [different errors](#api-and-results).

## Motivation

Omnigraph enforces types, keys and relationship cardinalities on every
write. Some integrity rules depend on a combination of property values
and relationships that these constraints cannot express. GQ can already
find many such violations. Today each publisher must decide which queries
to run, interpret their results and ensure that the checked state is the
one readers will see.

An assertion lets the owner declare the rule once in terms of domain
concepts. For example, every published claim must cite a source. A draft
may have no citations, so a minimum cardinality on all claims would be
too strict. Checking only when a claim becomes published would miss a
later deletion of its last citation.

### Why check the result of a merge?

Start with a draft claim and one citation. On one branch an editor
publishes the claim. On another a reviewer removes the citation. Each
branch satisfies the rule. The edits touch different records, so they
can merge without a write conflict. The result is a published claim
with no citation.

The [review workflow](../dev/workload.md) therefore needs three guarantees.

1. **Check the complete candidate.** Include unchanged records whose
   relationships changed, even when both input branches passed.
2. **Apply the destination's rules.** Working branches can admit incomplete
   work. A merge must satisfy both the destination's continuous rules
   and its merge rules, regardless of what the source required.
3. **Publish exactly what passed.** If a competing edit changes the
   candidate or its rules during evaluation, recheck or refuse.

### How teams check data today

The important difference between common approaches is when somebody can
first rely on the result.

| Approach | What the operator does | What the reader can rely on |
|---|---|---|
| Pipeline tests | Write a [dbt data test](https://docs.getdbt.com/docs/build/data-tests) that selects failing records, or run a [Great Expectations validation](https://docs.greatexpectations.io/docs/core/run_validations/) on a batch | A passing result covers the tested batch. The pipeline controls which result it promotes |
| Graph validation | Define [SHACL shapes](https://www.w3.org/TR/shacl/) and inspect a report with focus nodes and, where applicable, paths and values | The report describes the graph that was evaluated and gives the author evidence for repair |
| Transactional constraints | Enable [Stardog guard mode](https://docs.stardog.com/data-quality-constraints), use [RDF4J commit validation](https://rdf4j.org/documentation/programming/shacl/) or declare [Oracle SQL assertions](https://docs.oracle.com/en/database/oracle/oracle-database/26/admin/managing-schema-objects.html) | The database can refuse a transaction that violates an enabled rule |
| Branch integration | Configure [lakeFS pre-merge hooks](#lakefs-actions-and-hooks) or inspect [Dolt merge constraint violations](https://www.dolthub.com/docs/sql-reference/version-control/dolt-system-tables/) | A hook can block promotion. Dolt exposes violations introduced by combining edits so the author can resolve them |

In Omnigraph today, a team can give one trusted service exclusive permission
to publish. Where an operation supports an [unpublished commit](../adr/2026-10-10-unpublished-graph-commits.md),
the service can run stored reads against its ID and publish that ID only
on success. This approach leaves a gap for a [merge that changes only
lineage](#which-merges-need-a-decision). The service must also control
changes to the checks and prevent other writers from bypassing it. The
cost of maintaining that agreement grows with the number of independent
publishers.

### When must the rule hold?

Choose the guarantee a reader needs. If every published claim must have a
citation, make that a continuous requirement. If a reconciliation matters
only when integrating work, require it on merges. Direct sync writes then
run no scans for that check. They can introduce a violation that blocks
even an unrelated merge.

Manual checks are available in both cases. An author can also try a rule
on a task branch before installing it anywhere. The rule can check that a
citation exists. Whether the source supports the claim still needs review.

## User and operational behavior

The following interfaces are proposed. The reads themselves work as
ordinary GQ today.

### Write the checks

Save this read in `integrity.gq`. Starting from claims lets it find
published claims with no outgoing citation.

```gq
query missing_citation() {
    match {
        $c: Claim { status: "published" }
        not { $c cites $s }
    }
    return { $c.@id as claim_id, $c.slug as claim }
}
```

Save the second read in `reconciliation.gq`. It finds reciprocal
dependencies. Task slugs are unique and required, so the comparison
reports each pair once. Self-loops and longer cycles need other rules.

```gq
query reciprocal_dependencies() {
    match {
        $a: Task
        $a dependsOn $b
        $b dependsOn $a
        $a.slug < $b.slug
    }
    return { $a.slug as task, $b.slug as prerequisite }
}
```

Start with tasks A and B and no dependencies. Fork `review`, add A → B
on `main` and B → A on `review`. A key on the ordered endpoints admits
both. On Omnigraph 0.18.1 we prepared the merge with
`branch merge review --into main --as-commit` and ran the second read
against its ID.

| Snapshot | Rows |
|---|---|
| Target head | None |
| Source head | None |
| Unpublished merge | One row with task A and prerequisite B |
| Target after preparation | None, with the same head as before |

### Require checks on a destination

Add `assertions` to a graph in `cluster.yaml`.

```yaml
graphs:
  knowledge:
    schema: knowledge.pg
    assertions:
      main:
        - file: integrity.gq
        - file: reconciliation.gq
          operation: merge
```

The destination chooses what must pass. An unfiltered entry applies to
every publication, including a merge. The filter matches the operation
that produced the candidate. A bulk load is a direct write in every load
mode. Publishing a prepared branch merge with `commit publish` is a merge.

| Action under this configuration | Citation check | Reciprocal dependencies |
|---|---|---|
| Prepare an unpublished commit for `main` | Deferred | Deferred |
| Publish a mutation or load on `main`, including `commit publish` of a mutation | Required | Skipped |
| Publish a merge into `main`, immediately or via `commit publish` | Required | Required |
| Write to `review` or merge into it | Skipped | Skipped |
| Audit the full installed set on `main` | Report | Report |

To check **only on merge**, put both reads in `checks.gq` and use the
following value for `assertions`. Ordinary writes now run zero assertion
queries. The next publishing merge must leave both reads empty, even if
a direct writer caused the problem. A merge that repairs the violation
can pass. Restrict direct changes through
[branch policy](../user/operations/policy.md) if every change needs review.

```yaml
main:
  - file: checks.gq
    operation: merge
```

A file selects all its declarations. Use `name` to select one, for example
`{file: checks.gq, name: missing_citation}`. A file that is never selected
can still be checked manually. Listing files under `assertions` does not
register them in the served [query catalog](../user/clusters/config.md).
To allow ordinary stored invocation as well, explicitly declare them under
`queries`.

### Inspect, audit or preview

`assertions show` and `assertions check` are read-only. Start with local
source on a working branch, then inspect and audit the installed set.

```bash
omnigraph assertions check --query integrity.gq --target ./work.omni --branch review
omnigraph assertions check missing_citation --query checks.gq --target ./work.omni --branch review
omnigraph assertions show --target production --graph knowledge --branch main
omnigraph assertions check --target production --graph knowledge --branch main --json
omnigraph assertions check --target production --graph knowledge --snapshot "$ID" --json
```

Use `branch merge --dry-run` to ask whether a particular merge would
pass. It resolves both sides before checking. An audit of the source
alone misses the pair above.

```bash
omnigraph branch merge review --into main --dry-run --target production --graph knowledge
```

Use the [ordinary read target](../user/branching/index.md#unpublished-commits).
Supply `--branch` or `--snapshot`, never both. Omitting both uses the
ordinary read default. `--query FILE` selects supplied source on that
target. Without it, audit the full installed set as follows.

| Read target | Which definitions to audit |
|---|---|
| Live branch | Its installed revision at the pinned head. Only `main` can have requirements in this release |
| Published ID | The revision of the original destination at that publication |
| Live unpublished ID | The full revision on its recorded destination at its pinned parent, after normal freshness checks |
| Unattached ID | There is no publication to check. Require supplied source |

An optional positional name narrows the selected set. Never look up a
missing name in the stored-query registry. An empty installation is a
valid answer to `show`. A manual check selecting nothing fails explicitly,
so a misconfigured CI job cannot silently pass.

**An audit answers the same question before and after publication.**
Suppose citations are required only on merges. A direct proposal for an
uncited claim fails the citation audit, but the citation rule allows the
write. Auditing that same ID after publication still finds the claim.
The result identifies which findings apply to a pending publication.
No audit authorizes a later write.

Advancing the merge source leaves the proposal pinned to its recorded
input. Advancing the destination beyond its parent, even by changing only
requirements, expires the proposal. A fresh read of an expired proposal
returns `not_found` even with `--query`. A published ID follows ordinary
retention and [historical read eligibility](#historical-reads).

### Deploy and remove rules

Use the existing [cluster deployment workflow](../user/cli/managed-lifecycle.md).
For a managed target, edit a pulled bundle and use its base revision,
the new pushed revision and the ready preview ID in sequence.

```bash
omnigraph cluster validate --config ./customer-config
omnigraph cluster push --target production --config ./customer-config \
  --expected-revision "$BASE_REV" --message "Require citations on main"
omnigraph cluster plan --target production --rev "$NEW_REV" --json
omnigraph cluster apply --target production --plan "$PREVIEW_ID" --json
```

Source-based deployments keep `cluster plan` and `cluster apply` with
`--config DIR`. A plan shows the resolved definitions, the destinations
and filters before and after, and any removals. Editing GQ can change
enforcement with no YAML diff. Planning describes the change without
certifying live rows. Audit the files first to estimate the work and find
violations. Apply checks the actual state during installation.

For a standalone graph, pass the value of `assertions` directly as
`rules.yaml`. For example, the [merge-only YAML](#require-checks-on-a-destination)
above is a complete standalone file. The existing `schema plan` and
`schema apply` commands accept `--assertions FILE` and allow `--schema`
to be omitted for a rule-only change.

```bash
omnigraph schema plan --target ./work.omni --assertions rules.yaml --json
omnigraph schema apply --target ./work.omni --assertions rules.yaml \
  --if-review-digest "$REVIEW_DIGEST"
```

An explicit map replaces the whole set. Use `{}` to clear it. Omitting
`--assertions` on a standalone schema edit preserves the existing set.
A cluster bundle represents complete desired state, so omitting the field
there proposes an empty set. Any resulting removal, replacement or
narrowing requires [review of that exact change](#bind-review-to-the-change).
For a source-based apply, take `REVIEW_DIGEST` from the plan's
`review_digest`. Rule-only changes work while task branches are open.
If a broken rule blocks writes, remove it with this same workflow.

### API and results

Use one engine operation per read and one shared wire type per response.
The CLI and SDK use the same semantics.

| CLI | HTTP | Engine or SDK |
|---|---|---|
| `assertions show` | `GET /graphs/{graph_id}/assertions?branch=main` | `show_assertions(branch)` |
| `assertions check` | `POST /graphs/{graph_id}/assertions/check` | `check_assertions(target, selection)` |

`show` lists the live branch, head, installed revision, and each
definition's name, GQ, digest and requirements. `check` takes `branch`
or `snapshot`, optional `name` and optional `query`. For a file, the
client reads it once and sends GQ text in `query`. The server never
opens a path supplied by a caller.

For example, `POST /graphs/knowledge/assertions/check` with the following
body audits the entire installed set on a direct proposal.

```json
{"snapshot": "P"}
```

With the [merge-only configuration](#require-checks-on-a-destination),
the audit finds uncited claim C7. Neither check blocks this direct write.
IDs and digests are abbreviated.

```json
{
  "graph_id": "knowledge",
  "graph_commit_id": "P",
  "schema_digest": "s…",
  "source": "installed",
  "revision": "r…",
  "proposal": {"branch": "main", "parent": "H", "operation": "mutation"},
  "outcome": "failed",
  "assertions": [
    {
      "name": "missing_citation",
      "definition_digest": "d1…",
      "required_for_publication": false,
      "outcome": "failed",
      "count": 1,
      "sample": [{"claim_id": "C7", "claim": "C7"}]
    },
    {
      "name": "reciprocal_dependencies",
      "definition_digest": "d2…",
      "required_for_publication": false,
      "outcome": "passed",
      "count": 0,
      "sample": []
    }
  ]
}
```

For a live proposal, `proposal.operation` reports its recorded origin,
`mutation` or `merge`. Only `merge` can be used as a YAML filter.
Include `required_for_publication` only for installed checks on a live
proposal. Omit `proposal` on other snapshots. Supplied audits report
`source: supplied` without an installed revision. Return one result per
selected definition. For a rejected direct write, identify its attempt
and base. Never present the base as a readable candidate.

| Per-rule outcome | Count | Meaning |
|---|---|---|
| `passed` | 0 | An audit completed empty, or enforcement established emptiness by a valid proof |
| `failed` | Positive integer or null | At least one violation. A null count means enforcement stopped early |
| `error` | Null | Evaluation failed. Keep the underlying error and any permitted witnesses |
| `not_run` | Null | An earlier refusal stopped enforcement |

Audits count the full result even with a zero sample budget. Bound
examples by rows and bytes. Order is unspecified. With an exact count,
a shorter sample means some rows were omitted. With a null count, treat
all samples as partial. An error takes precedence over findings. Only a
nonempty selection of passed checks gives a passing audit.

- A completed audit returns HTTP 200. `assertions check` exits 0 on pass
  and 7 on violations. [Managed operations](../../crates/omnigraph-cli/src/managed/lifecycle.rs)
  already use exits 1 through 6.
- Refuse an empty manual selection with `400 bad_request` and reason
  `no_assertions`. A missing requested name is also an input error.
  An ordinary evaluation failure exits 1. Preserve existing usage,
  retry and precondition codes.
- A violation during a publication or preview returns
  `409 assertion_violation`. With no effects the remedy is `action: fix`.
  Preserve the existing disposition and exit rules for partial or
  uncertain effects.
- A failed evaluation keeps its underlying status, code and remedy,
  such as [`413 resource_limit`](../user/branching/merge.md). Include
  the permitted report in the error detail. A budget, storage fault or
  deadline cannot produce a pass.

## Design

### One evaluator

Parse the whole GQ file. With a name, select exactly that declaration.
Without one, select every declaration and reject an empty file. Compile
the selection through ordinary GQ against one schema. Apply the same
eligibility checks to supplied and installed definitions. A syntax error
anywhere prevents selection. A type error in an unselected declaration
does not affect a named check. A selected mutation invalidates the
whole request. Never drop a declaration to obtain a pass.

Require unique names, no parameters and explicitly named scalar outputs.
Preserve duplicate rows, `distinct` and normal null semantics. A comparison
can exclude a null. Require a result that can be empty. In particular,
reject an [aggregate-only return](../user/queries/index.md) such as
`return { count($c) as n }`. Even an empty input produces the violation
`{"n": 0}`. Returning a group key alongside a checked count can produce
no rows and is eligible.

Check typed expressions, including nested blocks and casts. Start with
named traversals, joins, negation, exact comparisons and checked counts.
Reject external inputs, clocks, ranking, limits, layout-dependent
expressions and unproven arithmetic. An execution setting can alter
cost or exhaust a budget. It cannot change the logical answer or turn
incomplete execution into success.

Exclude [wildcard traversals](../user/queries/traversal.md) initially.
Adding an edge type can change their membership without editing the
query. On 0.18.1, a wildcard found the edge from A to B on `main` but
failed on that exact commit by ID. Naming `dependsOn` found the edge
through both selectors.

Resolve the selector once per audit. Hold that snapshot, its schema and
the selected definitions until every read finishes. Two individually
consistent reads of a moving branch can [report a pass that was never
true](#why-capture-once-per-audit).

For pending changes, construct the view from the operation's resolved
result before staging durable data. Use the same view for a preview and
the publishing path.

- Start from the destination's pinned tables. A merge can take a whole
  table from the source when the [classifier](../dev/merge.md#per-table-decision)
  proves adoption. Keep every other unchanged table at its destination pin.
- For a changed table, expose its final rows. Apply inserts, replacements,
  updates and removals by record identity, including cascades. An overwrite
  replaces the whole table. A partial column update retains the other
  columns. Reuse the operation's validated effects so input skips, merge
  resolution and evaluation agree.
- Make scans, counts, lookups and traversals see the same rows. A base
  index can miss a new edge or retain a deleted one. Use it only with
  proven coverage of the result. Keep temporary tables and derived indexes
  private to the attempt. Two candidates can share a parent and have
  different answers.

Bound memory and local scratch space. If a required view cannot be built
within budget, return an evaluation error. Never fall back to checking
only the changed rows or to querying a live branch by name.

### The payment example

[Issue 1713](https://github.com/ModernRelay/omnigraph/issues/1713) asks to
reject two independent allocations of 60 against one payment of 100.
For a payment with a variable limit the natural predicate is
`sum($a.amount) { $p $a:allocates $o } > $p.amount`.

Two [ordinary GQ limitations](../user/queries/index.md#correlated-blocks)
matter. Linting this predicate returned T40 because the bound is an outer
property. A literal 100 passed lint. Also, integer sums round to F64 before
comparison. A total of 9,007,199,254,740,993 can compare equal to a limit
one unit lower. An exact accumulator alone cannot prevent this.

Reject that predicate for enforcement until ordinary GQ supports both
correlated bounds and an exact comparison through the final predicate.
Keep existing rounded reads compatible. Any new exact operation belongs in
GQ with its own query tests. The reciprocal-pair rule can ship independently.
The payment acceptance criterion stays open until both prerequisites land.

### How requirements compose

`assertions` maps a destination to a list of entries. Accept only `main`
in the first release. Refuse every unsupported destination during
configuration validation, including one with an empty list.

| Field | Selection |
|---|---|
| `file` | Required path to one GQ file, relative to the declaring YAML file. No directories, globs or registry lookups |
| `name` | Optional declaration within that file. Omission selects the entire file |
| `operation` | Optional publication filter. The only supported value is `merge`. Omission includes every way to publish, including future operations |

Capture each source once under the [configuration loader's](../../crates/omnigraph-cluster/src/config.rs)
path and size limits. Resolve all entries from that capture. Reject
unreadable files, duplicate mapping keys, unknown fields, explicit nulls,
blank values and unsupported filters. Default a filter only when its
field is absent. An empty list contributes no requirements.

Expand each entry to one requirement per selected read. Within a
destination the same name must resolve to the same bound definition.
Refuse conflicting definitions even when their filters differ.
An entry applies when all its filters match. Take the union across
matching entries and establish each distinct query once. The engine
derives the operation from the request or the [recorded proposal
inputs](../../crates/omnigraph-catalog/src/unpublished.rs).

Suppose `main` already requires citations on merges. Adding the same
read without a filter requires a clean head. On merge, one check now
satisfies both requirements. Removing the unfiltered entry later leaves
the original merge requirement in force. Preserve both reasons in
`show` and in plans. Reordering or repeating an identical entry has no
effect on the installed revision.

### Destination authority and identity

The engine stores one immutable revision on the `main` manifest chain.
It contains the normalized definitions, their names, evaluation semantics
and referenced schema identities, plus the sorted set of requirements.
A definition digest covers one bound declaration. A revision digest
covers all definitions and requirements. The deployment's input digest
separately covers source bytes and configuration.

Consequently, adding a query to a whole-file selection changes the
revision. Editing only an unselected neighbor can change the bundle
digest without changing the installed rule. Never use the current
[stored-query resource digest](../../crates/omnigraph-cluster/src/config.rs)
as definition identity. It covers the entire file. Writers never read
a mutable registry or a source path.

A rule-only change publishes one new `main` commit with unchanged data
schema and table pins. The [change feed](../user/branching/changes.md)
delivers an empty block and advances its cursor. Retain the revision
needed by each readable commit, including through archive and cleanup.
Record a removal as an explicit empty revision, never as a missing one.
A verified empty set imposes no restriction. Missing evidence about an
installed set is an error.

A fork can share the commit and physical manifest that carry `main`'s
rules. It has no requirements of its own. A live branch audit therefore
uses that branch's authority. An audit by commit ID uses the revision
of the original publication. These can differ even at the same head.
A new commit on a task branch records no active requirements. Reopening
or merging must preserve this distinction.

A merge takes data from the source. It cannot import, erase or replace
destination requirements, even on a fast-forward. Compare data schema
compatibility separately from assertion revision equality. A rule-only
commit must neither manufacture a data conflict nor make a merge skip
the destination check.

### Bind review to the change

Suppose a reviewer approves restricting the citation requirement to
merges. Another deployment strengthens its predicate before apply.
The desired files are unchanged, but applying them now also removes the
stronger predicate. The reviewer never saw that replacement.

Extend the existing plans with a `review_digest` over the canonical
change. Include the resolved target and graph, applied configuration
base where present, desired input digest, current and proposed schema
identities, destination identity and both assertion revisions. Show
changes in the resolved reads even when their paths are unchanged.
Exclude timestamps, display text and physical maintenance versions.

- Managed apply keeps `--plan PREVIEW_ID`. Bind the digest to that preview.
- For source-based cluster and standalone apply, take
  `--if-review-digest "$REVIEW_DIGEST"` from the reviewed plan. Require
  it for removal, replacement or weaker enforcement, including by
  omission. Check it whenever supplied. Treat a changed predicate as
  replacement without attempting to prove logical implication.

Capture sources once and recompute the change against current authority.
Refuse a missing required digest or mismatch before effects. Carry those
inputs through acceptance and publication. The digest proves equality.
It neither grants permission nor proves a human approved the change.

Review covers the rule change. Data can advance during review. Apply
must establish the continuous rules on its own pinned head and fence
that head through publication. Preserve stricter base conditions where
the deployment already requires them.

### Installation and recovery

Use the [control plane](../dev/control-plane.md) for desired configuration
and the engine for the effective revision. A served cluster plan checks
sources and authority without opening the graph for evaluation. Apply
closes admission on affected graphs and drains them before full engine
preparation. Budget installation scans as time during which requests
can be refused (D8). A standalone apply uses the existing writer gates.

1. Authorize the captured change. Bind eligible reads to stable schema
   identities. Check the accepted head, schema and previous revision. A
   new graph must establish its initial rules before admitting writes.
2. Establish every new or changed continuous rule on the resulting
   state, including promotion from merge-only. Compile merge-only rules
   without requiring a clean head. Warn in the plan that existing
   violations can block the next merge. Reuse a continuous proof only
   with unchanged meaning and inputs.
3. Publish the revision and lineage together against the exact manifest
   version the checks read. Any write that lands first invalidates the
   attempt. Recheck before retrying. Without an exact version, two
   installers [both succeed and the last one wins](#can-rules-change-while-a-write-is-in-flight).
   An identical revision alone creates no graph commit. The configuration ledger can still record
   a source change.

**Removing a broken rule.** A required scan can exceed its budget on
every attempted repair. The owner must be able to remove that rule with
task branches open. Verify installed membership independently of query
execution. A removal must neither compile nor run the removed definition.
It cannot carry a data write. Other desired sources still have to validate.
An unreadable revision envelope requires recovery.

**Schema changes.** Compare the resolved schema to the accepted one
before [migration preparation](../../crates/omnigraph/src/db/omnigraph/schema_apply.rs).
A rule-only request uses the accepted schema. An actual migration retains
the restriction to `main` with no other live branches (D6). Explicitly
supplied definitions must compile against the desired schema. Rebind
retained reads across supported renames by stable identity. Refuse
incompatible changes until the owner replaces or removes the affected
reads. Drop and re-add cannot silently redirect a reference. Publish the
resulting schema and revision together, with the existing schema feed
boundary.

**Recovery.** Extend the existing [one intent per graph](../../crates/omnigraph-cluster/src/deployment.rs)
and [prepared schema operation](../../crates/omnigraph/src/db/omnigraph/schema_apply/prepared.rs)
to cover a rule-only or combined revision. An assertion change is an
engine effect even when the only edited file is a GQ source. It cannot
use the registry-only path.

Record the old and new revisions, exact base manifest version, parent,
actor and intended commit before effects. For this administrative
publication require the exact base version so [settlement](../../crates/omnigraph/src/db/omnigraph/schema_apply/settlement.rs)
can inspect its single possible successor. A match must prove the
intended revision landed. Today's evidence compares the head, version
and schema contract. Two rule-only installs can [agree on all
three](#can-rules-change-while-a-write-is-in-flight), so also compare the
revision digest. Before recording no effect, prove the original
attempt can no longer occupy that version. Inconclusive evidence keeps
the deployment outstanding. Never replay a possibly successful install
or open admission on an unverified revision. Preserve the existing
cross-graph recovery protocol.

### Historical reads

Select installed definitions from the retained commit. An archived
snapshot can have all its table pins and no open manifest dataset.
Resolve the revision from the archive or the publishing branch's
exact retained manifest version. Verify that it belongs to that commit.
If that evidence is unavailable, fail the audit. Only explicit evidence
of an empty set can produce an empty installation.

Apply ordinary
[historical read eligibility](../dev/contract.md#read) through today's
schema to both installed and supplied queries. If a referenced property
has since been renamed, added, dropped or recreated and the ordinary read
would refuse, return a typed incompatibility error. A successful rebind
for future writes does not authorize historical execution. Never silently
use the current rules, a different snapshot or an empty result.

We renamed `Claim.status` to `state` in 0.18.1. On the old commit, the
original query failed typechecking against today's schema and the updated
query failed the historical property check. The unrelated task query
still ran. On the current branch the updated query found the same claim.

### Which merges need a decision?

Suppose `main` checks citations only on merge. An editor on `main` and
another on `review` each change the same uncited draft to published.
The merged claim already equals the target claim. Accepting the merge
would still record that the source was integrated. The merge must fail
even though it changes zero rows.

| Result | New publication | Assertion decision |
|---|---|---|
| `already_up_to_date` | None. The source is already integrated | None. This says nothing about the data's validity |
| `fast_forward` or `merged` | A merge commit, even with an empty data diff | Check all matching requirements on the combined result |

The [merge outcome](../user/branching/merge.md) selects the check. A dry
run predicts the same decision. To check the current branch regardless
of whether a merge would publish, use `assertions check`.

With those identical edits, the 0.18.1 CLI reported `merged` in a dry
run. A normal merge advanced the head and emitted one change-feed block
with two parents and zero entity changes. The [proposal writer](../../crates/omnigraph-catalog/src/publisher.rs)
requires a table change, so `--as-commit` refused the same merge.
Enforcement cannot depend on creating an unpublished commit.

### Publication and previews

1. Capture the destination incarnation, graph head, schema and requirement
   revision with the operation's normal inputs. Authorize the operation.
2. Resolve conflicts and structural checks. Select the [matching
   requirements](#how-requirements-compose) and establish each distinct
   query's result on the final candidate during preparation. Keep the
   decision internal to that attempt. A client cannot submit a prior
   report as proof.
3. Revalidate under the operation's writer gates. Bind every catalog retry
   to the checked logical inputs and candidate. A different branch lifetime,
   schema, requirement revision or logical data state invalidates the proof,
   even for a keyed upsert or changes on disjoint tables. Reprepare only
   where the underlying operation permits it. Preserve caller-specified
   head conditions and exact proposal identity.
4. Commit through the [manifest compare-and-set](../dev/lance-fences.md#catalog-publication).
   Lance's strict linear overwrite arbitrates a physical version. The
   [publisher](../../crates/omnigraph-catalog/src/publisher.rs) must check
   the logical preconditions again on every attempt. A newer manifest
   with the same head and authority can retain the decision. Preserve
   stricter version checks where already required, including schema apply.

Mutations, loads and Blob writes need a new comparison. They can [carry a
prepared write](../adr/2026-11-10-writes-carried-over-row-preserving-publications.md)
onto a newer head when no row changed, and installing a rule changes no row. Capture the requirement revision with the write's
other authority and refuse the carry when it differs. A merge and a
proposal publication already require the exact head they prepared against.

For the retry itself, follow the existing
[preparation protocol](../../crates/omnigraph/src/db/reprepare.rs).
Prepare outside the gates first. After a retryable change, prepare again
under the branch gate within the operation budget. Carry a proof over a
head movement only where the existing operation permits it and proves
unchanged logical rows, schema, requirements and candidate. Otherwise
recheck or refuse. Maintenance must preserve logical state (E7).

A [publishing merge](../../crates/omnigraph/src/exec/merge.rs) already
holds the target gate while resolving the candidate. For immediate
publication and dry runs, check after resolution, outside any shortcut
for structural validation and before the dry-run return. For unpublished
preparation, defer the decision to publication. Use the captured source
even if the source advances. Preserve existing source lifetime and
schema checks. A dry run takes neither branch gate.

| Operation | Required behavior |
|---|---|
| Mutation, Blob change or load | Check the complete final batch after permitted input skips. A violation refuses the whole write. No assertion decision is needed when no publication is proposed |
| Publishing merge | Check the combined result even if [structural validation can be skipped](../dev/merge.md) |
| Merge dry run or `load --check` | Same assertion decision for the same inputs, with no object-store writes, detached commits, tags or branch creation |
| Unpublished preparation | Keep eligibility and structural checks. An otherwise valid mutation can create a failing proposal or unattached snapshot. Neither operation advances the branch |
| Proposal publication | Check the exact proposal against its recorded parent and current destination authority. Refuse an indeterminate origin |
| Branch creation | A new task branch has no requirements. No assertion scan |
| Requirement or schema change | Apply the [installation rules](#installation-and-recovery) |

When a write creates its destination, branch creation and publication
are separate operations (D14). This applies to [loads with `--from`](../user/branching/index.md)
and [mutations that create a branch](../user/mutations/conditional.md#create-the-branch-with-the-first-write).
A checked load simulates a new branch over the selected base without
inheriting the base's requirements. If the real load creates the branch
and then fails, the branch remains and the response reports partial
effects. Previews cannot predict intervening changes or storage failures.

An assertion refusal changes no published table pins, schema, head or
lineage for the refused publication. A real merge can already have
created temporary input tags. Release them under the normal [merge
protocol](../dev/merge.md). Detached staging follows [existing cleanup](../dev/writes.md).
A repeated proposal publication returns prior success when retained lineage
proves it. Preserve uncertain outcomes when readback is inconclusive.
Ordinary writes have no general request identity (G7).

### Permissions and budgets

**Changing requirements.** Extend the [existing authorization checks](../../crates/omnigraph-cluster/src/authorization.rs)
for an identity-authorized plan or apply. Require cluster `deploy` or
`config_manage` and the [other grants for the requested effects](../user/operations/deployment-permissions.md).
A change to an existing graph's requirements also needs graph `read`
and `schema_apply` on `main`, even for a cluster manager. Include edits
to selected GQ and removals by omission. Authorize under current grants.
Preserve initialization and direct storage trust boundaries.

**Running and inspecting checks.** Use [ordinary read authorization](../../crates/omnigraph-server/src/handlers.rs)
for the selected branch or snapshot. Showing or evaluating installed
definitions also requires read access to the branch that owns them.
The separate `invoke_query` permission applies only when invoking a
[stored query](../user/operations/policy.md). Reject unauthorized
requests before exposing definitions or findings. Never filter out
unreadable inputs and report success.

**Writing.** The engine enforces requirements over the complete candidate
regardless of the writer's read or invocation rights. Preserve existing
[transfer permissions](../user/operations/policy.md). Detailed evidence
also requires read access to every participating branch, including both
sides of a merge, the base for an implicit fork, and the recorded target
and source, if any, for a proposal. If access cannot be established,
return only a generic refusal and the ordinary effect disposition. Hide
names, counts, definitions and examples in diagnostics and traces. The
refusal itself can still reveal information (D9). Keep samples out of logs.

Cancel read-only audits when the caller leaves. An admitted server write
continues after disconnect (write:7). Charge validation and retries to the
operation's internal time, memory, I/O and concurrency budget. Exhaustion
before approval fails closed. After publication use normal outcome recovery.

### Cost for sync and review

In the [sync and review workflows](../dev/workload.md), even a one-edge
change can require a full scan. Select the applicable rules before
building any assertion-specific view. Include dependency pruning in the
first enforcement release.

For a continuous requirement, installation establishes an empty result.
Each accepted transition preserves it. Reuse that proof when the same
query, evaluation semantics and schema apply and no referenced type
changed logically. One proof covers all matching entries for the query.
Use the compiler's [conservative read set](../../crates/omnigraph-compiler/src/query/descriptor.rs)
bound to stable type identities. It includes negative traversals and
their endpoints. Compare those dependencies to the actual final effect
relative to the destination, including skipped inputs and cascades.
The table list in a proposal describes the complete result. Compare it
with the recorded parent to identify changes. If a merge changes no
table, evaluate its merge requirements on the destination pins.

For example, a change to a claim's status cannot affect reciprocal task
dependencies. Deleting a source can remove the last citation without
touching the claim table. A [Blob cell replacement](../../crates/omnigraph/src/exec/blob_write.rs)
can skip an evaluation when it proves that only the Blob changed.
[Ordinary GQ](../user/queries/index.md#blobs) cannot inspect its value.
Keep the write under the same publication checks if that proof is missing.

If a query is required only on merges, direct writes perform no scans
for it. They can invalidate a previous empty result. Every publishing
merge must then evaluate the query, even if it changes only unrelated
types or only lineage. A clean source or an earlier successful merge
proves nothing about the combined result.

Unknown dependencies or incomplete change coverage require full evaluation.
An index or a cache cannot supply authority. Run zero assertion scans
without requirements. Measure time, memory and storage work per rule.

[RDF4J](https://rdf4j.org/documentation/programming/shacl/) uses the
transaction's changes to narrow both the shapes and the data it validates.
Start with the first of those savings here. Skipping a whole rule is
sound when none of its inputs changed. Restricting it to particular rows
requires a further proof. In the citation example, that proof would have
to recover the affected claim from an edge that no longer exists.

## Invariants

Contract: keeps E1–E2, E4–E7, read:3, read:5, write:3, write:7–8,
branch:1–2, merge:7, schema:1 and D14. Changes E3, merge:3, the read,
write, merge and schema rows, and schema+branch for rule-only changes.
Decides the declarative part of D21.

Proposed [contract](../dev/contract.md) wording for adoption follows.

- **E3.** Every commit satisfies the structural schema. Every publication
  satisfies the requirements that match it under the resulting destination
  revision. Undeclared application rules remain the caller's.
- **Read.** An audit reports the selected assertions on one snapshot.
  A passing result means every selected read completed empty. An audit
  neither publishes a commit nor authorizes a future publication.
- **Write and merge (merge:3).** Refuse a violating candidate with
  `assertion_violation`. If the required decision is unavailable, refuse
  with the underlying error. The cost includes the checks. A preview
  validates the same result without effects.
- **Schema.** A requirement change publishes one revision on `main`
  or none. Rule-only changes preserve the accepted data schema and
  work with other branches open. Actual migrations must establish the
  resulting continuous requirements and retain their branch restriction.

D21 would still ask who, if anyone, must independently certify the change.
The engine checks a predicate over the result. It cannot verify a human
review or reconstruct what the source author read (D20). Schema evolution
on task branches (D6), admission pauses (D8) and disclosure by refusal
(D9) retain their existing boundaries.

The [architectural invariants](../dev/invariants.md) still require one
publication, unreachable staging and stable identity. Gates are local to
one process. The single writing process restriction in G2 still applies.

## Compatibility and reversibility

Ship file audits through distinct read-only routes under the existing
[versioned HTTP contract](../dev/versioning.md). A client cannot fall
back to another route when the server lacks the operation. Add both
reads to the [operation inventory](../../crates/omnigraph-api-types/src/operations.rs),
shared DTOs, OpenAPI and read-authorized MCP tools. Add
`assertion_violation` to the closed error registry with the appropriate
wire revision. Coordinate clients that match the enum exhaustively.
File audits create no commit and require no storage change.

An installed definition retains the GQ semantics it was accepted with.
A later compiler or grammar change (D25, D26) must preserve those
semantics, explicitly migrate the rule under review or refuse to
evaluate it. An unreadable rule cannot become an empty result.

Every writer on a graph must check its rules, including direct and offline
clients. [One that does not](#which-recovery-assumptions-have-evidence)
invalidates later decisions as well as its own. A server capability cannot
protect direct writes. A stamp raised on `main` cannot stop a handle that
is already open from publishing to another branch.

Therefore introduce enforcement with a new [graph format
stamp](../dev/versioning.md#graph-storage). A release accepts only its
current stamp, and there is no in-place conversion. Only a release that
checks rules can create or open such a graph, so an unaware writer never
holds a handle to one. Land the stamp and the checks together, since a
stamp identifies an encoding and not a release (G16). Initialization writes
an explicit empty revision. Every commit then has a revision, and a missing
one is always an error.

This costs existing users a [rebuild](../dev/versioning.md#rebuild) by
export and load, which drops history, other branches and schema identity.
Batch it with another format change if one is due. Converting graphs in
place would keep their history. It would also have to exclude old writers
on every branch through an interrupted activation. File audits need no new
format and ship first.

Removing a requirement uses the same deployment workflow. Older software
may still reject retained revisions. A downgrade by export and reload
loses history and schema identity even when record IDs survive. Review
the loss of installed requirements separately.

## Alternatives

### Register every assertion as a stored query

Reusing registry names saves file references. It also couples two
independent decisions. Enforcing a rule would add an entry to the
[served catalog](../../crates/omnigraph-server/src/settings.rs), and
editing that entry could weaken enforcement. Selecting files directly
allows either use or both. The owner must explicitly opt into each.
Both paths can share source capture and the GQ compiler.

### Always enforce or choose a mode

Continuous enforcement gives readers the strongest guarantee. It can
also make a one-row sync wait for a full scan of a type that changed.
A merge-only rule trades away that guarantee and can make an unrelated
merge pay for an earlier violation. The [measurements](#what-does-a-direct-write-pay)
show why the [sync and review workloads](../dev/workload.md) benefit
from a choice.

A list per mode is compact until the next filter requires combinations
of list names. One entry per selected file or declaration lets filters
compose without a new mode. A direct-only filter would let a merge
immediately invalidate the rule. Defer it until a workload calls for it.
Manual checking needs no mode.

### Separate installation commands or flags

An independent installer could make an urgent change without a deployment.
The next deployment could silently undo it. Keep one configuration owner.
A standalone `main=FILE` flag would be short for one unfiltered file.
Selecting a single declaration or adding a filter would require a second
grammar. One explicit YAML value works for both deployment paths without
reviving [implicit project configuration](../adr/0008-retire-omnigraph-yaml.md).

### A separate assertion declaration

A keyword would advertise intent and let a linter apply restrictions
without seeing the operation. A file of ordinary reads already supports
auditing, and installation can freeze those reads and validate their
eligibility. Keep one syntax. Discovery shows the installed definitions
even when the original query file has changed.

### Add a schema construct for each recurring rule

A dedicated constraint can give better errors and a cheaper write path
when the engine knows exactly which records can be affected. Keep that
advantage for keys and cardinalities. Conditional absence, reciprocal
edges and reconciliation already share the operations of a read query.
A separate catalog of patterns would need its own rules for composition,
nulls and typechecking. Prefer the query until measurements justify a
specialized execution plan.

### lakeFS actions and hooks

Both designs can reject a bad merge even when both parents pass. The
difference is **which branch supplies the check**. Consider a team that
adds a citation rule to `main` while a review branch is already open.

We reproduced the [citation example](#why-check-the-result-of-a-merge)
on [lakeFS Community 1.89.1](https://github.com/treeverse/lakeFS/releases/tag/v1.89.1).
Two files held the claim's status and citation count. From a draft with
one citation, `main` published the claim and `review` removed its citation.
A [pre-merge action](https://docs.lakefs.io/guides/hooks/) filtered on
`branches: [main]`. Its synchronous [webhook](https://docs.lakefs.io/howto/hooks/webhooks/)
returned HTTP 409 for a published claim with zero citations. We varied
only where we committed `_lakefs_actions/citations.yaml`.

| Action file before the merge | Webhook calls | lakeFS result | Equivalent requirement under this proposal |
|---|---:|---|---|
| Both branches, added before the fork | 1 | Refused | Refuse |
| Only `main`, added after the fork | 0 | Published the uncited claim | Refuse |
| Only `review`, added after the fork | 1 | Refused | No target requirement |

The second case required no deletion or edit of a check. The action file
was still on the published commit. We repeated the first two cases with
[branch protection](https://docs.lakefs.io/guides/protect-branches/)
active after restarting the server. A direct upload to `main` failed in
both. The merge results were unchanged.

The [merge implementation] and [webhook payload] give three fields
different jobs.

- `branch_id` is the destination. The [event filter] matches `main`.
- `source_ref` is the incoming commit. lakeFS [loads the action files]
  from there. Reading the data at that ID showed a valid draft.
- `commit_id` is the proposed merge. Reading it showed the uncited
  published claim. When we repaired the citation, the exact commit
  the webhook approved became the destination head.

A team can ship a validator with its incoming data this way. To make it
mandatory for older branches, the team must also arrange for those
branches to carry it or control promotion separately. In this proposal,
requiring `missing_citation` with `operation: merge` on `main` covers
the next publishing merge from **any** source. A source cannot add or
remove a target rule.

With the action on both branches, we also tried each event independently.
`pre-commit` alone blocked the bad direct commit and allowed the bad
merge. `pre-merge` alone did the reverse. Both events together blocked
both. In Omnigraph an unfiltered requirement covers every publication,
including a prepared merge sent through `commit publish`. Restricting
it to merges leaves direct writes free of that check.

Hooks suit external decisions, custom code and notifications. Assertions
trade that flexibility for deterministic GQ over the candidate. The engine
can return the violating rows, prove some reads unnecessary and retry
without replaying external side effects.

[merge implementation]: https://github.com/treeverse/lakeFS/blob/v1.89.1/pkg/graveler/graveler.go#L3180-L3233
[webhook payload]: https://github.com/treeverse/lakeFS/blob/v1.89.1/pkg/actions/event.go#L14-L41
[event filter]: https://github.com/treeverse/lakeFS/blob/v1.89.1/pkg/actions/service.go#L267-L308
[loads the action files]: https://github.com/treeverse/lakeFS/blob/v1.89.1/pkg/catalog/actions_source.go#L40-L88

### Require a migration for every change

Tying a rule to the schema migration path would make removing a failing
rule depend on closing the branches it prevents from merging. Reuse the
deployment commands and the manifest publication without imposing that
dependency. A separate mutable registry would need coordination with
each publication to guarantee that the applied rule is still current.

### Enforce on arbitrary branches immediately

Omnigraph already supports [named merge destinations](../../crates/omnigraph-gqt/cases/issue_773_update_conflicts_after_source_merged_older_branch.gqt).
Guarding them introduces two additional decisions. A rule attached to
a name must apply at branch creation and recreation. A rule attached
to a live branch instead leaves an interval before installation and
needs a deletion policy. Changing a shared file can also require several
independent publications with [partial outcomes](#what-deployment-review-must-distinguish).

The shared `main` branch is the first destination that needs this
guarantee. It already has one deployment intent and one settlement
protocol per graph. Keep the destination in the configuration and
refuse other keys until lifecycle and recovery are defined. A team
integrating into `release` can audit it manually in the meantime.

### Admit existing violations

[Oracle's `ENABLE NOVALIDATE`](https://docs.oracle.com/en/database/oracle/oracle-database/26/admin/managing-schema-objects.html)
checks subsequent changes without first validating all existing data.
An equivalent goal here would let the owner of 100 uncited claims repair
one at a time while refusing a new uncited claim. A lower count cannot
prove this. Repairing two claims and breaking a third lowers the count.
Comparing violation keys would require stable identity across rule edits,
duplicate handling and a baseline. Defer that policy. A merge rule
allows a dirty starting state but requires a clean merge result.

## Evidence and tests

The CLI experiments use released Omnigraph 0.18.1 unless stated otherwise.
The engine experiments use temporary test code on the revisions named below.
They exercise parts of the proposal on disposable graphs. No release
implements enforcement. Extend the [existing test owners](../dev/testing.md)
at the boundary each can observe.

The storage review covered Lance 15.0.0 [detached commits](../dev/lance-fences.md#detached-commits),
[branch and snapshot retention](../dev/lance.md#branches-tags-and-cleanup)
and [strict catalog overwrites](../dev/lance-fences.md#catalog-publication).
Lance commits one dataset version at a time. Omnigraph owns both
selection of the graph-wide candidate and the conditions for publishing
its table pins together.

### Can the examples be selected independently?

We ran these controls on disposable local data with Omnigraph 0.18.1.

| Control | Observation |
|---|---|
| Register a file with both example reads and a mutation using `queries` | Discovery registered all three. An explicit name mapping registered one. A trailing blank line or an edit to just the mutation changed all three resource digests |
| Break the type of an unselected read | The named read and explicit mapping still worked. Whole-file discovery failed. A syntax error prevented all three |
| Count uncited claims on an empty graph | A count alone returned one row with zero. Grouping by claim slug returned no rows |
| Inspect the compiler read sets | The negative citation test read `Claim`, `Cites` and `Source`. The dependency test read `Task` and `DependsOn` |
| Plan and apply identical schema source with `review` open | Plan reported no steps. Apply refused before changing the head |

The released CLI rejects the new `assertions` field. We modeled selection
separately with the workspace's YAML library and declarations from
`omnigraph lint`. The two-file example and a shared file with two named
selections produced the same requirements. The merge-only example
selected no reads for direct writes. The model rejected 26 invalid
inputs, including a mutation selected with its file, a misspelled filter
and an unsupported destination. A plain optional field collapsed explicit
null and empty values into omission. Validate the YAML shape before
defaulting.

A separate model enumerated all 16 subsets of two reads with two
conditions each. Combining requirements before matching produced the
same selections as combining their matches. A new publication type
inherited every unfiltered requirement. These models tested selection.

### Why capture once per audit?

On [0.18.2 at `69f1016be`](https://github.com/ModernRelay/omnigraph/tree/69f1016be3b01b8348f53185b1492946dd4e1e65)
we started with an uncited claim and a one-way dependency. One commit
added the missing citation and the reverse dependency.

| State read | Reciprocal pairs | Uncited claims | Verdict |
|---|---:|---:|---|
| Before | 0 | 1 | Fail |
| After | 1 | 0 | Fail |
| First query before the commit, second after | 0 | 0 | False pass |

Two ordinary CLI reads produced the last row. A prototype that captured
the branch once returned the first row and its commit ID. In a separate
test, two checks matched opposite values of a claim's status. We forced
one status change between the reads in each of 16 rounds. All eight
concurrent readers per round kept their starting answer. One pair of
independent reads per round gave eight false passes and eight double
counts. The test forces that ordering and says nothing about its frequency.

### Why audit the full revision on a proposal?

We prepared a mutation that added a published claim with no citation.
We queried the proposal by ID, published it and repeated the reads.
The ID and rows stayed the same. We saw the same result with a prepared
merge.

We replayed those rows under the 16 requirement sets. Eight would admit
the direct write. Selecting only applicable rules before publication
and all installed rules afterwards changed the manual answer in five
of the eight cases. Two changed from pass to fail and three changed from
an empty selection to a nonempty one. Using the full installed revision
both times removed all five differences. The counts describe this fixture
only. The frequency in production is unknown.

We also tried the [API example](#api-and-results) with ordinary GQ.
After publishing C7 on `main`, we forked `review` and added only a task.
The prepared merge still returned C7. Adding the missing citation on
`review` and preparing again gave two empty results. Publishing that
second proposal repaired `main` without a direct edit there.

### What a client can check today

We ran a Python prototype against disposable local graphs on two devboxes
using the same released CLI. It prepared unpublished merges, ran both
queries at the returned commit ID and published only clean candidates.
Other callers could bypass it.

| Experiment | Observation |
|---|---|
| 60 merges, each with 32 claims and 32 task pairs, including 15 cases where only the source advanced | The sorted claim and first-task slugs matched the model in every case. The wrapper withheld 45 proposals with 355 uncited claims and 371 reciprocal pairs in total. It published 15 |
| Two proposals from one head, one publishing a draft claim and one removing its only citation | Both passed separately. In 48 concurrent and 12 ordered trials exactly one landed. Rebuilding the loser exposed the uncited claim every time |
| 24 loads into new branches, including eight with a skipped record | All passed structural preview. Applying each batch to a disposable copy predicted the same findings as the actual load and its unpublished merge. Twelve lacked a required citation |

We also prepared a proposal before installing a simulated rule. Committing
a marker in a separate graph left the old proposal publishable in all 12
trials. Committing a marker on the destination invalidated it in all 12.
With the review branch still open, we could remove that marker after a
query failed to compile and publish a fresh proposal. The marker was an
ordinary data row. This tests the existing head check. A real requirement
revision must invalidate stale proposals **even when no table pin changes**.

A local rerun reproduced these outcomes. The concurrent trials launched
two CLI processes. They exercise contention outside the supported
single-writer topology and do not force a particular interleaving.

On 24 additional inputs the CLI reported zero write calls on the manifest
and table planes for both `load --check` and a fast-forward merge dry run.
The real loads recorded writes on both. A malformed load into an absent
branch reported no effects when checked and partial effects when run.
The new branch remained. Neither preview evaluated native assertions.

For both direct and merge proposals on main and a named destination,
advancing the target made `--snapshot` return `not_found` and
`commit publish` return `precondition_failed`. Advancing only the merge
source left the original proposal readable. Repeating a successful publish
after another write left the later head unchanged.

### Can ordinary GQ check pending rows?

We ran the same two GQ reads inside test builds at `6b39c8f2e` and
`971f44c91`. The prototype supplied fixed rules. Both revisions gave
the following results, counted once per revision.

| Probe | Result |
|---|---|
| Overlay detached table versions on the accepted snapshot before publication | Across 18 mutations and loads on main and a named branch, ten advanced the head and eight were refused. Reopening confirmed every outcome, including deletion of the last citation through a cascade |
| Evaluate before staging, using pinned tables and local scratch for changed rows | The same 18 decisions held. In 12 merge and eight load cases, preview and write agreed with a fresh audit of the actual result. For refused cases we made the same write with the test check disabled on disposable data |
| Count logical store calls in those 20 previews | Zero mutations on both graph storage planes. Real merges recorded manifest writes even on refusal. A fast-forward that skipped structural validation still exposed an uncited claim |
| Publish 16 prepared commits after reopening | Six published, six failed the citation rule and four failed the parent precondition before evaluation. The recorded origin selected the merge rule even when the source had advanced. Replaying success ran no checks |

The scratch prototype materialized changed tables and built private
traversal indexes. It tested insert, update, delete, overwrite, skipped
input, whole-table adoption and same-table merges. At `6b39c8f2e` we
repeated the pre-staging checks with Arrow batches and added four
column patches. Updating only the status kept the omitted vector from
the original row. Two uncited publications failed and two cited ones
passed. This leaves Blob handling, general projection coverage, bounded
cost and served execution to prove.

### What does a direct write pay?

We alternated one cited claim between draft and published. Each graph
had N claims citing one source and N tasks in a chain. The prototype
selected rules **before staging**. If a query was needed, it built a
private copy of the changed table and evaluated the complete candidate.
These are median milliseconds over 15 edits per column after warm-up,
rotating the order each round. We used the **unoptimized** test build
of `6b39c8f2e` on local storage.

| N | No rules | Both merge only | Only unrelated rule continuous | Both continuous, skip unrelated | Force both reads |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 22.3 | 21.1 | 21.6 | 37.6 | 56.4 |
| 10,000 | 26.2 | 25.6 | 26.4 | 86.0 | 167.0 |
| 50,000 | 35.0 | 34.8 | 36.8 | 265.5 | 613.2 |
| 100,000 | 50.8 | 50.2 | 50.2 | 513.7 | 1,238.0 |

The first three columns ran zero assertion queries. At N = 100,000
each recorded a median of 29 table GETs. The last two ran one and two
queries respectively and recorded 126 and 180 GETs. These are logical
calls on the graph's table store. They exclude private scratch I/O.
Elapsed time includes scratch work. The test used fixed requirements,
one writer and no network. It establishes neither zero overhead nor a
production latency bound.

Using detached table versions instead, the same revision took 52, 54,
53, 437 and 1,025 ms at N = 100,000. This path ran inside the writer
gate and cannot serve a preview that must avoid durable writes. Both
experiments show why we select rules before paying to build a view.

Separately, with the released CLI on local storage at that size, the
citation and reciprocal checks took 75 and 140 ms and the unchecked edit
took 25 ms (15 calls each, separate processes). Reversing the order of
graph sizes gave 73, 140 and 24 ms. After `optimize`, the reciprocal
check recorded nine table GETs instead of 159 and took 147 ms. Measure
storage work and elapsed time independently. Adding these standalone
times would count graph opening more than once.

### What happens when only the graph head changes?

At `6b39c8f2e` and `971f44c91` we advanced lineage without changing
schema or table pins. In 20 attempts on main and 20 on a named branch
per revision, the exact catalog precondition refused every stale attempt.
The [write revalidation path](../../crates/omnigraph/src/db/omnigraph.rs)
carried every attempt onto the new head. Both results are correct today.
Once a lineage change can install a rule, the engine must compare the
requirement revision **before** carrying a decision. By the time the
catalog sees the updated head, it cannot tell which rules the original
attempt checked.

A failure injected before publication left the original head on reopen.
After publication but before acknowledgement, reopening found the intended
commit. These probes exercised lineage only. They did not persist rules
or verify recovery of their contents.

### Can rules change while a write is in flight?

We combined the YAML selection, the evaluator and a stored revision in
one test build of `69f1016be`. Rules came only from the manifest version
each attempt was based on. A test then paused each publisher after its
decision, made the citation rule continuous and let the publisher finish.
Every publisher carried an uncited published claim that its original
rules did not check. We repeated the run without comparing revisions.

| Publisher | Revision compared | Not compared |
|---|---|---|
| Mutation | Rechecked, then refused as a violation | **Published the uncited claim** |
| Load | Rechecked, then refused as a violation | **Published the uncited claim** |
| Merge | Refused, the head had moved | Refused, the head had moved |
| Proposal publication | Refused, the head had moved | Refused, the head had moved |

We also reversed the race and landed a write between an installation's
scan and its publication. Installation was refused for a violating write
and for an unrelated one. On retry the first reported the violation and
the second installed.

The same revision gave these results on local storage.

| Probe | Result |
|---|---|
| Publish the rule in a second step after its commit | Readers could see the new head without its rule |
| Two installers from one version | Without an exact version both landed and the last won. With it, one landed |
| Lose the acknowledgement, or panic after publication | A cold reopen found the intended commit. Before publication it reported an unknown outcome with the version still free |
| Install a different revision under the same intent | Today's settlement evidence accepted it. Comparing the revision refused it |
| Corrupt the GQ files after installation, then reopen | The stored rules still decided every write |
| Read rules by commit ID after 40 more commits and `cleanup --keep 1` | The exact manifest version returned the original rules. The in-memory snapshot for that ID had none |
| Read rules from a commit older than the first installation | Indistinguishable from a lost revision. An explicit empty revision at initialization removes the case |

The prototype stores the revision as test-only manifest metadata. It has
no storage stamp, ledger entry or rule-only intent. Nothing here covers
a killed process, object storage, several processes, Blob writes or a
served cluster.

### What deployment review must distinguish

On a disposable 0.18.1 standalone graph, we planned adding type `Planned`,
edited the source, then applied it. The graph contained `Changed`.
On a direct local cluster we previewed query B over query A, deployed C,
then previewed B again. Both previews had the same `input_digest` and
different `before_digest` values. This is expected for source-based
deployment. The [bundle digest](../../crates/omnigraph-cluster/src/deployment.rs)
identifies desired input. It cannot identify which rule is being removed.

A state model explored 285 reachable states across one to five branch
destinations, including an in-flight publication racing settlement.
Partial outcomes appeared with two branches. The model assumes exclusive
admission, retained evidence and atomic ledger writes. It supports
limiting the initial design to one destination per graph. It does not
establish the storage properties it assumes.

### Which recovery assumptions have evidence?

At both revisions, the [existing deployment failpoint tests](../../crates/omnigraph-cluster/tests/failpoints.rs)
passed for interruptions, process death and corrective deployment after
partial progress across graphs. At `6b39c8f2e` the unmodified debug test
overflowed the default thread stack. It passed with the [CI stack setting](../../.github/workflows/ci.yml).
The [current ledger entry](../../crates/omnigraph-cluster/src/deployment.rs)
records one outcome per graph. Branch-level recovery remains untested.

To test activation in place we gave a catalog writer a valid epoch and confirmed it
could publish. We then raised one manifest's stamp from 20 to a synthetic
unsupported 21. We did this either before the next attempt or just after
the [publisher](../../crates/omnigraph-catalog/src/publisher.rs) checked
its preconditions. Every fresh open refused. The already-open writer
behaved as follows.

| Manifest changed | Publication destination | `6b39c8f2e` before / during | `971f44c91` before / during |
|---|---|---|---|
| `main` | `main` | Refused / refused | Refused / refused |
| `feature` | `feature` | Refused / refused | Refused / refused |
| `main` | `feature` | Published / published | Refused / published |

The later revision [checks main when opening a branch](https://github.com/ModernRelay/omnigraph/blob/971f44c9109f4c20fce4192dadc285e2d640e0f2/crates/omnigraph-catalog/src/layout.rs#L194-L211).
A later change to main cannot invalidate a compare-and-set on a separate
branch manifest. These tests force an ordering inside one process. They
simulate an unreadable stamp. They show why raising a stamp in place on
`main` would not be enough.

A stored revision alone protects nothing. With the citation rule stored
on a disposable graph, the prototype refused an uncited claim and the
unmodified CLI from `main` published it. The revision was carried forward
unchanged. The prototype then skipped the rule on an unrelated write,
because pruning assumes every earlier publication was checked. Only a
full audit found the claim. One unsupported writer therefore invalidates
later decisions as well as its own.

### Release criteria

Extend the [existing owners](../dev/test-ownership.md) at the cheapest
tier that can observe each behavior. Compare optimized decisions with a
full evaluation of the same final rows.

| Owner | Required evidence |
|---|---|
| Compiler, GQT and served GQT | Match the examples, nulls, duplicates, empty inputs, grouped counts and missing edges. Refuse aggregate-only results and each unsupported construct, including nested ones |
| Cluster and standalone configuration | Resolve identical maps identically. Reject unknown destinations, typos, nulls, empty files, conflicting definitions and selected mutations. Keep assertion-only files out of the query catalog |
| Requirement composition | Reorder and repeat entries without changing the revision. Match a read twice and evaluate once. Remove the unfiltered entry and retain merge enforcement after reopening |
| CLI, HTTP, SDK and MCP | Match supplied and installed results on the same inputs. Test positional narrowing, missing names, empty sets, zero sample budget, output truncation, exit codes and old-server refusal |
| Engine load and merge | Match preview and write decisions on identical inputs. Prove zero preview storage writes, D14 earlier effects and whole-batch refusal after allowed input skips |
| Merge authority | Fork before installing the rule on `main`. Check both merge orders, fast-forward and lineage-only publications. An unrelated merge into a dirty target fails. A no-op gives no verdict. Merging `main` into a task branch carries no requirement |
| Proposals and history | Reopen prepared direct and merge commits. Use recorded origin even after source movement. Audit the same ID before and after successful publication. Reject expired IDs with and without source and require supplied reads for unattached snapshots |
| Catalog and schema | Race a rule edit with a keyed write, a disjoint edit and metadata contention. Check rule-only feed blocks, archived revisions and non-inheritance after reopening a fork. Rebind supported renames for future writes while preserving historical refusals |
| Deployment | Exercise source edits without YAML changes, omission, stale review, grant changes and promotion on dirty data. Advance only data and recheck on apply. Remove an invalid or over-budget rule while branches remain open |
| Failpoints and recovery | Lose an install reply. Crash on both sides of publication and settlement. Race late publication with settlement. Recover one verified revision without duplicate effects. Disconnect an admitted writer |
| Policy | Refuse an effective rule edit with only `deploy`. Audit a permitted file and installed set without `invoke_query`. Deny unauthorized inspection and redact write evidence when any participating read grant is absent |
| Format admission | Refuse the previous and next stamps on `main` and on named branches before any effect, embedded, served and direct. Find an explicit empty revision on a fresh graph's first commit. Export from the previous format, load and install rules |
| Payment support | Before claiming support, compare each total to its payment, reject 120 against 100, allow equality, distinguish adjacent integers above the F64 precision boundary and refuse overflow |

Extend the [DST storage-cost golden](../dev/testing.md#dst-storage-cost-golden).
Measure release builds on local and object storage for sync edits, bulk
merges and installation. Compare small sync commits with the
[workload target](../dev/workload.md#targets) of under one second on a
warm server near its store. Record latency, admission pauses, memory,
requests, bytes and retries. Require zero scans without applicable rules
and for proven disjoint continuous rules. Verify decision parity after
deletes, cascades, Blob-only edits, missing indexes and merges.

## Rollout

1. Ship supplied audits through `assertions check --query` and the
   corresponding read API on branches and snapshots. Require explicit
   source at this stage. No persisted definitions or enforcement.
2. Ship installed inspection and audits, configuration deployment,
   preview parity, pruning and enforcement on `main` together after
   compatibility, recovery and contention tests pass. Raise the graph
   format stamp in the same release. Reject unsupported
   destinations explicitly. Every path that can publish to `main` must
   honor the same requirements before installation is enabled.

Record implementation progress as each phase lands. Other destinations
and keyed comparisons require separate decisions. The payment example
remains open until GQ can express it exactly.

## Unresolved questions

Which storage representation will retain each commit's governing
definitions, including in the archive and after cleanup? Resolve this
before accepting the durable format. Supplied audits are independent of it.

## Decision log

- 2026-12-27 — Compare the requirement revision when a prepared write is
  carried onto a new head and when settling an interrupted installation.
  Install against an exact manifest version and record removal as an
  explicit empty revision. A combined prototype showed the failure each
  rule prevents.
- 2026-12-27 — Introduce enforcement with a new format stamp instead of
  activating it on existing graphs. Releases now accept one stamp and have
  no upgrade command, so the stamp excludes every unaware writer. Existing
  graphs need a rebuild.
- 2026-12-27 — Select GQ files directly, with an optional declaration
  name and operation filter. Keep registration separate. Use the same
  YAML value for cluster and standalone deployment. Replace the earlier
  per-branch update and settlement proposal with one revision on `main`
  for the first enforcement release.
- 2026-12-27 — Audit the full installed revision on both prepared and
  published IDs. Restrict by operation only for publication and preview.
  Keep evaluation errors specific and reserve CLI exit 7 for findings
  from a completed audit.
- 2026-12-26 — Chose continuous requirements with optional merge
  filtering, including lineage-only merges. Kept `already_up_to_date`
  as a no-op, required preview parity and bound review to the effective
  change. Separated rule-only recovery from schema migration.
- 2026-12-25 — Clarified the distinction between auditing a snapshot and
  enforcing a declared integrity rule on the combined candidate.
- 2026-12-24 — Verified keyed ID reuse and distinguished catalog registration
  from branch materialization. Bound validation to the winning retry.
- 2026-12-24 — Chose schema installation for authority, removed separate
  observation and merge modes, and defined proposal checks and keyed
  acceptance independently of audit completeness. Separated exact payment
  comparisons from the first release.
- 2026-12-15 — Proposed named assertions and branch requirements. Separated
  explicit validation from enforcement and deferred incremental evaluation.

# Schema Design

## In short

Work backwards from the decisions people and agents make. Which facts must
they record, which answers must they recover, and which changes must merge?
Two writers can return the same answer and still create conflicting links.

## Contents

[Design flow](#design-flow) · [Modeling decisions](#designing-for-many-agents) ·
[Worked schema](#10-compose-around-a-shared-core-from-general-primitives) ·
[Evaluation](#auditing-and-evaluating-a-schema) · [Syntax and migrations](schema.md)

## Foundations: Gruber's five criteria

Apply Gruber's *Toward Principles for the Design of Ontologies Used for
Knowledge Sharing* to each proposed distinction.

| Criterion | Review question |
|---|---|
| Clarity | Can a new writer tell when to create a deal? |
| Coherence | Do USD 5 and 500 US cents yield the same amount? |
| Extendibility | Can billing join sales without redefining a customer? |
| Minimal encoding bias | Would the model survive a change in the source file format? |
| Minimal ontological commitment | What evidence justifies requiring exactly one customer? |

## Too loose, too tight

Key customers by name and you merge namesakes and split aliases. Require a
customer for every inquiry and you lose anonymous inquiries. Look for both
failures in real inputs. Writers may disagree on one fact or unanimously
misrepresent a fact they cannot express.

## Design flow

1. Collect real inputs, decisions and failure cases. For each job, name who
   reads, writes and resolves disputes, what the graph owns and what another
   system can correct.
2. Write questions, expected answers, supporting evidence and cases where the
   answer must remain unknown. Keep these independent of the schema.
3. Sketch the smallest `.pg` schema and lint the `.gq` queries against it.
   Trace a duplicate, a correction and two concurrent edits. Identify where
   each rule runs.
4. Compare against a simpler design on held-out cases. Keep a distinction
   when removing it loses a required answer, admits an invalid change or
   raises the cost of doing the work.

## Designing for many agents

### 1. Design identity first

Define when two records describe the same entity. Scope external identifiers
with `@key(issuer, external_id)` and map aliases to one entity. Look up exact
IDs before creating it. Use names and [search](search.md) to propose matches.
Keep uncertain candidates separate until evidence settles them.

### 2. Kinds are types; roles are edges

An `Organization` can be both a buyer and a supplier. Represent each role
through its relationship to a transaction. Give a relationship its own node
when other facts must refer to it, such as a dispute about an assignment.

### 3. Put a fact on what determines it

The forecast belongs on the deal, the billed total on the invoice. If one
invoice covers several deals, put each allocation on the invoice–deal edge.
A shared customer cannot establish which deals an invoice covers.

### 4. Keep independent questions on independent axes

A deal can be won and disputed. Store stage and dispute separately. Distinguish
when a fact held, when someone observed it and when the graph recorded it.

A `Date` needs a whole day. For partial dates use `year: I32`, `month: I32?`
and `day: I32?`. Store `2025-02` as `(2025, 2, null)` and derive precision
from the parts. Beyond numeric ranges, validate at intake that a day has a
month and the date exists.

### 5. Make provenance structural

If readers must defend an answer, link each assertion to its subject, author
and exact passage in a source revision. Key a report by its source occurrence.
A retry keeps that identity. A second witness to the same event adds evidence.

### 6. Layer derived knowledge over raw sources

Keep source revisions addressable. Link extracted assertions to their inputs
and extractor version. Record which assertions supported a decision so a
correction can flag affected decisions without rewriting what reviewers saw.

### 7. Store what was observed or decided; compute the rest

Sum invoices by currency at read time. Preserve an approved total with its
inputs and approval date if a later correction must leave it reproducible.

### 8. Use narrow types and close vocabularies

Use integer cents for USD and EUR, with currency explicit. Close an enum when
writers can classify the cases reliably. Inspect records grouped under `other`
before adding a value. High frequency alone tells you little about their meaning.

### 9. Enforce meaning, and keep the rules in the graph

- **Structure.** Use [constraints](schema.md#decorators-quick-reference) for
  keys, uniqueness and cardinality. `@range` and `@check` apply only to nodes.
  Write a source and its required links atomically. Audit pre-existing rows
  from the source side because untouched rows can lack a required link.
- **Domain rules.** A `GraphPolicy` node can document a rule, its owner and
  a query returning violations. Storing a rule does not enforce it. Check
  aggregate limits on the proposed result. Two branches can each respect a
  spending cap and exceed it together.
- **Access.** [Cedar](server-policy.md#declare-and-test-policy) grants actions
  by graph and branch class. A stored mutation needs `invoke_query` and
  `change`. The latter also permits ad hoc mutations and loads. For sensitive
  data, check read and export grants, both ends of forks and merges, and
  existing copies. Protection alone offers no privacy. Use separate graphs
  with distinct grants when readers need different access to individual facts.
- **Approval.** `branch merge --as-commit` is voluntary. The same `branch_merge`
  grant permits a direct merge. For mandatory review, restrict all ways to
  change the destination, including `change`, `branch_merge` and `commit_publish`.
  Have a trusted service run the accepted checks on the proposed `--snapshot`
  and publish only that commit. If the target moves, propose and check again.

### 10. Compose around a shared core, from general primitives

Sales, billing and support share one organization registry. Each module owns
its records and attaches them to that core. Here each record has one fixed
counterparty. The registry supplies the same stable slug to all three writers.

```pg
node Organization { slug: String @key }

node Deal @instruction("One opportunity per sales ID, even across meetings.") {
    slug: String @key
    stage: enum(prospecting, pilot, won, lost, other)
    currency: enum(USD, EUR)
    amount_cents: I64 @description("Forecast in cents")
    @range(amount_cents, 0..)
}
edge DealWith: Deal -> Organization @card(1..1) { @key(@src, @dst) }

node Invoice {
    slug: String @key
    issued_on: Date
    currency: enum(USD, EUR)
    amount_cents: I64
    @range(amount_cents, 0..)
}
edge BilledTo: Invoice -> Organization @card(1..1) { @key(@src, @dst) }

node SupportProfile {
    slug: String @key
    sla: enum(standard, priority)
}
edge ProfileOf: SupportProfile -> Organization @card(1..1) { @key(@src, @dst) }
```

`@card(1..1)` requires one outgoing link per record. The
[edge key](schema.md#edge-constraints-go-inside-a-body-block) gives identical
links the same ID across branches. Generated IDs can make a pair count twice
on merge. Two different customers for the same deal must still conflict.

- For repeated events between the same endpoints, include a stable event ID
  in the key. Strict `insert` rejects duplicates. Keyed `upsert` edits supplied
  fields. Check source revisions before replay and protect edits based on a
  read with [`--if-commit`](changes.md#read-and-write-positions).
- For a mutable assignment, changing an endpoint changes the pair key.
  With exactly one link required, deleting first violates the minimum and
  inserting first violates the maximum. For reassignment, writers can agree on
  a stable JSONL `id` such as `customer:d1` on an unkeyed edge and send the
  full row to [`load --mode replace`](data.md#--mode-semantics). Give revisions
  their own identities if history matters.

Node type names share one namespace. Edges require concrete endpoint types.
[Interfaces](schema.md#interfaces) share properties only. Keep key conventions,
units and edge directions predictable across similar records.

### 11. Optimize for retrieval: recall and precision

Traverse known links, then filter or rank. Check both missed and irrelevant
results. To find missing links, start at the records a traversal would omit.

```gq
query deals_without_customer() {
    match {
        $d:Deal
        not { $d dealWith $org }
    }
    return { $d.slug }
}
```

### 12. Let independence decide granularity

[Merge](data.md#merge-conflicts) compares whole entities. Concurrent edits to
different fields on one node can conflict. Split independently owned facts
when avoiding those conflicts justifies the extra joins and validation.

### 13. Write the schema for a reader without context

Use `@description` for meaning and units, `@instruction` for choices a writer
could reasonably get wrong. Check both against enforced rules. Give a new
writer two examples and ask them to classify a third without coaching.

### 14. Keep meanings stable over time

Rename with `@rename_from` to preserve identity. Give booked revenue a new
field if the old one means forecast. Model required history explicitly.
Backfills can share a commit time. A `--snapshot` read uses today's schema
and refuses properties added, renamed, dropped or recreated after that commit.

For a new required field, add it as nullable, backfill, then promote it.
Run [`schema plan` and `schema apply`](schema.md#evolution-schema-planapply)
for each step on a populated, disposable graph's `main`. Rerun old and new
reads. A supported plan can still fail on live nulls. Changing an existing
key or relaxing `T` to `T?` requires a rebuild.

### 15. Measure convergence

Give independent writers across models the same inputs and frozen starting
state on separate disposable graphs. Hide peers' work and expected answers.
Report three results separately.

1. **Accuracy.** Run fixed queries and have blind readers answer from each
   output and a verified reference graph. Score against independently defined
   answers and evidence. Report completed and correct tasks over all attempts.
2. **Agreement.** Per task, compare every pair of completed graphs under
   declared equivalences that preserve identity and witness counts. Report
   agreeing pairs over eligible pairs. Zero pairs means unmeasured. If two
   writers finish only the same one of ten tasks, they can agree on 1/1
   pair with just 2/20 attempts completed.
3. **Merge.** Replay each pair of writes on sibling branches. Reset to the
   original base for each merge order. Expect one fact for a duplicate, two
   witnesses for corroboration and a visible dispute or refusal for conflict.

## Auditing and evaluating a schema

Freeze required answers, allowed changes, permissions, equivalences and
budgets before comparing candidates. Freeze each candidate's queries and
adapters before revealing held-out cases. Run destructive tests in isolation.

| Dimension | Test | What to verify |
|---|---|---|
| Fidelity | E01 Answers | Recover answers and evidence from messy records. Distinguish false, unknown, absent, disputed and inaccessible where required. |
| | E02 Distinctions | Change one fact, such as custody versus ownership. The affected answer must change. |
| Integrity | E03 Boundaries | Check permissions by role. Try valid and invalid writes through every path, including direct mutations and loads. Record what rejects each violation. |
| | E04 Transitions | Transfer, delete and merge concurrent edits. Check aggregate limits and verify refusals leave the target unchanged. |
| Consistency | E05 Writers | [Measure convergence](#15-measure-convergence) across agents and models, including failed attempts. |
| | E06 Replay | Paraphrase, retry, reorder independent inputs and vary legal batches. Preserve answers and witnesses. Splitting a required write tests E03. |
| Composability | E07 Relations | Repeat and nest relationships. Can you correct a correction? Check valid combinations and forbidden ones. |
| | E08 Modules | Test modules alone, in both orders and with a third. Preserve prior answers, grants and IDs. Verify a new join, such as won deals with priority support. |
| Evolvability | E09 Extensions | Reveal one new requirement at a time. Plan, apply and read back each change. Count backfills and rebuilds. |
| | E10 History | Reconstruct earlier answers after corrections, replays and migrations. Verify required snapshot reads. |
| Economy | E11 Removal | Remove one element or instruction and rerun positive and negative cases. What breaks or becomes harder? |
| | E12 Cost | Compare against a simple working baseline. Count schema, query and adapter complexity, tokens, retries, migrations and human review. |

Reject candidates that fail a hard requirement. Mark untested requirements
unverified. Among designs that pass within budget, prefer the simplest and
state what it trades away.

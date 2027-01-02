---
rfc: "2027-01-02-full-text-analyzer-profiles"
title: "Full-text analyzer profiles in the schema"
track: maintainer
status: draft
implementation: not-started
authors:
  - Codex
created: 2027-01-02
updated: 2027-01-02
discussion: https://github.com/ModernRelay/omnigraph/pull/1879
supersedes: []
superseded_by: []
blocked_on:
  - "Settle the default analysis, membership, scoring and refusal rules in Lexical search across index and dependency changes (#1870)."
  - "Measure and publish admissible term sizes and work limits for each profile that retains long runs."
  - "Prove identical terms on both sides of a search across trained, untrained, reopened and partially covered indexes for each offered profile."
  - "Demonstrate atomic replacement on populated graphs, historical reads and refusal by older readers."
---

# RFC: Full-text analyzer profiles in the schema

## Summary

Let a schema author choose how a searchable node property turns text
into terms. Its default full-text binding pairs one immutable analyzer
profile with a ranking capability. The profile applies to both stored
values and query text. Existing schemas keep their English analysis.
Changing the default is an explicit schema migration. Adding another
index preserves the meaning of existing calls.

[Lexical search across index and dependency changes][lexical]
defines what every implementation must preserve with today's single
analyzer. It can stand alone. This proposal adds a choice of analyzers
and the ability to disable ranking on a field. Query syntax, edit
distance, the BM25 formula and the rules for selecting rows stay fixed.

[Contract](../dev/contract.md#citing) keeps E1, E5, E7, `read:1`, `read:3`,
`read:11`, `schema:1` and `schema:2`. On acceptance, extend `schema:3` to
admit explicit profile changes and `read:4` to require the selected
profile and ranking capability. The wider language decision in `D25`
stays open.

## Motivation

An agent looking up an author may want `Andre` to match `André`. In
prose it may want `running` to match `run`. When looking up the title
of a book it may need the word `not`. The same graph can need all three
behaviors.

Today's English analyzer keeps `not` and stems `only` to `onli`. The
proposed `english_v1` removes both. Switching between the two English
profiles can change which books a reader finds.

Both English profiles stem before folding accents. They produce `andr`
for `Andre` and `andre` for `André`. Only `standard_folded_v1` gives
`andre` for both. Asking whether the index folds accents gives the
wrong prediction. A field needs a name for the whole ordered operation.

## User and operational behavior

Consider a library with three kinds of text.

```pg
node Doc {
  slug: String @key
  title: String @index(kind: full_text, analyzer: standard_v1)
  author: String @index(kind: full_text, analyzer: standard_folded_v1, scorer: none)
  body: String @index(kind: full_text, analyzer: english_v1)
}
```

A search for `running` matches `run` in `body` and misses it in `title`.
An exact term search for `Andre` matches `André` in `author`. Filtering
by `author` is allowed. Using `bm25` on it is a type error, including
in a projection or an arm of `rrf`. Give this refusal its own stable
[diagnostic code](../../crates/omnigraph-compiler/src/query/codes.rs)
when implementing the form. Name the field and explain that it allows
matching only. Keep `T27` for a field lacking a full-text index.
The key on `slug` retains both its identity rules and its existing text
search behavior.

Keep the existing [single-property declaration](../user/search/index.md#full-text-search).
The new form annotates a free-text `String` declared directly on a node,
required or nullable. Inside the parentheses write a comma-separated
list of `identifier: identifier` pairs. Options can appear in any order,
each at most once. Quotes and trailing commas are invalid.

| Option | Values | When omitted |
|---|---|---|
| `kind` | `full_text` | Required in the new form |
| `analyzer` | One of the four profiles below | `english_unnormalized_v1` |
| `scorer` | `bm25` or `none` | `bm25` |

An existing single-property `@index` or `@key` supplies the default
binding. On a key the new form configures that binding and leaves key
comparison unchanged. Use `@index(kind: full_text, scorer: none)` to
keep today's terms without ranking. Composite constraints alone confer
no search capability.

The colon distinguishes options from fields. `@index(fulltext)`,
`@index(full_text)` and `@index(kind)` remain body constraints on the
named fields, even immediately after `title: String`. Likewise
`@index(fulltext, analyzer)` names two fields. No field name becomes a
keyword. Never mix positional arguments and named options.

This proposal admits only the default full-text binding on each property.
Reject two explicit declarations on the same field. An
explicit declaration on `title` also conflicts with bare `@index` on
that field or `@index(title)` in the body. Reject unknown options and
values. Before interface expansion, reject the new form on an interface
and on a node property also declared by an implemented interface. This
leaves old schemas and their inheritance rules intact.

## Design

### Keep existing calls stable as indexes are added

A future schema can repeat `@index` on a property to add an index for
[equality or substring searches](https://github.com/ModernRelay/omnigraph/issues/1259)
or a named full-text binding. Both additions leave the original
declaration and its callers intact, including an implicit default
from `@key`.

An unqualified call selects the property's default full-text binding.
Only an explicit selection can use a named alternative. Refuse a missing
selection even if just one other binding exists. A ranked call cannot
borrow ranking from another binding. Changing or removing the default
needs an explicit migration. No other binding is promoted.

Resolve the binding before choosing a physical index. Several physical
indexes may implement the same binding. The planner may choose among
proven equivalents. Neither declaration order nor index coverage can
select the analyzer.

For the `title` above containing `running fox`, hold the data fixed.

| Change to the same property | `search($d.title, "run")` | Explicitly select a future `prose` binding |
|---|---|---|
| Start with `standard_v1` as the default | Miss | Unavailable |
| Add an index for equality | Miss | Unavailable |
| Add `prose` with `english_v1` | Miss | Match |
| Reorder declarations or rebuild compatible indexes | Miss | Match |
| Remove `prose` | Miss | Unavailable |

This proposal adds no binding names, query selectors or other index
kinds. A future reader must recognize the form defined here as the
default in any position, without rewriting it. Gate additional
declarations with a new required schema feature. Queries need never
refer to a physical index name.

### Fix the ordered terms

Use Unicode 17.0 for classification, lowercasing and normalization.
Where specified, normalize the whole input to NFC before splitting.
Split into maximal runs of characters for which Rust's `is_alphanumeric`
is true. Apply the byte test before lowercasing each scalar of a
surviving run.

| Profile | Before splitting | Run filter | After lowercasing |
|---|---|---|---|
| `english_unnormalized_v1` | Original text | Keep fewer than 40 UTF-8 bytes | English stem, existing English stop list, ASCII folding |
| `standard_v1` | NFC | Keep all | No further changes |
| `standard_folded_v1` | NFC | Keep all | ASCII folding |
| `english_v1` | NFC | Keep all | English stem, explicit English stop list, ASCII folding |

Use the English stemmer and ASCII folding of the [existing pipeline](https://github.com/ModernRelay/omnigraph/blob/fbf685db2562c5ce1ad837b61ef3d56e76774235/crates/omnigraph-core/src/fts_compat.rs#L20-L28)
where specified. Only `english_v1` uses the
[explicit stop list](#stop-list-for-the-new-english-profile).
Freeze the classification, normalization, lowercase and folding tables,
stemmer and exact stop lists with their profile.
Preserve term boundaries, order and repeats. A changed sequence for
even one input needs a new name. Never reuse a retired name.

Apply the selected binding's profile to `search`, `match_text`, `fuzzy`
and `bm25`. A query cannot override the profile. Apply the
[lexical rules][lexical] to its output, including repeated query terms
and the exclusion of empty documents from the scoring corpus. Never
pool terms or statistics across bindings. `none` only removes the
capability to rank. It has no effect on terms or membership.

### Resolve once from the accepted schema

Keep the declaration as a typed part of the stable property in the
[accepted schema](../../crates/omnigraph-compiler/src/catalog/schema_ir.rs).
Do not duplicate it in opaque annotations. Resolve the profile and
ranking capability in one place.
Planning, execution, index construction and maintenance consume that
result. A supported rename keeps it. Drop and re-add starts a new
identity. [Replay](../../crates/omnigraph-planner/src/validate/replay.rs)
must check both the current catalog and the binding at the requested
commit before using a plan. Reject a stale plan. Adding another index
can require recompilation even when the query text needs no edits.
Advance the plan semantics version if its encoded meaning changes.

Derive a required [schema feature](../adr/0040-system-column-namespace.md)
from the new form, even if analyzer and scorer take their defaults. Reject
unknown profiles, unsupported features and inconsistent metadata on
open. Include the explicit declaration with resolved options in the
[logical schema shape](../../crates/omnigraph-compiler/src/catalog/schema_ir.rs).
Spelling out the default changes the schema fingerprint. Reordering
options or omitting a defaulted option within that form leaves it
unchanged. Old schemas retain their existing bytes and fingerprints.

### Prove the physical implementation

Extend [ADR 0043](../adr/0043-full-text-index-compatibility.md) to check
each selected segment against the expected profile. Bind proof to the
actual segment, its parameters and files. A tokenizer name alone cannot
prove term equality. Two analyzers that produce different terms need
separate postings when both are indexed. They can share the stored text.
Verify ranking separately. A scorer-only change can reuse compatible
postings.

The pinned Lance 15 [match path](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/scanner/fts.rs#L2051-L2068)
and [segment loader](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/index/scalar/inverted.rs#L1075-L1092)
select the [first eligible index](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/index/lifecycle.rs#L1144-L1171)
by column, full-text capability and document granularity. Those criteria
cannot distinguish two analyzers on the same rows.

[Lance added explicit selection](https://github.com/lance-format/lance/pull/11745).
Before admitting a second analysis, resolve the accepted binding once
against the pinned dataset. Pass the same index name to
[`Scanner::with_fts_index_name`](https://github.com/lance-format/lance/blob/7895e1d40bac845bd0d3375aeed7bd0d2925f254/rust/lance/src/dataset/scanner/fts_selection.rs#L28-L64)
and [`load_segments_with_index_name`](https://github.com/lance-format/lance/blob/7895e1d40bac845bd0d3375aeed7bd0d2925f254/rust/lance/src/index/scalar/inverted/selection.rs#L130-L162),
even for the default. Use those segments for proof, coverage and
[live BM25 statistics](../../crates/omnigraph/src/engine/live_statistics.rs).
Recheck the selected profile on uncovered rows. A name locates the
index. The segment proof establishes compatibility.

Lance owns the inverted index. Its [tokenizer parameters](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-index/src/scalar/inverted/tokenizer.rs#L1111-L1192)
alone cannot normalize the input before splitting in the tested build.
The [earlier prototype](https://github.com/ModernRelay/omnigraph/blob/b0587e6c084989e2cafa81f9b136fd493c51d2d6/crates/omnigraph-core/src/fts_analysis.rs#L84-L187)
normalized outside the tokenizer. A wrapper on query input leaves
postings built from original strings inconsistent. Check the Unicode
tables too. For the Rust splitter and lowercasing, verify
`std::char::UNICODE_VERSION` or prove the mappings identical over all
scalars. Pin the NFC tables separately. Qualify the writer, reopened
reader, uncovered rows and fuzzy evaluation together. Until then
refuse to admit a profile that needs the missing operation.

Keep the [search refusals](../adr/0047-search-plan-truth.md). A table
with fragments needs a segment. A certified declaration with no postings
can serve uncovered rows. Missing proof requires a rebuild. Never retry
under another analyzer or manufacture a result from partial coverage.

### Bound the work of retaining long runs

The 40-byte filter is part of the original English analysis. Keep it
unchanged. For the other profiles, retaining every run means an operation
must either process a term whole or refuse. Before accepting each
profile, publish a fixed maximum in UTF-8 bytes for a run and its
intermediate and final forms. Size it against the smallest supported
writer, reader and index limit. Measure expansion during normalization,
lowercasing and ASCII folding. Test the boundary on both
sides with ASCII and multibyte input. The admissible size is part of
the profile and cannot depend on the chosen plan.

| Operation | Where to enforce the bound |
|---|---|
| Write, load or merge | Check new or changed values under the destination binding before publication. |
| Schema apply | When introducing or changing analysis, check every live non-null value on the pinned snapshot. Recheck on retry. Sampling cannot establish eligibility. |
| Index build, rebuild or optimization | Check the input and certify the resulting segments before publishing them. |
| Read | Validate arguments in [lexical check order][lexical], even on empty input. Enforce the same bound when analyzing stored values, including uncovered rows. |

Separate that fixed bound from the operation's work and memory budgets.
Stream the checks with bounded scratch space, including for a sequence
of combining marks before the first term boundary. For [fuzzy matching](../../crates/omnigraph-core/src/fts_fuzzy.rs),
256 distinct query terms still allow one very long pair. Comparing two
runs of `n` and `m` scalars can visit `n × m` cells. Bound the work and
scratch space before each comparison using checked arithmetic or an
equivalent bounded algorithm. Charge cumulative work to the operation.
Return the existing [resource limit error](../../crates/omnigraph-core/src/error.rs)
with the resource, limit and actual demand. Never truncate a term, skip
a row, publish partial changes or report an incomplete search as success.

## Invariants

Keep [one publication, one snapshot and stable identity](../dev/invariants.md).
Index coverage changes cost alone. Supply no second copy of a property's
text and no queue of work already derivable from the manifest. A
content write validates values without rebuilding postings inline.

## Compatibility and reversibility

### Plan the declaration change

Compare the accepted and proposed bindings by stable type and property
identity. Today's [check for newly indexed columns](../../crates/omnigraph/src/db/omnigraph/schema_apply.rs)
compares column names, so it misses a change of analyzer on one column.
Show the old and new profile, scorer and required features. Report
which fields need validation and which indexes need replacement.

The table applies to a property that stays. Keep any `@key` throughout.
Bare means a property `@index`. Explicit means the form with `kind`.
Both carry the same index constraint.

| From | To | Schema plan |
|---|---|---|
| No binding | Explicit | Add the index and its binding. |
| Key alone | Key plus explicit | Add the index and configure the key's existing default binding. |
| Bare | Explicit | Keep the constraint and record the explicit binding. |
| Explicit | Explicit | Change only the options that differ after resolving defaults. |
| Explicit | Bare | Keep the constraint and restore the original English analysis and BM25. |
| Bare or explicit | No index, even if the key remains | Refuse constraint removal. |

Keep the [existing rules](../../crates/omnigraph-compiler/src/catalog/schema_plan.rs)
for body constraints and declaration provenance. For example, a body
`@index(title)` can become a property index, but moving a property
index back into the body removes a property constraint and is refused.

Emit a migration step even when only the form changes. An unclassified
change to the accepted schema with no steps is refused today. Derive the
feature from all explicit declarations in the proposed schema. A change
of form or scorer alone can reuse certified postings and the table pin.
Changing analysis requires replacement even if the current data happens
to give equal terms.

### Apply and build

Keep the [existing branch rule](../user/schema/index.md#schema-changes).
[Cluster deployment](../dev/control-plane.md) checks proposed stored
queries against the proposed schema. Remove or update affected ranked
calls in the same deployment that disables ranking. Recheck the bundle
against the achieved schema before serving.

Validate the data against one accepted head. A populated field can
require a full read before apply. For new or changed analysis, stage a
certified untrained segment on a detached table version. A replacement
must also retire every old segment for that binding in that version.
Today's [declaration operation](../../crates/omnigraph/src/table_store.rs)
supplies an empty removal list. Adding a new segment alone would leave
both analyses selectable.

Require exact evaluation of uncovered rows or refuse the migration.
Leave stored strings, property identities and unrelated indexes intact.
Publish the schema and all changed pins in one graph commit. Replan
from a fresh snapshot on a stale head. A crash exposes either complete
state.

Reads can cost a full scan until postings are built. An untrained
declaration can appear as `missing` in [index status](../user/operations/index-status.md).
Use the accepted binding for `index build`, `optimize` and
[explicit rebuild](../user/operations/upgrade.md#full-text-index-upgrade).
Verify the resulting artifacts before publication. Retain old segments
and evidence while any retained snapshot needs them.

### Read history

Check today's declaration and `read:3` first. For both fresh and replayed
calls resolve the historical binding by stable identity from the schema
accepted at the requested commit. Use it for arguments, scans, segment
selection and corpus statistics. Refuse an unavailable schema. A future
named binding must exist under the same identity there. Refuse a missing
or reused name.

A ranked call needs ranking at both commits. Suppose only `scorer: none`
changes to `bm25` and the table version stays fixed. A ranked plan
captured afterward must refuse at the earlier commit even if the current
catalog fingerprint, dataset pin and segment proofs all match the plan.
An unranked call can still use the historical binding.

For an unqualified call before the property's first full-text declaration,
preserve the two GQ 2 outcomes. With fragments and no segment, refuse
with `FullTextIndexRequired`. With neither fragments nor a segment,
validate the arguments under `english_unnormalized_v1` and return no
matches for valid input, including for ranking. This exception supplies
no analyzer for historical rows. A later declaration must never change
argument validation in that empty case. A segment without a corresponding
declaration cannot supply a historical binding.

A [branch start](../user/branching/index.md) still requires the entire
snapshot to be compatible with the current schema. Refuse a start that
would reinterpret a historical profile.

### Reverse

Restore the prior analyzer and scorer through a new schema change. For
a field that previously had only `@key` use `@key @index`. This restores
its original search behavior while preserving the added constraint.
Once the last explicit form becomes bare, the new head no longer
requires the feature.
Retained snapshots keep their own requirements. Upgrade readers and
writers before adoption. Keep a tested backup from before adoption and
account for later writes before a binary downgrade.

## Alternatives

- **Keep one English profile.** Cheapest to maintain, but cannot provide
  unstemmed words and accent-insensitive names on different fields.
- **Add `@analyzed`.** The [original proposal](https://github.com/ModernRelay/omnigraph/pull/606)
  and [its successor](https://github.com/ModernRelay/omnigraph/pull/792)
  separated analysis from index intent. GQ 2 already accepts `@analyzed`
  as metadata. Giving it search semantics could enable search in an
  existing schema without the author's intent.
- **Take the entire GQ 3 change.** The [language RFC](https://github.com/ModernRelay/omnigraph/pull/1302)
  moved the choice onto `@index`. Its [implementation](https://github.com/ModernRelay/omnigraph/pull/1316)
  couples field selection to a different English default, the bare
  `@index(fulltext)` reading and a distinct-query-term `bm25_v1`. Each
  can change an existing answer independently.
- **Identify every index by property and kind.** This pair suffices
  today but cannot distinguish two full-text bindings on one property.
  One default preserves existing calls while deferring the syntax and
  storage cost of named alternatives.
- **Expose a list of filters or per-query overrides.** This would allow
  more combinations. Every combination needs a stable definition and
  compatible postings. The measured cases need only these fixed profiles.
  New profiles pay that cost once each.

## Evidence and tests

A local term probe used Rust 1.97.1, `lance-tokenizer` 15.0.0, `frostem`
1.20260821.3, `stop-words` 0.10.0 and `unicode-normalization` 0.1.25.
For each profile, run the steps above on the [recorded inputs](https://github.com/ModernRelay/omnigraph/blob/fbf685db2562c5ce1ad837b61ef3d56e76774235/crates/omnigraph-core/fixtures/fts_analyzer_terms.json)
and compare whole ordered arrays with the recorded answers. Separately
repeat the [earlier probes](https://github.com/ModernRelay/omnigraph/blob/b0587e6c084989e2cafa81f9b136fd493c51d2d6/crates/omnigraph-core/fts/probe_corpus.txt)
with and without the proposed normalization step.

| Profile | Different from GQ 2 on 136 examples | Changed by omitting NFC on 97 probes |
|---|---:|---:|
| `english_unnormalized_v1` | 0 | 0 |
| `standard_v1` | 102 | 8 |
| `standard_folded_v1` | 63 | 4 |
| `english_v1` | 39 | 5 |

For `e`, U+0301 and `cole` the original splitter emits `e` and `cole`.
The three NFC profiles emit `école`, `ecole` and `ecole` respectively.
These counts describe the pinned examples. They establish neither
prevalence in user data nor end-to-end index compatibility.

Two further probes distinguish the rules. For `fox`, U+0558 and `pear`
in [the added fixture](https://github.com/ModernRelay/omnigraph/pull/1871),
all four profiles emitted two terms with Rust 1.97.1 and one with
Rust 1.100.0. The standard library's Unicode tables advanced from 17.0
to 18.0 while NFC stayed on 17.0. For 257 distinct 40-byte runs, the
original profile kept zero terms and each proposed alternative kept
257. Under the [lexical rules][lexical] the latter exceed the fuzzy
argument limit even on an empty table.

A grammar probe compared the complete rule names and byte spans of
606 schemas (290 distinct) from tracked `.pg` files and GQT schema
sections at [the baseline](https://github.com/ModernRelay/omnigraph/commit/fbf685db2562c5ce1ad837b61ef3d56e76774235).
All were unchanged with the named-option rule. Omnigraph 0.18.1 bound
`@index(fulltext)` to `fulltext` and refused a search on the preceding
`title`. With `title: String @analyzed` alone it accepted a projection
but rejected `search` with `T27`. These checks cover the grammar and
existing behavior only.

An isolated model tried all 24 orders of four declarations on `title`
using the default and `prose` bindings, an equality index and a
substring index.
Choosing the first full-text declaration changed the result for `run`
in 12 orders. Resolving the default preserved it in all 24. Ranking
also exposes a wrong choice. On `running fox`, `the`, `!!!` and `pear`,
`standard_v1` counts three nonempty documents and `english_v1` counts
two. The reference BM25 scores for `fox` are 0.81427 and 0.60997.
These are reference calculations on measured terms.

Separately, an ASCII probe built two named inverted indexes on one
column with stemming, stop words and folding disabled on one and
enabled on the other. On Lance 16.0.0-rc.4, 17.0.0-beta.8 and
17.0.0-beta.9, all 320 named searches per build matched the row IDs
and projected score bits of single-index controls. The probe varied
creation order, coverage, filters, deletion, rebuild and snapshot.
Without a name, rebuilding just the unstemmed index changed the matches
for `run` from one to three with no data change.

The controls share Lance's [stored corpus statistics](https://github.com/lance-format/lance/blob/7895e1d40bac845bd0d3375aeed7bd0d2925f254/rust/lance/src/dataset/scanner/fts.rs#L2245-L2249).
After deleting `pear`, 36 of 40 searches per build differed from the
live BM25 formula. Surviving rows kept their scores from before the
delete. Rebuilding restored agreement. This checks native selection
and shows why Omnigraph still needs the live corpus correction.
It does not qualify the proposed Unicode profiles or the engine upgrade.

Before enabling any profile, extend the existing test owners.

| Owner | Required result |
|---|---|
| [Parser](../../crates/omnigraph-compiler/src/schema/parser_tests.rs) and [schema plan](../../crates/omnigraph-compiler/src/catalog/schema_plan.rs) | Preserve old parses and fingerprints. Round-trip options. Reject conflicts in either interface order. Check every transition, including spelling out defaults and removing the last explicit form. |
| [Stored queries](../../crates/omnigraph-server/tests/integration/stored_queries.rs) | Reject calls that rank a match-only field in a proposed deployment and at server activation. |
| [Term fixtures](../../crates/omnigraph-core/src/fts_fuzzy.rs) | Exact arrays for both inputs, including repeats, stop words, decomposed accents, 39 and 40 bytes, long runs and changes to Unicode tables. |
| [Search](../../crates/omnigraph/tests/search.rs) and [GQT](../../crates/omnigraph-gqt/cases/issue_749_index_state_changes_text_matches.gqt) | Identical membership, scores, order and refusals at equal snapshots across eligible paths. Include zero, partial and full coverage, deletes, reopen and rebuild. |
| [Schema apply](../../crates/omnigraph/tests/schema_apply.rs) | Exercise mixed profiles, rename, drop and re-add, older readers, rollback and failure on both sides of publication. Refuse oversized values on both write and migration. No mixed result. |
| [Plan replay](../../crates/omnigraph/tests/integration/engine_v2_plan_replay.rs) | Compare fresh and replayed reads at empty and populated commits before indexing. Refuse historical ranking after a scorer-only change with the same table pin. |

Before enabling a second binding, run the [same-property example](#keep-existing-calls-stable-as-indexes-are-added)
against the engine. Recompile the original stored queries unchanged.
Check matches, scores and refusals after adding, reordering, rebuilding
and dropping alternatives. Include a match-only default, a missing named
binding at a past commit and a dropped name reused for a new binding.

### Stop list for the new English profile

Use these 198 space-separated words and the English stem of each word.
Stem each entry once as written, including any apostrophe, with
`frostem` 1.20260821.3. Take the union. This gives the same 219 entries
as the [earlier proposal](https://github.com/ModernRelay/omnigraph/blob/b0587e6c084989e2cafa81f9b136fd493c51d2d6/crates/omnigraph-compiler/src/schema/analysis.rs#L124-L344).
After stemming a document or query term, discard it on exact membership
in this set.

```text
a about above after again against ain all am an and any are aren aren't
as at be because been before being below between both but by can couldn
couldn't d did didn didn't do does doesn doesn't doing don don't down
during each few for from further had hadn hadn't has hasn hasn't have
haven haven't having he he'd he'll he's her here hers herself him
himself his how i i'd i'll i'm i've if in into is isn isn't it it'd
it'll it's its itself just ll m ma me mightn mightn't more most mustn
mustn't my myself needn needn't no nor not now o of off on once only or
other our ours ourselves out over own re s same shan shan't she she'd
she'll she's should should've shouldn shouldn't so some such t than
that that'll the their theirs them themselves then there these they
they'd they'll they're they've this those through to too under until up
ve very was wasn wasn't we we'd we'll we're we've were weren weren't
what when where which while who whom why will with won won't wouldn
wouldn't y you you'd you'll you're you've your yours yourself
yourselves
```

## Rollout

1. Establish the [lexical contract][lexical] and independent checks
   first. Prove membership even for a common term whose native score
   rounds to zero. No field gains new syntax in that step.
2. Qualify each proposed profile against the same checks and demonstrate
   the migration and reader gates above. Reject unsupported choices.
3. Enable the schema form only after those gates pass. Update the
   contract, schema and search guides, operator procedure, exported skill
   and release notes with the implementation. Upgrading alone changes
   no existing field.

## Unresolved questions

What term sizes can every supported execution path handle within the
work and memory budgets? Publish measured limits before accepting a
profile that retains long runs.

How should a caller name another binding? Decide the schema and query
syntax together when two analyses can be served on one property. The
default and the meaning of existing calls are fixed here.

## Decision log

- 2027-01-02. Separated opt-in field profiles from the lexical contract.
  Kept the original English default and required a named option after
  reproducing the existing body constraint.
- 2027-01-02. Made `kind` explicit and limited uniqueness to the default.
  Verified explicit index selection in isolation. Deferred named
  alternatives until the engine can prove their compatibility.

[lexical]: https://github.com/ModernRelay/omnigraph/pull/1870

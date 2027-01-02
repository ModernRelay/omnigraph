---
rfc: "2027-01-01-lexical-search"
title: "Lexical search across index and dependency changes"
track: maintainer
status: draft
implementation: not-started
authors:
  - Codex
created: 2027-01-01
updated: 2027-01-02
discussion: https://github.com/ModernRelay/omnigraph/pull/1870
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Lexical search across index and dependency changes

## Summary

The accepted schema determines the analyzer for each lexical call.
Existing declarations keep the GQ 2 English analyzer. Apply the same
rules to the query and to stored text at the selected snapshot, including
rows outside the index. Analyzed terms determine which rows match. BM25
ranks those rows. A rounding error that drops a match is a defect.

Adopt one rule for upgrades. A dependency may replace the implementation
when it preserves that definition. Review corrections to released answers
explicitly. A different definition of matching or scoring needs its own
decision. Rebuilding postings alone cannot authorize it.

This draft keeps E1, E5, E7, `read:1`, `read:3`, `read:11` and `schema:1`
of [the contract](../dev/contract.md#citing). Acceptance changes `read:4`
to cover membership by analyzed terms, positive scores, refusal order
and selection at a group limit. Update the contract then. Record any
remaining [common-term miss](#can-a-common-term-disappear) and early
prefilter reads as gaps. Include limited groups in `G14` until fixed.
The wider language decision in `D25` stays open.

## Motivation

An agent [retrieves](../dev/workload.md#what-an-agent-does) a few matching
entities, follows their edges and returns later to check the evidence.
Writes between reads can leave some rows outside the index. The same
question at the same commit must survive a change in index coverage.

Consider three documents, `fox jumps`, `olive` and a third word. Only the
first document matches `fox`. In a local experiment, the third word changed
the score of the first document across two builds.

| Third word | Lance 15.0.0 | Lance 17.0.0-beta.8 |
|---|---:|---:|
| `école` with U+00E9 | 0.8142733 | 0.8142733 |
| `e` followed by U+0301 and `cole` | 0.9066488 | 0.8142733 |

The released splitter emits two terms for the second spelling, `e` and
`cole`. The candidate emits one, `ecole`. The mean length changes from
five thirds to four thirds. A search for `cole` also loses a match. Each
build agreed with its own rebuilt index. Comparing an index with a scan
that uses the same new tokenizer would miss both changes.

## User and operational behavior

Each operation takes a searchable text field and non-null query text.
An edit budget is an unsigned 32-bit integer. GQ 2 supplies two edits
when the caller omits it. A caller can ask for membership without scoring.

| Operation | Result | GQ 2 spelling |
|---|---|---|
| Match | At least one query term occurs in the document | `search`, `match_text` |
| Match within an edit budget | At least one query term is within the budget of a document term | `fuzzy` |
| Rank | Matching documents in descending order of relevance, with the projected score when requested | `bm25` |

Term multiplicity matters. Take two documents, `a` with body `fox fox`
and `b` with body `olive`. The following results are from the release
engine before building postings, after building them and after rebuilding.

| Query text | First | Second |
|---|---|---|
| `fox olive` | a (0.8713850) | b (0.8025914) |
| `fox olive olive` | b (1.6051829) | a (0.8713850) |

Both queries match both documents. A caller taking one result sees a
different winner. Counting each distinct query term once would hide that
choice from the caller.

### Which check comes first?

Keep the refusals in [ADR 0047](../adr/0047-search-plan-truth.md) and
[ADR 0043](../adr/0043-full-text-index-compatibility.md). Derive the
[targets](../../crates/omnigraph-planner/src/optimizer.rs) from the
checked query, including `not` blocks and both arms of a fusion. Apply
each step to the whole query before starting the next.

1. Check declarations during type checking. Apply `read:3` to a
   historical read.
2. Check segment availability for those targets at the pinned snapshot.
3. Validate every call's arguments once, including nulls, edit budgets
   and the distinct term limit.
4. Verify the selected segments of each distinct target once. Reuse
   valid cached proof for the same artifacts.

Only then read candidates, including the far side of a traversal used
as a prefilter. An empty input or `limit 0` can save the data scan.
It cannot bypass these checks. A missing segment on a populated table
therefore precedes a term budget error, which precedes a missing
certificate. Report failures within a step in checked query order,
independently of which physical operator finishes first.

| Condition | Outcome |
|---|---|
| Field lacks a current full-text declaration | Reject the call during type checking. |
| Table version with no fragments and no segment | No matches after validating the query. |
| Certified declaration with no postings | Analyze the live rows. |
| Certified segments with partial coverage | Include uncovered live rows under the same analysis. |
| Table version with fragments but no segment for the declared field | Refuse with `FullTextIndexRequired`. |
| Selected segment lacks valid compatibility evidence | Refuse with `FullTextIndexRebuildRequired`. |
| Storage fails while reading evidence | Return the storage error. |

This costs a metadata check even for a target whose scan is omitted.
Ordinary reads check no certificates. The [planner](../../crates/omnigraph-planner/src/source.rs)
checks the fragment count. A filter that finds no rows cannot turn a
populated table into a table with no fragments. When a schema change
adds a full-text index, a certified untrained segment can serve a scan
even with zero postings. Its parameters must implement the field's
already determined analyzer.

## Design

### How a field gets its analyzer

Resolve the field through its accepted type and property identities.
In GQ 2 the [single-property declaration](../user/search/index.md#full-text-search)
(`@index` or `@key` on a node's free-text `String`) determines the
English analysis below. This rule also applies when opening an existing
schema. It needs no new syntax, stored field or rewrite. A query cannot
override it. The choice of scan, index or dependency cannot change it.

An analyzer version fixes the ordered terms for every input. Changing
that sequence for even one input requires a new version and an explicit
decision to adopt it. A supported rename preserves the binding. Dropping
and adding a field starts a new identity, even under the same name. For
historical reads, apply the schema check in `read:3` first. A retained
snapshot must never acquire different terms because the reader or
another branch changed.

### One sequence of terms

Use the same analysis for stored text and query text. Preserve order and
repeats. The current [audited generation](../../crates/omnigraph-core/src/fts_compat.rs)
implements these steps.

1. Take maximal runs of scalar values accepted by Rust's `is_alphanumeric`
   with Unicode 17.0 tables. Do no normalization before splitting.
2. Discard a run if it occupies 40 or more UTF-8 bytes.
3. Apply Unicode 17.0 lowercase mapping to each scalar, stem in English,
   remove English stop words, then fold to ASCII with the audited mapping.

Audit the splitter, Unicode tables, stemmer, stop list and folding table.
While the implementation uses the standard library, gate the generation
on `std::char::UNICODE_VERSION`. A compiler update can change terms with
an unchanged lockfile. To keep this generation on a different toolchain,
use the frozen tables or show identical classification and lowercase
mappings over every scalar. Exercise both documents and queries on the
writer, the reopened reader and the fuzzy predicate.

### Membership

A null document or an empty term sequence on either side gives no match.
For two nonempty sequences, one qualifying pair suffices. At zero
edits this is equality of analyzed terms. At a positive budget count
insertions, deletions and substitutions of Unicode scalar values, one
each. A swap of adjacent distinct characters costs two. Adding unrelated
vocabulary cannot remove a match.

For an exact match, at least one query term has positive frequency in the
document. Use that same condition for `search`, `match_text` and eligibility
for `bm25`. A rounded score of zero cannot disprove a match.

A fuzzy call can discard repeated query terms after analysis. Validate
its limit of 256 distinct terms once per call before reading candidates,
including on an empty traversal. The 257th distinct term gives the
existing `fuzzy_query_terms` resource error. A vocabulary expansion that
stops at a fixed number of neighbors cannot implement this relation.

### Scoring

The corpus contains one document for each live entity of the ranked
type whose field emits at least one term. Count a repeated traversal
destination once in the corpus. Apply graph and property filters to eligibility.
They leave corpus statistics unchanged. A deleted or replaced document
contributes nothing. A live document containing no query term still
contributes its length and one document.

Let `N` be the corpus size, `L` the mean document length, `len(d)` the
number of terms in document `d`, `tf(t,d)` the occurrences of term `t`
there and `df(t)` the number of documents containing it. For a matching
document use natural logarithms and the released BM25 weights. Count
terms exactly, even when the storage format can also encode an
approximate length for pruning.

```text
idf(t)    = ln(1 + (N - df(t) + 0.5) / (df(t) + 0.5))
norm(d)   = 1.2 × (0.25 + 0.75 × len(d) / L)
part(t,d) = idf(t) × (2.2 × tf(t,d)) / (tf(t,d) + norm(d))
score(d)  = sum of part(t,d) for every occurrence of t in the query
```

With no documents or no matching term there is no score to compute.
Look up each document frequency once if convenient. Retain each query
occurrence when scoring. Each matching document has a positive, finite
score. Each lexical arm in a fused ranking uses this corpus. A final
limit cannot cap the BM25 input to a filter, traversal, aggregate,
`return distinct` or rank fusion. A row below one arm's cutoff can
still change a count or win after fusion.

### Which rows survive a limit?

Order ungrouped rows by the projected `F32` score, highest first. Break
exact ties by the remaining order keys and then the binding identities
before applying the limit.

For an aggregate or `return distinct` led by `bm25`, the search selects
the input rows. It assigns no score to a group. Apply the caller's
remaining order keys, then append missing group keys in return order,
ascending with nulls first. For `return distinct` the complete projected
tuple is the key. Use this order to select the groups that survive a
limit **even when the search is the only order key**. In that case,
the returned groups still have no promised presentation order.

This refines the unordered case in [ADR 0047](../adr/0047-search-plan-truth.md).
Reuse the [planner's group keys](../../crates/omnigraph-planner/src/optimizer.rs).
It can cost a selection step and change a previously arbitrary winner.
An unlimited read with no secondary order still needs no sort. This
decision leaves the candidate population of approximate searches alone.

### Where the implementation may vary

The checked read already names the field and operation. Keep those typed
inputs through planning and replay. Derive the query terms once per call
from the selected analysis. A saved plan may run only under the meaning
it was checked against. No new query node, schema annotation, persisted
term column or second index is needed for one generation.

Use Lance's inverted index to find exact matches on covered rows. Its
flat arm must use the same analyzer on uncovered rows. For ranking,
combine both populations before scoring either arm. Use the selected
segments' statistics directly when coverage and the absence of deletions
prove them current. Otherwise obtain live statistics for the requested
terms and account for the rows outside the segments exactly once.
The [live statistics code](../../crates/omnigraph/src/engine/live_statistics.rs)
already binds the correction to the plan that consumes it.

Membership can stream matching row IDs. Ranking can skip a block only
when a conservative bound proves that none of its eligible rows can
change the result. In particular, a score equal to the current cutoff
can still win on another key. When the scorer changes, verify that the
bounds in existing segments still hold before using them to skip work.

Keep the [row predicate](../../crates/omnigraph-core/src/fts_fuzzy.rs)
for fuzzy membership. It spends work on eligible text rather than on
the vocabulary of unrelated documents. A future candidate generator
must include every match. Rechecking candidates can remove false positives
but cannot recover a missing row. Charge the actual reads and memory.
Refuse a read that exceeds its allowance without returning a prefix.

### What an index can prove

Keep three questions separate.

| Question | Authority |
|---|---|
| Which terms and scores does this operation require? | The accepted field's analyzer and the lexical rules above |
| Which postings may serve it? | The selected segment's analyzer generation and proof bound to its UUID, index details and file inventory |
| Which documents count now? | The accepted snapshot's table version, live rows and segment coverage |

Resolve the expected analysis before inspecting segment metadata. Today
one audited generation can serve every searchable field. A certificate
proves that a particular artifact belongs to that generation. Copying a
certificate from another segment or reading a tokenizer name from the
index cannot establish compatibility. Check scores separately, even when
the postings are reusable. Recomputing statistics cannot repair a missing
term.

Check every segment selected for the call. Writers must establish the
proof before publishing an index, including a declaration with no postings.
If a rewrite changes the artifact, verify the inputs and what the rewrite
preserves, then bind fresh proof to the output before publication. Until
that is possible, exclude that rewrite or refuse it. Leave the old proof
reachable with the old snapshot. A crash must leave either the old
selection or the complete new selection visible.

## Invariants

Follow [the architectural invariants](../dev/invariants.md). A read pins
one snapshot. A rebuild installs all affected table versions in one graph
publication. Stable field identity follows a supported rename and ends
at drop. Indexes are derived state (7). A projection, filter or traversal
cannot substitute another scoring population. Keep typed plans (9), bounded
work (11) and one source of truth (12). No inline rebuild on a content
write, background queue or parallel copy of graph history is introduced.

## Compatibility and reversibility

Existing queries retain their spelling and types. Existing graphs
keep their analyzer and storage format. For
an operator, the [branch rebuild procedure](../user/operations/upgrade.md#full-text-index-upgrade)
still applies. Rebuilding a branch leaves earlier snapshots alone.
A snapshot with incompatible evidence may refuse full-text reads. A
branch created from it inherits that condition.

For the same query and snapshot, a transparent upgrade preserves the
ordered terms, matches, projected `F32` bits, specified order, rows
selected at a limit and refusals. Compare unordered groups as a set
of complete result tuples. Record the compiler, target and math library
for each run. Test the old and new binaries on each supported target and
across every pairing that can serve the same snapshot during rollout.

Read certified indexes written by the release **before** any rebuild.
Compare a clean full index, an uncovered append and a retained commit.
Correcting an arbitrary group winner or checking proof on an omitted
scan can change an answer. Each correction needs a release decision
covering changed answers, retained commits and readers running different
versions during rollout.

Check rebuilt stores in both directions. Include subsequent writes,
historical reads and collection. A new writer can
produce a store an older binary cannot update. Qualify downgrade against
a disposable copy. Where it fails, require a tested restore and a plan
for changes since the backup before enabling that writer.

If a new tokenizer cannot reproduce the existing terms, keep the current
implementation. A proposal to change analysis must identify which fields
and snapshots adopt the new meaning, how a caller requests it, and what
happens to retained branches and saved plans. It must account for both
search results and reindexing cost. The change cannot enter through a
dependency pin, an updated fixture or routine maintenance.

## Alternatives

- **Adopt the dependency's defaults and rebuild.** This keeps the shortest
  implementation. It loses the `cole` match above and moves the score of
  an unrelated hit.
- **Adopt the full analyzer and scorer proposal from
  [GQ 3](https://github.com/ModernRelay/omnigraph/pull/1316).** Named
  profiles would let fields with different needs coexist. Its English
  pipeline changes token boundaries and filtering, and its scorer counts
  distinct query terms. Even the two-document example changes winner.
  A second selectable behavior would justify a field-level choice.
- **Run a reference scan for every query.** A scan is a useful independent
  test. Reading the whole field on every selective lookup would give up
  native postings even when they prove the same answer.
- **Store a second string of precomputed terms.** A reversible encoding
  can preserve term boundaries. Joining terms with spaces loses them.
  For example, `ab` followed by U+037A and `cd` folds to the single term
  `"ab cd"`. The text `ab cd` gives two terms. Every write, uncovered row
  and historical schema would need a rule for deriving and maintaining
  the encoded field. Prefer one source field and a compatible native
  analyzer.

## Evidence and tests

The [analyzed lexical search draft](https://github.com/ModernRelay/omnigraph/pull/792)
and the [GQ 3 search law](https://github.com/ragnorc/omnigraph/blob/b0587e6c084989e2cafa81f9b136fd493c51d2d6/crates/omnigraph-gqt/tests/integration/law_search.rs)
motivate the comparison across coverage states. Use the existing GQ 2
operations and a reference independent of the production evaluator.

| Check | Pass condition |
|---|---|
| [Analyzer examples](../../crates/omnigraph-core/src/fts_fuzzy.rs) | Exact ordered term arrays for every input on both sides of every path. Keep repeats and byte-boundary cases. |
| [Schema evolution](../../crates/omnigraph/tests/schema_apply.rs) | Open a previously accepted declaration. Check the binding before and after rename, rebuild and reopen. Check historical refusals and fresh identity after drop and re-add. |
| [Search owner](../../crates/omnigraph/tests/search.rs) | Use recorded terms as input to independent membership, edit-distance and scoring calculations. Verify empty and partial coverage. Exercise full coverage both with and without a deletion mask. |
| [Live corpus](../../crates/omnigraph-gqt/cases/v2/bm25_scores_count_live_rows_only.gqt) | After delete, optimize and reinsert, check the ordered rows and projected scores. Include a limit that exposes a change in term multiplicity. |
| [Compatibility owner](../../crates/omnigraph-core/src/fts_compat.rs) | Reject missing, stale and inconsistent proof. A refused rewrite must leave the accepted head readable. |

Use two comparisons.

- **Formula.** Check membership first. For each match require a positive
  finite score. Compare by document ID against the `F64` formula using
  `ln_1p`. Bound relative error on the positive reference score. The
  [reference tests](https://github.com/ModernRelay/omnigraph/pull/1871)
  use `2e-6` for their corpus. That bound is local to those fixtures.
  On 17 one-word documents containing `fox`, Omnigraph 0.18.1 returned
  0.028170934 before and after rebuild. The formula gives 0.028170877,
  a relative difference of `2.023e-6`. Specify and justify the bound
  for each new family of inputs before testing it. An absolute tolerance
  could hide a common term whose score rounded to zero.
- **Observable result.** The formula does not prescribe an accumulator.
  For one query and snapshot, compare projected `F32` bits exactly across
  plans, then compare the selected rows, specified order and refusals.
  Use the same test for transparent upgrades. Changing summation order
  or precision can change a winner even when both implementations pass
  the formula check.

Exercise append, replacement, deletion, compaction and reopen. Check the
effective posting block size and length encoding on long documents.

### Can a plan choose a different group?

Give every document the body `needle`. Link one per kind to the same
tag. Compare prefilter and postfilter plans at one named commit.
Repeat with `return distinct { $d.kind }`.

```gq
query check() {
  match { $d: Doc $d tagged $t }
  return { $d.kind, count($d) as n }
  order { bm25($d.body, "needle") }
  limit 1
}
```

On Omnigraph 0.18.1 the complete groups agreed. The limited result
changed with the plan on three of 30 test graphs. One returned `y`
instead of `x`. All 240 comparisons with an explicit `$d.kind asc`
agreed. The [planner](../../crates/omnigraph-planner/src/optimizer.rs)
currently skips the group sort when the search is the only order key.
Use the explicit order as a control for which group survives. Include
partial and full coverage, tied secondary keys and null group keys.

### Can an invalid argument still cause a read?

The [engine](../../crates/omnigraph/src/engine/mod.rs) can read the far
side of a join before [lowering](../../crates/omnigraph/src/engine/lower.rs)
checks the ranked call. With null query text, a local 0.18.1 probe
recorded 11 table GETs with a matching destination text filter and
four without. Both returned the null argument error. This demonstrates
extra work. It does not establish a different error.

Test missing segments, invalid arguments and invalid proof separately
and together. Force both filter plans with an empty join, a nonempty
join and `limit 0`. Require the same refusal and no candidate reads on
failure. Include replay and a field outside the query with invalid proof.

### Can a common term disappear?

In a local Omnigraph 0.19.0 graph every document contained only `fox`.
At 8,388,607 documents a lookup for `fox` restricted to one key found
the row. After one append, `search`, `match_text` and `bm25` missed
both the original and appended rows when queried individually.
Zero-edit `fuzzy` still found each. Rebuilding left the discrepancy intact.

At `N = df = 2²³`, the [Lance 15 calculation](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-index/src/scalar/inverted/scorer.rs#L237-L240)
rounds the argument of the logarithm to one. The result is zero and the
[flat scan](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-index/src/scalar/inverted/index/flat_search.rs#L1110-L1119)
discards the match. The [indexed scorer](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-index/src/scalar/inverted/wand.rs#L420-L421)
also starts at zero and [requires a strictly higher score](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-index/src/scalar/inverted/wand/bounds.rs#L26-L31).
The correct weight is about `5.96e-8`. Subtract counts
before converting to floating point and use `ln_1p` on the ratio in the
reference. Test counts on both sides of this boundary, including a term
absent from one document. Check a filtered lookup and an unfiltered
top result with both partial and full coverage.

### Can a formula check miss a different winner?

Take `a` with text `fox olive pear pear` and `b` with `fox fox olive pear`.
Both have the same mathematical score for `fox olive pear`. The release
returned `b` first with 0.6153354, then `a` with 0.61533535. The two
scores are adjacent `F32` values. For `pear olive fox`, `a` won instead.
For each query, all tested plans agreed at limits one and two. Sorting
the higher precision reference would impose a tie on the first query
and fail to predict the release's winner. In an isolated Lance 15 build
changing only the query IDF calculation, both scores became 0.6153353.
The key put `a` first. The same documents passed the formula check in
both builds. The change to the first row needs explicit review.

### Can the compiler change a match?

With the same lockfile, Rust 1.97.1 (Unicode 17) split `fox\u{0558}pear`
into `fox` and `pear`. Rust 1.100.0 (Unicode 18) treated U+0558 as
alphanumeric and emitted one term. Only the first sequence contains
the exact term `fox`. Both builds reproduced all 136
[original examples](https://github.com/ModernRelay/omnigraph/blob/fbf685db2562c5ce1ad837b61ef3d56e76774235/crates/omnigraph-core/fixtures/fts_analyzer_terms.json).
The [additional case](https://github.com/ModernRelay/omnigraph/pull/1871)
checks that word boundary.

### Can a replacement recover the existing terms?

Compared with the [Lance 15.0.0 analyzer](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-index/src/scalar/inverted/tokenizer.rs#L1111-L1192),
the default on [17.0.0-beta.8](https://github.com/lance-format/lance/tree/7895e1d40bac845bd0d3375aeed7bd0d2925f254)
changed the terms for 7 of 136 recorded inputs. None of 1,056
tested combinations of base tokenizers, filters and length limits
matched the entire fixture. Building the English pipeline directly
with [alphanumeric-only splitting](https://github.com/lance-format/lance/blob/7895e1d40bac845bd0d3375aeed7bd0d2925f254/rust/lance-tokenizer/src/simple_tokenizer.rs#L13-L33)
did. The [index builder](https://github.com/lance-format/lance/blob/7895e1d40bac845bd0d3375aeed7bd0d2925f254/rust/lance-index/src/scalar/inverted/tokenizer.rs#L1268-L1281)
reserves that path for reading old unpartitioned indexes. A new
[`simple` index](https://github.com/lance-format/lance/blob/7895e1d40bac845bd0d3375aeed7bd0d2925f254/rust/lance-index/src/scalar/inverted/tokenizer.rs#L1339-L1376)
uses different word boundaries and composes marks before stemming.

In a local experiment each recorded input served as both a document and
a query. For each Lance `MatchQuery` with `Operator::Or`, compare the
returned IDs with the documents whose recorded terms intersect the query's.
Restrict both sides to the 136 fixture inputs. The following counts held
before training, after training on the first 96 and appending the rest,
after a full build and after reopening it.

| Data and query sent to Lance | Queries with a different set of matches |
|---|---:|
| Original text on 15 | 0 |
| Original text on 17 beta.8 | 10 |
| Original documents on 17 beta.8, space-joined release terms as queries | 34 |
| On 17 beta.8, space-joined release terms on both sides, whitespace tokenizer without filters | 20 |
| Same, escaping whitespace and the escape character within terms | 0 |

The score comparison included 24 more inputs and also used each distinct
emitted term as a query. Across those 390 queries on a fully built index,
the escaped encoding reproduced all 1,291 scores from the
[Lance 15 scorer](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-index/src/scalar/inverted/scorer.rs#L137-L156).
The beta default changed the matching rows for 85 queries and changed
scores on another 274. These cases cannot estimate prevalence in user data.

In a separate storage experiment, each of 20,000 synthetic texts had
120 words, including stop words and decomposed accents. Count files
under `data` and `_indices` after a fresh build on the beta. Indexing
the original field took 7.90 MB in total. Keeping both fields and
indexing only the encoded one took 11.72 MB. The increase was 48.4%
in each of three builds. The two indexes answer different questions,
so their timings cannot establish a speedup.

The ability to read an older index is insufficient. On a copy of
[Lance's unpartitioned fixture](https://github.com/lance-format/lance/tree/7895e1d40bac845bd0d3375aeed7bd0d2925f254/test_data/0.27.0/legacy_fts_index),
the beta found `cole` in an appended row containing the decomposed
spelling of `école`. After Lance optimized the index, the same query
lost that row. This tests Lance's legacy reader with its own filters.
Omnigraph keeps index optimization subject to ADR 0043.

Changing only the query cannot recover a posting for `cole` when the
writer emitted only `ecole`. The smallest native change to try is a
persisted choice of the existing alphanumeric splitter and filter
order, honored by the writer, the reopened reader, maintenance and
the scan of uncovered rows.

### Can a replacement prove which index it serves?

There is an independent obstacle to using that build. Its
[build receipt](https://github.com/lance-format/lance/blob/7895e1d40bac845bd0d3375aeed7bd0d2925f254/rust/lance/src/index/provenance/receipt.rs#L518-L560)
rejected a file added to the trained inventory. An unlisted file stayed
behind on remap. Moving proof to segment metadata passed the receipt
check, but [remapping](https://github.com/lance-format/lance/blob/7895e1d40bac845bd0d3375aeed7bd0d2925f254/rust/lance-table/src/transaction/index_maintenance.rs#L1085-L1118)
copied the old UUID into the new segment's metadata. Reopen the replacement
and verify its own identity. An analyzer generation alone cannot do that.

## Rollout

1. Keep GQ 2 and Lance 15. Use the term examples and the independent
   reference checks as the baseline. Review group selection and refusal
   changes separately from any dependency upgrade.
2. Review a [Lance scoring correction](https://github.com/lance-format/lance/pull/14668)
   separately. Adopting it requires a compatible released dependency.
   Verify recovered rows, positive scores and pruning bounds on existing
   and rebuilt indexes, including after deletions. Check every membership
   operation and report any changed scores and winners on ordinary corpora.
3. Apply the same checks to each candidate. Preserve the released fixtures.
   An unexplained discrepancy blocks the candidate.
4. Review any substrate change separately with the old and new store
   matrix, proof for replacement segments and a rollback exercise.
   Acceptance of this contract alone enables no new writer.

## Unresolved questions

Which candidate preserves the English analyzer and proves the required
scoring bounds on existing segments? Additional analyzers, alternate
scorers and search without any certified segment need separate decisions.

## Decision log

2027-01-01. Separated the lexical contract from the query language
proposal. Preserved the contribution of repeated query terms after a
two-document comparison changed the first result under deduplication.

2027-01-02. Assigned analyzer selection to the accepted field. Preserved
the implicit GQ 2 binding and left new schema choices to a separate
decision. Made the comparison at a limit part of upgrade compatibility.

2027-01-02. Pinned Unicode 17.0. Chose group keys for limited selection
and required the same argument and compatibility checks on every plan.

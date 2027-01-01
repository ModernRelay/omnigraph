---
rfc: "2027-01-01-lexical-search"
title: "Lexical search across index and dependency changes"
track: maintainer
status: draft
implementation: not-started
authors:
  - Codex
created: 2027-01-01
updated: 2027-01-01
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Lexical search across index and dependency changes

## Summary

Define a lexical read by its field, snapshot, query text and operation.
The same definition applies to an indexed row, a newly written row and a
row moved by compaction. Any query language can express the operation.
The first definition preserves the English analysis, matching and scoring
that GQ 2 uses today.

Adopt one rule for upgrades. A dependency may replace the implementation
when it preserves that definition. A change in which documents match or
how they score needs a separately reviewed change of meaning. Rebuilding
postings alone cannot authorize it.

[Contract](../dev/contract.md#citing): keeps E1, E5, E7, read:1, read:3, read:4, read:11.
This leaves the choice of query language in `D25` open.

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

Keep the refusals in [ADR 0047](../adr/0047-search-plan-truth.md) and
[ADR 0043](../adr/0043-full-text-index-compatibility.md).

| Condition | Outcome |
|---|---|
| Field lacks a full-text declaration | Reject the call during type checking. |
| Empty table without a segment | No matches after validating the query. |
| Certified declaration with no postings | Analyze the live rows. |
| Certified segments with partial coverage | Include uncovered live rows under the same analysis. |
| Populated table with no segment for the declared field | Refuse with `FullTextIndexRequired`. |
| Selected segment lacks valid compatibility evidence | Refuse with `FullTextIndexRebuildRequired`. |
| Storage fails while reading evidence | Return the storage error. |

Ordinary reads remain available. A valid empty declaration carries the
analyzer even when the posting count and coverage are both zero. That
distinction matters when a schema change adds an index to a populated
field. There must be evidence of which analyzer to use before a scan
can answer on its behalf.

## Design

### One sequence of terms

Bind the resolved field to its accepted type and property identities.
For a historical read, apply the usual schema check in `read:3` first.
Resolve the table and rows at the read's pinned version. Use the same
analysis for stored text and query text. The result is a sequence of
terms, preserving order and repeats. Each consumer derives what it needs.

Keep the existing single analyzer generation. Its definition is the
audited English pipeline in
[`fts_compat`](../../crates/omnigraph-core/src/fts_compat.rs) and the
following order of operations.

1. Take maximal runs of alphanumeric Unicode scalar values in the original
   text. Do no normalization before splitting.
2. Discard a run if it occupies 40 or more UTF-8 bytes.
3. Lowercase, stem in English, remove English stop words, then fold to
   ASCII with the audited mapping.

The exact splitter, Unicode tables, stemmer, stop list and folding table
matter. The [recorded terms](../../crates/omnigraph-core/fixtures/fts_analyzer_terms.json)
are examples. The dependency audit and source review cover changes beyond
the examples. An upgrade must exercise document and query paths for the
writer, the reopened reader and the fuzzy predicate.

### Membership

A null document or an empty term sequence on either side gives no match.
For two nonempty sequences, one qualifying pair suffices. At zero
edits this is equality of analyzed terms. At a positive budget count
insertions, deletions and substitutions of Unicode scalar values, one
each. A swap of adjacent distinct characters costs two. Adding unrelated
vocabulary cannot remove a match.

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
document use natural logarithms and the released BM25 weights.

```text
idf(t)    = ln(1 + (N - df(t) + 0.5) / (df(t) + 0.5))
norm(d)   = 1.2 × (0.25 + 0.75 × len(d) / L)
part(t,d) = idf(t) × (2.2 × tf(t,d)) / (tf(t,d) + norm(d))
score(d)  = sum of part(t,d) for every occurrence of t in the query
```

With no documents or no matching term there is no score to compute.
Look up each document frequency once if convenient. Retain each query
occurrence when scoring. The result is the same `F32` used for projection
and ordering. Other explicit order keys and binding identities settle
ties before the limit. Each lexical arm in a fused ranking uses this
corpus. Fusion and the vector candidate window remain separate decisions.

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
| Which terms and scores does this operation require? | The resolved field and the lexical rules above |
| Which postings may serve it? | The selected segment's analyzer generation and proof bound to its UUID, index details and file inventory |
| Which documents count now? | The accepted snapshot's table version, live rows and segment coverage |

A segment cannot certify its own suitability by supplying the analyzer
the query expects. Check the expected generation independently. Changing
a scoring implementation still needs score comparisons even if posting
bytes are reusable. Recomputing statistics cannot repair a missing term.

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

This decision changes no query spelling, stored query, public type,
physical format or default. Existing graphs keep their analyzer. For
an operator, the [branch rebuild procedure](../user/operations/upgrade.md#full-text-index-upgrade)
still applies. Rebuilding a branch leaves earlier snapshots alone.
A snapshot with incompatible evidence may refuse full-text reads. A
branch created from it inherits that condition.

For a proposed dependency change, first read stores written by the
released binary. Check rebuilt stores in both directions, including
subsequent writes, historical reads and collection. A new writer can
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
| [Search owner](../../crates/omnigraph/tests/search.rs) | Use recorded terms as input to independent membership, edit-distance and scoring calculations. Check that the fixtures actually produced empty, partial and full coverage. |
| [Live corpus](../../crates/omnigraph-gqt/cases/v2/bm25_scores_count_live_rows_only.gqt) | After delete, optimize and reinsert, check the ordered rows and projected scores. Include a limit that exposes a change in term multiplicity. |
| [Compatibility owner](../../crates/omnigraph-core/src/fts_compat.rs) | Reject missing, stale and inconsistent proof. A refused rewrite must leave the accepted head readable. |

Compare identities and order exactly. Account for rounding when checking
the formula against higher precision. Require bit-for-bit score agreement
between physical plans on identical input, as the existing rebuilt-branch
test does. Check the same result after append, replacement, deletion,
compaction and reopen. Check failing controls with one input changed at
a time.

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

1. Keep GQ 2 and Lance 15. Land the term examples and the independent
   reference checks. Neither changes a stored value or a caller's result.
2. Apply the same checks to each candidate. Preserve the released fixtures.
   A discrepancy blocks the candidate while the existing reader and writer
   remain usable.
3. Review any substrate change separately with the old and new store
   matrix, proof for replacement segments and a rollback exercise.
   Acceptance of this contract alone enables no new writer.

## Unresolved questions

None for the existing English behavior. Additional analyzers, alternate
scorers and search without any certified segment need separate decisions.

## Decision log

2027-01-01. Separated the lexical contract from the query language
proposal. Preserved the contribution of repeated query terms after a
two-document comparison changed the first result under deduplication.

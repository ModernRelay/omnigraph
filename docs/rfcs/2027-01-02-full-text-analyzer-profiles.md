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
  - "Prove identical terms on both sides of a search across trained, untrained, reopened and partially covered indexes for each offered profile."
  - "Demonstrate atomic replacement on populated graphs, historical reads and refusal by older readers."
---

# RFC: Full-text analyzer profiles in the schema

## Summary

Let a schema author choose how a searchable node property turns text
into terms. One immutable profile applies to the stored value and to
every query against it. Existing schemas keep their English analysis.
Changing a field's profile is an explicit schema migration.

[Lexical search across index and dependency changes](https://github.com/ragnorc/omnigraph/blob/3a73c4fd83f324b8334f76756825f620f4397d55/docs/rfcs/2027-01-01-lexical-search.md)
defines what every implementation must preserve with today's single
analyzer. It can stand alone. This proposal adds a choice of analyzers
and the ability to disable ranking on a field. Query syntax, edit
distance, the BM25 formula and the rules for selecting rows stay fixed.

[Contract](../dev/contract.md#citing) keeps E1, E5, E7, `read:1`, `read:3`,
`read:4`, `read:11` and `schema:1`. On acceptance, extend `schema:3` to
admit explicit profile changes and `read:4` to require the selected
profile and ranking capability. The wider language decision in `D25`
stays open.

## Motivation

An agent looking up an author may want `Andre` to match `André`. In
prose it may want `running` to match `run`. When looking up the title
of a book it may need the word `not`, which an English stop list can
remove. The same graph can need all three behaviors.

Both English profiles stem before folding accents. They produce `andr`
for `Andre` and `andre` for `André`. Only `standard_folded_v1` gives
`andre` for both. Asking whether the index folds accents gives the
wrong prediction. A field needs a name for the whole ordered operation.

## User and operational behavior

Consider a library with three kinds of text.

```pg
node Doc {
  slug: String @key
  title: String @index(fulltext, analyzer: standard_v1)
  author: String @index(fulltext, analyzer: standard_folded_v1, scorer: none)
  body: String @index(fulltext, analyzer: english_v1)
}
```

A search for `running` matches `run` in `body` and misses it in `title`.
An exact term search for `Andre` matches `André` in `author`. Filtering
by `author` is allowed. Using `bm25` on it is a type error, including
in a projection or an arm of `rrf`. The key on `slug` retains both its
identity rules and its existing text search behavior.

Use the existing [single-property declaration](../user/search/index.md#full-text-search)
on a node's free-text `String`, required or nullable. The explicit form
is a property annotation. It takes one or both named options in either
order, each at most once.

| Option | Values | When omitted |
|---|---|---|
| `analyzer` | One of the four profiles below | `english_unnormalized_v1` |
| `scorer` | `bm25` or `none` | `bm25` |

An existing single-property `@index` or `@key` resolves to both defaults.
An explicit declaration supplies the field's only search binding even
when a key also implies one. Key comparison is unchanged. Reject a second
explicit declaration, unknown names, duplicate options and use outside
node properties of the eligible type. Composite constraints alone confer
no search capability. Declaring an index on an enum, a list, a Blob or
an edge property cannot enable full-text search.

The colon in a named option matters. In a node with a field named
`fulltext`, `@index(fulltext)` is a body constraint on that field, even
immediately after `title: String`. Likewise `@index(fulltext, analyzer)`
can name two fields. Keep both readings, irrespective of whitespace.
Require at least one named option for the new property form. Use
`@index(fulltext, scorer: none)` to keep today's terms without ranking.

## Design

### Fix the ordered terms

Split into maximal runs of characters for which Rust's `is_alphanumeric`
is true with Unicode 17.0 tables. Apply the lowercase mapping to each
scalar of a surviving run. NFC means canonical composition before
splitting. The byte test runs before lowercasing.

| Profile | Before splitting | Run filter | After lowercasing |
|---|---|---|---|
| `english_unnormalized_v1` | Original text | Keep fewer than 40 UTF-8 bytes | English stem, existing English stop list, ASCII folding |
| `standard_v1` | NFC | Keep all | No further changes |
| `standard_folded_v1` | NFC | Keep all | ASCII folding |
| `english_v1` | NFC | Keep all | English stem, explicit English stop list, ASCII folding |

Pin the [existing pipeline](https://github.com/ModernRelay/omnigraph/blob/fbf685db2562c5ce1ad837b61ef3d56e76774235/crates/omnigraph-core/src/fts_compat.rs#L20-L28)
and the [three proposed pipelines](https://github.com/ragnorc/omnigraph/blob/b0587e6c084989e2cafa81f9b136fd493c51d2d6/crates/omnigraph-compiler/src/schema/analysis.rs#L371-L386).
The proposed English list has [219 entries](https://github.com/ragnorc/omnigraph/blob/b0587e6c084989e2cafa81f9b136fd493c51d2d6/crates/omnigraph-compiler/src/schema/analysis.rs#L124-L344),
including stems. Freeze the classification, normalization, lowercase
and folding tables, stemmer and exact stop lists with their profile.
Preserve term boundaries, order and repeats. A changed sequence for
even one input needs a new name. Never reuse a retired name.

Apply the profile to `search`, `match_text`, `fuzzy` and `bm25`. No query
can override it. A null document or an empty term stream gives no match.
Count repeated query terms in BM25 and use the live documents of the
selected table for statistics. `none` only removes the capability to
rank. It has no effect on terms or membership.

### Resolve once from the accepted schema

Keep the declaration as a typed part of the stable property in the
[accepted schema](../../crates/omnigraph-compiler/src/catalog/schema_ir.rs).
Do not duplicate it in opaque annotations. Resolve the profile and
ranking capability in one place.
Planning, execution, index construction and maintenance consume that
result. A supported rename keeps it. Drop and re-add starts a new
identity. [Replay](../../crates/omnigraph-planner/src/validate/replay.rs)
recompiles against the selected binding. Reject a saved plan with stale
catalog identity. Advance the plan semantics version if its encoded
meaning changes.

Derive a required [schema feature](../adr/0040-system-column-namespace.md)
from the new form, even if both options equal their defaults. Reject
unknown profiles, unsupported features and inconsistent metadata on
open. Old schemas resolve by the original declaration rule, preserving
their existing bytes and fingerprints.

### Prove the physical implementation

Extend [ADR 0043](../adr/0043-full-text-index-compatibility.md) to check
each selected segment against the expected profile. Bind proof to the
actual segment, its parameters and files. A tokenizer name alone cannot
prove term equality. Verify ranking separately. A scorer-only change
can reuse compatible postings.

Lance owns the inverted index. Its [tokenizer parameters](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-index/src/scalar/inverted/tokenizer.rs#L1111-L1192)
alone cannot normalize the input before splitting in the tested build.
The [earlier prototype](https://github.com/ragnorc/omnigraph/blob/b0587e6c084989e2cafa81f9b136fd493c51d2d6/crates/omnigraph-core/src/fts_analysis.rs#L84-L187)
normalized outside the tokenizer. A wrapper on query input leaves
postings built from original strings inconsistent. Qualify the writer,
reopened reader, uncovered rows and fuzzy evaluation together. Until
then refuse to admit a profile that needs the missing operation.

Keep the [search refusals](../adr/0047-search-plan-truth.md). A table
with fragments needs a segment. A certified declaration with no postings
can serve uncovered rows. Missing proof requires a rebuild. Never retry
under another analyzer or manufacture a result from partial coverage.

## Invariants

Keep [one publication, one snapshot and stable identity](../dev/invariants.md).
Index coverage changes cost alone. Supply no second copy of a property's
text and no queue of work already derivable from the manifest. A
content write never rebuilds postings inline. Bound normalization,
term expansion and working memory on every path. Refuse an operation
that exceeds its budget before returning rows or publishing a change.
A long run in a profile that keeps all runs must never silently vanish.

## Compatibility and reversibility

1. **Plan.** Show the old and new profile and scorer for each affected
   property. Report which indexes need replacement. Compare bindings
   by stable identity. Today's [check for newly indexed columns](../../crates/omnigraph/src/db/omnigraph/schema_apply.rs)
   compares column names, so it cannot detect a profile change on the
   same column. Spelling out the defaults requires the feature but
   preserves compatible postings.
   [Cluster deployment](../dev/control-plane.md) checks the proposed
   stored queries against the new schema. Disable ranking only after
   removing or updating affected calls in the proposed bundle.
2. **Apply.** Keep the [existing branch rule](../user/schema/index.md#schema-changes).
   Against one accepted head, stage detached table versions that replace
   each changed analyzer's segments with a certified untrained segment.
   This requires an exact path over uncovered rows. If it is unavailable,
   refuse the migration. Leave stored strings, property identities and
   unrelated indexes intact. Publish the schema and all affected table
   pins in one graph commit. A stale head requires a fresh plan. A crash
   exposes either complete state. Stored queries belong to the cluster
   revision. Recheck them against the achieved schema before serving.
3. **Build.** Reads can cost a full scan until postings are built.
   [Explicit rebuild](../user/operations/upgrade.md#full-text-index-upgrade)
   must use each field's accepted profile. Verify rewritten artifacts
   before publication. Keep prior segments and proof reachable for as
   long as a retained snapshot uses them.
4. **Read history.** Apply today's schema checks from `read:3` first.
   For an eligible property read its binding at the requested commit.
   A ranked call needs ranking at both points. Refuse if the historical
   schema or required proof is unavailable. Other reads keep their usual rules.
   A [branch start](../user/branching/index.md) still requires the
   entire snapshot to be compatible with the current schema. Refuse a
   start that would reinterpret a historical profile.
5. **Reverse.** Reapply the prior profile as a new schema change, with the
   same replacement and rebuild costs. This preserves intervening writes
   and history. It cannot make a binary that lacks the feature read all
   retained versions. Upgrade readers and writers before adoption. Keep
   a tested pre-adoption backup and account for later writes before a
   binary downgrade.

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
- **Expose a list of filters or per-query overrides.** This would allow
  more combinations. Every combination needs a stable definition and
  compatible postings. The measured cases need only these fixed profiles.
  New profiles pay that cost once each.

## Evidence and tests

A local term probe used Rust 1.97.1, `lance-tokenizer` 15.0.0, `frostem`
1.20260821.3, `stop-words` 0.10.0 and `unicode-normalization` 0.1.25.
For each profile, run the steps above on the [recorded inputs](https://github.com/ModernRelay/omnigraph/blob/fbf685db2562c5ce1ad837b61ef3d56e76774235/crates/omnigraph-core/fixtures/fts_analyzer_terms.json)
and compare whole ordered arrays with the recorded answers. Separately
repeat the [earlier probes](https://github.com/ragnorc/omnigraph/blob/b0587e6c084989e2cafa81f9b136fd493c51d2d6/crates/omnigraph-core/fts/probe_corpus.txt)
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

A grammar probe compared the complete rule names and byte spans of
606 schemas (290 distinct) from tracked `.pg` files and GQT schema
sections at [the baseline](https://github.com/ModernRelay/omnigraph/commit/fbf685db2562c5ce1ad837b61ef3d56e76774235).
All were unchanged with the named-option rule. Omnigraph 0.18.1 bound
`@index(fulltext)` to `fulltext` and refused a search on the preceding
`title`. With `title: String @analyzed` alone it accepted a projection
but rejected `search` with `T27`. These checks cover the grammar and
existing behavior only.

Before enabling any profile, extend the existing test owners.

| Owner | Required result |
|---|---|
| [Parser](../../crates/omnigraph-compiler/src/schema/parser_tests.rs) and [schema plan](../../crates/omnigraph-compiler/src/catalog/schema_plan.rs) | Preserve old parses and fingerprints. Round-trip options and reject invalid combinations. |
| [Stored queries](../../crates/omnigraph-server/tests/integration/stored_queries.rs) | Reject calls that rank a match-only field in a proposed deployment and at server activation. |
| [Term fixtures](../../crates/omnigraph-core/src/fts_fuzzy.rs) | Exact arrays for both inputs, including repeats, stop words, decomposed accents, 39 and 40 bytes, long runs and changes to Unicode tables. |
| [Search](../../crates/omnigraph/tests/search.rs) and [GQT](../../crates/omnigraph-gqt/cases/issue_749_index_state_changes_text_matches.gqt) | Identical membership, scores, order and refusals at equal snapshots across eligible paths. Include zero, partial and full coverage, deletes, reopen and rebuild. |
| [Schema apply](../../crates/omnigraph/tests/schema_apply.rs) and [plan replay](../../crates/omnigraph/tests/integration/engine_v2_plan_replay.rs) | Exercise mixed profiles, rename, drop and re-add, older readers, rollback, history, stale plans and failure on both sides of publication. No mixed result. |

## Rollout

1. Freeze the single-analyzer behavior and independent search checks
   first. No field gains new syntax in that step.
2. Qualify each proposed profile against the same checks and demonstrate
   the migration and reader gates above. Reject unsupported choices.
3. Enable the schema form only after those gates pass. Update the
   contract, schema and search guides, operator procedure, exported skill
   and release notes with the implementation. Upgrading alone changes
   no existing field.

## Unresolved questions

None beyond the evidence gates above.

## Decision log

- 2027-01-02. Separated opt-in field profiles from the lexical contract.
  Kept the original English default and required a named option after
  reproducing the existing body constraint.

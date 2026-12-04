---
rfc: "0043"
title: "Full-text index compatibility and explicit rebuild"
track: maintainer
status: accepted
implementation: complete
authors:
  - Andrew
created: 2026-08-31
updated: 2026-11-15
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC 0043: Full-text index compatibility and explicit rebuild

## Summary

Upgrade to Lance 11.0.0 with explicit, branch-scoped full-text index rebuilding
and fail-closed search compatibility checks. An index is usable for full-text
search only when its immutable artifact carries proof of the supported analyzer
generation. A newer table version or a graph-wide upgrade flag is not proof.

This does not change graph format v6, recovery schema v9, row data, or retained
history. It deliberately does not promise full-text search against old indexes,
mixed-version serving, or automatic rebuilding during writes.

## Motivation

Lance 10 used rust-stemmers 1.2.0; Lance 11 uses frostem 1.20260821.3. Default
English tokenization changes: `organism` and `university` acquire different
stems. A three-row Lance 10 fixture returned one match each for `organism`,
`university`, and `running`. Reading that exact index with Lance 11 returned
zero, zero, and one without error; fully rebuilding it restored all three.
Lance's persisted tokenizer parameters do not identify the stemming algorithm
generation. Dataset writer metadata and posting-file encoding versions cannot
establish index provenance.

The surveyed upstream change is [Lance PR 8183](https://github.com/lance-format/lance/pull/8183),
including the replacement of a stemmer with a known UTF-8 panic. Reverting the
dependency is not a safe compatibility strategy.

## User and operational behavior

`omnigraph rebuild-full-text-indexes <URI> --branch main [--json]` rebuilds full-text
indexes from the selected branch's current rows. The engine exposes the same
operation, including an actor-aware entry point. The command uses direct graph
storage, not a new HTTP maintenance endpoint. It reports the exact published
graph commit and rebuilt type/property pairs. Completed rebuilds also warn that
default English analysis replaced any custom tokenizer settings; no-op output
has no such warning. No work is reported as rebuilt without successful publication.

Operators stop the old serving/writing fleet, preserve a recoverable backup,
upgrade all readers and writers, rebuild each branch that needs full-text search,
and verify representative searches before resuming service. Ordinary row,
traversal, scalar, and vector reads do not require this rebuild. Full-text
queries against an uncertified index return a rebuild-required diagnostic;
they never fall through to a silently incomplete indexed result.
The HTTP error keeps `409` and `code: conflict`, with a structured
`full_text_index_rebuild_required` detail containing the index and reason. Its
presence identifies an operator-action-required condition, not a retryable conflict.

Historical snapshots retain their original indexes. Branching or restoring an
old snapshot may therefore require another rebuild on the resulting live branch.
There is no rewrite of historical commits. A rebuild of one branch does not
claim to migrate another branch.

## Design

### Artifact-scoped proof

A completed full build writes one small compatibility certificate inside its
new index UUID directory before the existing staged CreateIndex transaction is
published. The certificate is bounded JSON, using Lance's public object-store
and base-path resolution APIs and native index file inventory. Its directory
mirrors the private `Dataset::indice_files_dir` layout; tests independently
check that native Lance inventory files occupy that directory on source and
shallow-clone datasets, including both base-path forms. Shallow clones
and garbage collection keep their existing ownership rules. The reader checks
the actual object size before a bounded read, without parsing a Lance footer.
It contains a versioned analyzer generation, the
exact index UUID, and a digest of the immutable index details and file inventory.
Mutable table version, coverage, name, and branch location are not provenance.
The certificate is not an authenticity mechanism against a malicious writer.

The supported Lance/analyzer dependencies are pinned explicitly. A guard binds
the audited generation to both manifest pins and resolved Lance, lance-index,
lance-tokenizer, frostem, stop-words, and unicode-normalization versions. Changing
them requires a compatibility audit and either evidence that the generation
remains valid or a new generation. Missing, malformed, mismatched, or unknown
proof refuses full-text use. Storage failures remain storage failures.

Successful verification is cached in Lance's existing bounded, session-local
file metadata cache, without a persistent codec. Its key binds the storage
prefix, dataset URI, resolved certificate path, UUID, generation, artifact digest,
and declared certificate size. Snapshot inventory checks still run before the
lookup. Failures are never cached; a cold read still validates actual object size
and bounded payload bytes. This relies on the same immutable index-file ownership
as Lance, not on detecting out-of-band rewrites of already verified artifacts.

Search checks the actual snapshot-selected index segments for the requested
columns, including full-text predicates through the read-only SDK. Ordinary
queries do not read certificates. All relevant segments must be compatible;
checking only one segment or the latest table writer is insufficient.

### Rebuild and maintenance

The rebuild reuses the existing EnsureIndices staging, first-touch branch fork,
ordered gates, exact recovery identity, and one graph publication. It replaces
all full-text segments for each rebuilt column, including historical index names,
while preserving unrelated indexes. Rebuilding always uses engine-default
English analysis; external custom tokenizer settings are not retained.
Declared full-text indexes are node-only; existing physical edge full-text
indexes are replaced, but edge-property declarations do not create new ones.
Policy is enforced before effects when the embedded host installs a checker,
and actor attribution travels with the same publication. Direct CLI access,
including `--cluster`, does not install server policy; storage permissions govern
that operator access. Unknown physical index kinds are refused before publication,
not guessed. Automatic migration supports engine-created v6/Lance 9–10 inventory
with kind metadata; unsupported legacy/external inventory requires a controlled
export/import or trusted backup, as the operator guide explains.

Append/delete and stable-row-ID compaction preserve the immutable index proof.
Incremental full-text index folding is excluded from ordinary optimize in this
first slice: it can create a new UUID by merging old postings and has no
pre-publication compatibility hook. Planning uses the same foldable-index
predicate as execution and native per-name aggregate scalar coverage, so deferred
full-text tails cannot create phantom recovery participants. Vector per-segment
eligibility is retained because full coverage does not rule out rebalancing. Such coverage is
reported as pending with the explicit rebuild remedy. Other index optimization and compaction
remain available. New unindexed rows remain queryable through Lance's tail
scan; operators use the explicit full rebuild to refresh full-text coverage.
This avoids an inline full-text rebuild or a second provenance/recovery system.
Any other unproven replacement index must pass the same refusal check.

## Invariants

One accepted snapshot drives planning, and one graph publication exposes all
rebuilt tables. First-touch physical effects retain the existing recovery
authority. Indexes remain derived state: no row data or schema identity is
inferred from index names, and a compatibility failure is explicit rather than
a wrong result. Policy, bounded retries, and durable acknowledgements use the
existing writer contract. No custom WAL, migration queue, raw public Lance writer,
or inline full-text rebuild is added.

## Compatibility and reversibility

The new certificate is an additional derived index file, not a graph-format
bump. Uncertified indexes are conservatively refused even if an external builder
happened to use a compatible analyzer. A full rebuild establishes proof from
rows. Old binaries do not enforce this contract and must not read rebuilt
indexes; downgrades require restoring the pre-upgrade backup and old fleet.
Deleting a certificate removes search availability on cold verification, not
rows; a session may retain already verified immutable proof until eviction.
The practical cost is rebuilding each branch that needs search and retaining
backups for rollback.

## Alternatives

- Ship without a gate: reproduces silent missing results.
- Mark the graph or latest dataset version upgraded: unsound for history,
  branch inheritance, and retained old index segments.
- Fork Lance or revert frostem: a much larger maintenance boundary, and the old
  stemmer has an upstream correctness defect.
- Automatic inline rebuilds or a migration service: unnecessary infrastructure
  and unbounded foreground work; the explicit operation is sufficient.
- Certify incremental outputs after publication: creates an additional recovery
  obligation. Leave that optimization for a separately proven upstream hook.

## Evidence and tests

Extend the existing search, maintenance, branching, policy, failpoint, CLI data,
and CLI plane owners. Required cases include incompatible search refusal with
ordinary reads intact; full rebuild restoring changed-stem searches; all-column
replacement; inherited-branch isolation; retained historical refusal; empty data;
policy denial before effects; one publication and recovery after partial effects;
and full-text correctness after ordinary writes and optimize. Certificate tests
cover wrong UUID/generation/artifact inventory and absent or malformed proof.
Mixed healthy/uncertified compound-search legs must name the incompatible index;
placement and cache tests pin native ownership, identity isolation, warm zero-I/O
verification, and repair after an uncached failure. Maintenance recovery includes
a full-text-tail-only sibling that must not enter the planned write set.

The audit used final Lance 11.0.0 source and complete upstream full-text format,
tokenizer, index, maintenance, versioning, branch, and migration documentation.
Local qualification exercised the workspace test graph, the saved Lance 10
artifact regression, genuine `tokio_unstable` deterministic simulations, and
the AWS-enabled server tests. Workspace and simulation-specific Clippy checks
passed with warnings denied. Live S3/Azure qualification and production cutover
remain separate operator work; local tests do not establish those outcomes.

## Rollout

Ship the engine guard and rebuild operation together with the thin CLI and
upgrade instructions. Qualify them before production cutover. No production
migration, deployment, or data change is performed by this implementation task.

## Unresolved questions

None for this slice. Incremental full-text proof propagation is out of scope.

## Decision log

- 2026-08-31: Maintainer accepted explicit rebuilding, old-snapshot full-text
  refusal, and a controlled v11-only cutover, and authorized implementation.
  Artifact-scoped proof and reuse of the existing writer keep that boundary
  enforceable without a Lance fork or migration framework.
- 2026-10-09: An untrained segment, built from no rows by the same builder
  with `train(false)`, carries the analyzer and the same proof. Lance applies
  an analyzer only through a segment, so a declared column with no segment
  searched with a bare tokenizer after a table's first rows, an overwrite or
  the addition of a full-text property. Every writer now declares such a segment in the commit that
  leaves a version without one, and ensure builds postings where no segment
  covers a fragment. The certificate still vouches only for segments the
  engine's builder wrote from rows, all of them or none; merged or remapped
  postings remain out of scope.
- 2026-10-18: The Lance 13.0.0 dependency audit retains analyzer generation
  `lance11.0.0-frostem1.20260821.3-v1`: the generation identifies compatible
  immutable artifacts, not the running Lance release. Against 11.0.0, the
  default simple/English tokenizer construction and filter order are unchanged;
  `lance-tokenizer` adds deferred stream-error handling, while frostem,
  stop-words and Unicode normalization retain their audited versions. The FTS
  posting-format source is unchanged. The resolved-package guard now binds
  that generation to the 13.0.0 Lance family. Genuine predecessor qualification
  must cold-read certified Lance 11 artifacts before any rebuild, retain their
  UUIDs and certificate bytes, and verify indexed and uncovered rows. This
  does not relax refusal of uncertified Lance 10 artifacts or qualify arbitrary
  rollback across a different analyzer generation.
- 2026-11-15: A property may declare an analyzer profile
  (docs/rfcs/2026-11-07-gq-3.md, section 4). Its segments are built with the
  profile's explicit parameters, and a format-2 certificate records the
  field's analyzer fingerprint beside the generation; verification compares it
  with the accepted schema's, so a certificate of another analysis refuses.
  Edition 2's analysis keeps format 1. Declaring or changing a profile
  replaces the column's segments in the schema apply's publication by an
  untrained segment of the new analysis; the explicit rebuild and the
  reconciler build postings with the declared profile.
- 2026-12-02: Lance 15.0.0 replaces its default English stop-word list with
  one that keeps negation (`not`, `no`, `nor`). No analyzer profile takes
  Lance's default list: `english_v1` passes its own list explicitly, so it
  still removes those words, and the measured fingerprints of every profile
  are unchanged under Lance 15, so existing format-2 certificates still
  qualify and no rebuild is required. Edition 2's format-1 generation is not
  bumped: those certificates already never qualify an index for a profile.

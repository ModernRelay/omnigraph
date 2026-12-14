# OmniGraph RFCs

RFCs are durable decision records for changes that are costly to reverse or
wide enough that implementation review alone cannot establish the right shape.
All formal RFCs live in this directory and use one lifecycle, one metadata
schema, and one number namespace. `track` records where a proposal came from;
it does not change the review or acceptance rules.

The architectural invariants remain the hard boundary for every change. An RFC
explains why a particular design is worth its long-term liability and records
the evidence behind the decision; it cannot waive
[the invariants or deny-list](../dev/invariants.md).

## When an RFC is required

Write an RFC before implementing:

- a new query, schema, CLI, HTTP, or SDK contract;
- an on-disk format, wire format, recovery protocol, or compatibility change;
- a new storage substrate or dependency that constrains future architecture;
- a cross-cutting correctness, authorization, or operational boundary; or
- an exception to a deny-list item or another hard-to-reverse choice.

Routine bug fixes, narrow refactors, dependency maintenance, and documentation
corrections normally do not need an RFC. If the code can land safely and be
reverted cheaply without committing the project to a lasting contract, an
issue and implementation PR are usually enough.

## File and heading format

- Filename: `YYYY-MM-DD-kebab-title.md`. The date is the day drafting started
  and equals the `created` frontmatter field. The author chooses it alone; no
  registry, issue, or PR has to allocate anything first.
- Heading: `# RFC: Title`.
- The RFC id is the filename without `.md`. A reference is a link whose text
  is the RFC title and whose target is the canonical RFC filename.
- `0000-template.md` is reserved and is not an RFC.
- Two RFCs may share a date; their slugs differ. Two RFCs never share a slug
  on the same day. A retitled RFC keeps its filename; the decision log records
  the new title.
- Do not create `pre-merge`, `final`, `v2`, `internal`, or review-ledger copies.
  Revise the canonical file; preserve meaningful changes in its decision log.

### Numbered RFCs 0001 to 0068

RFCs 0001 to 0068 use `NNNN-kebab-title.md`, the heading
`# RFC NNNN: Title`, and the reference label `RFC NNNN`. That namespace is
closed at 0068: no new number is allocated, and `scripts/check-docs.py`
rejects any numbered filename outside the allocated and reserved numbers it
lists. Numbers reserved by PRs that were open
when the namespace closed (0047 and 0048 by PR #606, 0047 carried on by
PR #791 and 0048 by PR #793 until its content was folded into the
[GQ 3 RFC](2026-11-07-gq-3.md) on 2026-11-07, leaving 0048 unused; 0050 by the
`rfc/0050-engine-crate-topology` branch; 0056 by PR #670; 0059 by PR #675;
0060 by PR #677; 0067 and 0068 by PR #725) may still land under their
reserved numbers. Every other gap
is historical and is never reused or backfilled.

The numbered scheme allocated an identifier only at merge, so every draft
carried a working number that went stale whenever another RFC merged first,
and the rename touched the filename, frontmatter, heading, registry row, and
every reference. A date the author owns removes the allocation step.

## Required frontmatter

Every RFC uses exactly this schema:

```yaml
---
rfc: "2026-09-15-short-descriptive-title"
title: "Short descriptive title"
track: maintainer
status: draft
implementation: not-started
authors:
  - Name or handle
created: 2026-09-15
updated: 2026-09-15
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---
```

Field rules:

- `rfc` is the RFC id: the filename without `.md`. Numbered RFCs keep their
  four-digit string.
- `title` matches the heading text.
- `track` is `public` or `maintainer`; both follow the same lifecycle.
- `status` is one of `draft`, `accepted`, `rejected`, or `superseded`.
- `implementation` is one of `not-started`, `in-progress`, `partial`,
  `complete`, `removed`, or `n/a`.
- `authors` is a non-empty list.
- `created` and `updated` use `YYYY-MM-DD`; `created` equals the filename's
  date prefix.
- `discussion` is a durable issue/PR URL or `null`.
- `supersedes` and `superseded_by` contain RFC ids as quoted strings. Update
  both sides when the relationship applies to the whole decision.
- `blocked_on` contains concrete evidence or dependency gates. Research being
  blocked is not a lifecycle status; it is a draft with a non-empty list.

Frontmatter is the only status and date authority. Do not repeat it in a table
or a hand-written `Status`, `Date`, `Author track`, or `Implementation` field.
The body may contain a dated disposition or implementation note when it adds
context rather than restating metadata.

## Lifecycle

```text
draft ──maintainer decision──▶ accepted ──accepted replacement──▶ superseded
  ├──maintainer decision──▶ rejected
  └──maintainer-approved draft replacement────────────────────▶ superseded
```

- **Draft**: under design and review. A draft may live on the main branch so
  review and evidence have one durable home, but merge alone does not accept
  it. Product behavior must not claim authority from a draft.
- **Accepted**: maintainers approved the decision and its stated boundaries.
  Implementation status moves independently as work lands.
- **Rejected**: the decision was not adopted. Keep the record and concise
  rationale; use `removed` if an experiment shipped and was later deleted,
  otherwise `n/a` or `not-started` as appropriate.
- **Superseded**: another RFC owns the current decision or proposal. Link both directions
  and keep the old rationale intact.

A maintainer may consolidate or replace an unaccepted draft with another draft
and mark the previous draft `superseded`. This transfers the proposal's ownership,
not acceptance or implementation authority; the disposition must say that the
replacement is still a draft. Reserve `rejected` for a decision not to adopt the
proposal, rather than merely moving its continuing design into a replacement.
An accepted RFC remains authoritative until its replacement is accepted: a draft
cannot retire an accepted contract. Record reciprocal supersession metadata only
when that disposition takes effect.

Acceptance requires all invariants, compatibility consequences, operational
boundaries, and owned evidence gates to be explicit. A blocker owned by another
RFC does not block an independently reviewable decision, but hidden shared
dependencies do.

## Process

1. Copy [the template](0000-template.md) to `YYYY-MM-DD-kebab-title.md`, dated
   the day drafting starts.
2. Set every frontmatter field and open a PR in `draft` status.
3. Review the problem, user/operational behavior, invariants, substrate
   alignment, compatibility, evidence, alternatives, and rollout.
4. Record material review outcomes in the RFC's decision log. Do not maintain a
   separate review ledger. A post-merge amendment rewrites the body sentences
   it changes and its Decision-log entry names each sentence it supersedes, so
   the body alone stays current.
5. A maintainer decision changes the lifecycle to `accepted` or `rejected`.
6. Implementation PRs link the accepted RFC and update `implementation` plus
   any durable evidence or support boundary in the canonical file.
7. A later incompatible decision gets a new RFC and supersedes the old one.
8. An accepted RFC that replaces only part of an earlier RFC keeps that RFC's
   status. Its PR adds a `> **RFC NNNN disposition:**` note under the earlier
   RFC's title: what changed, `Historical:` sections, `Current:` remainder.

For Lance-dependent work, follow [the Lance reading protocol](../dev/lance.md)
and record the exact upstream version and surfaces reviewed. For test planning,
extend existing owners according to [the test map](../dev/testing.md).

## Registry

This table is the human index for the canonical RFC corpus. The first column
links the canonical file; its text is the number for numbered RFCs and the
`created` date for dated ones. Rows are in creation order: numbered RFCs first,
then dated RFCs by date.

| RFC | Decision | Track | Status | Implementation |
|---|---|---|---|---|
| [0001](0001-fragment-adopt-branch-merge.md) | Branch merge by fragment adoption | maintainer | draft | not-started |
| [0002](0002-config-cli-architecture.md) | Config and CLI architecture | maintainer | superseded | partial |
| [0003](0003-mcp-server-surface.md) | MCP server surface | maintainer | draft | partial |
| [0004](0004-cluster-graph-schema-apply.md) | Cluster graph and schema apply | maintainer | accepted | complete |
| [0005](0005-server-cluster-boot.md) | Server boot from cluster state | maintainer | accepted | partial |
| [0006](0006-object-storage-cluster-roots.md) | Object-storage cluster roots | maintainer | accepted | complete |
| [0007](0007-operator-config.md) | Per-operator configuration | maintainer | accepted | complete |
| [0008](0008-retire-omnigraph-yaml.md) | Retire `omnigraph.yaml` | maintainer | accepted | complete |
| [0009](0009-unified-access-paths.md) | Unified embedded and remote access paths | maintainer | accepted | complete |
| [0010](0010-cli-planes.md) | Explicit CLI planes | maintainer | superseded | partial |
| [0011](0011-cli-addressing-and-config.md) | CLI addressing and configuration | maintainer | accepted | complete |
| [0012](0012-embedding-provider-config.md) | Provider-independent embedding configuration | maintainer | accepted | complete |
| [0013](0013-write-path-latency.md) | Write-path latency and bounded history cost | maintainer | superseded | partial |
| [0015](0015-ingest-embeddings.md) | Ingest-time `@embed` reconciliation | maintainer | draft | not-started |
| [0018](0018-ingest-wal.md) | Streaming-ingest WAL on Lance MemWAL | maintainer | rejected | removed |
| [0019](0019-heads-and-fences.md) | Heads and fences | maintainer | superseded | partial |
| [0022](0022-unified-write-path.md) | Unified graph-write protocol | maintainer | accepted | complete |
| [0023](0023-key-conflict-fencing.md) | Substrate-native key-conflict fencing | maintainer | accepted | complete |
| [0024](0024-durable-table-heads.md) | Durable table heads | maintainer | draft | not-started |
| [0025](0025-checkpoint-retention.md) | Checkpoint-pinned retention | maintainer | draft | not-started |
| [0026](0026-memwal-streaming-ingest.md) | MemWAL streaming ingest | maintainer | rejected | removed |
| [0027](0027-lineage-merge-deltas.md) | Lineage-based merge deltas | maintainer | draft | not-started |
| [0028](0028-stable-schema-identity.md) | Stable schema identity and table incarnation | maintainer | accepted | complete |
| [0029](0029-azure-blob-storage.md) | Native Azure Blob storage | public | accepted | in-progress |
| [0030](0030-cdc-time-travel.md) | Graph diffs, change feeds and retained history | maintainer | accepted | partial |
| [0031](0031-comparative-cost-harness.md) | Comparative cost harness | maintainer | draft | not-started |
| [0032](0032-adversarial-correctness-harness.md) | Adversarial correctness harness | maintainer | draft | not-started |
| [0033](0033-blob-management.md) | Blob management | maintainer | accepted | partial |
| [0034](0034-durable-recovery-authority.md) | Durable recovery authority and outcomes | maintainer | superseded | not-started |
| [0035](0035-served-operation-ownership.md) | Served operation ownership | maintainer | superseded | not-started |
| [0036](0036-atomic-runtime-activation.md) | Atomic runtime activation and graph availability supervision | maintainer | superseded | not-started |
| [0037](0037-deterministic-simulation-harness.md) | Deterministic simulation harness | public | accepted | in-progress |
| [0038](0038-typed-storage-failures.md) | Typed storage failures | public | accepted | complete |
| [0039](0039-end-to-end-benchmark.md) | The end-to-end benchmark | public | accepted | in-progress |
| [0040](0040-system-column-namespace.md) | System column namespace | public | accepted | in-progress |
| [0041](0041-inline-stored-queries.md) | Inline and stored queries | maintainer | accepted | partial |
| [0042](0042-incarnation-suffixed-branch-refs.md) | Incarnation-suffixed native branch refs | maintainer | accepted | complete |
| [0043](0043-full-text-index-compatibility.md) | Full-text index compatibility and explicit rebuild | maintainer | accepted | complete |
| [0044](0044-edge-keys.md) | Edge keys: derived edge identity | maintainer | draft | in-progress |
| [0045](0045-gq-logic-tests.md) | GQ logic tests | maintainer | draft | partial |
| [0046](0046-index-status.md) | Read-only index status | maintainer | draft | partial |
| [0047](0047-search-plan-truth.md) | Search plan validation and result guarantees | public | draft | in-progress |
| [0049](0049-control-plane-seams.md) | Control-plane seams: observe, readiness witness, bounded shutdown | maintainer | accepted | partial |
| [0051](0051-json-output-via-arrow.md) | JSON output via Arrow | maintainer | draft | partial |
| [0052](0052-managed-control-plane-cli.md) | Managed control-plane CLI | maintainer | accepted | complete |
| [0053](0053-offline-data-token-verification.md) | Offline data-token verification | maintainer | accepted | complete |
| [0054](0054-default-actor-provenance.md) | Default graph actor provenance | maintainer | rejected | removed |
| [0055](0055-gq-branch-statements.md) | Branch statements in GQ | maintainer | draft | in-progress |
| [0057](0057-bounded-merge-preparation.md) | Accepted-context reuse and bounded merge preparation | maintainer | accepted | in-progress |
| [0058](0058-retained-merged-ancestry.md) | Retained merged ancestry | maintainer | draft | not-started |
| [0059](0059-config-cli-coherency.md) | Named targets and CLI coherency | maintainer | accepted | complete |
| [0061](0061-managed-cluster-lifecycle.md) | Managed cluster lifecycle and config preparation | maintainer | accepted | complete |
| [0062](0062-manifest-version-clock.md) | Manifest version as the table registration clock | maintainer | draft | in-progress |
| [0063](0063-self-contained-branch-lineage.md) | Self-contained branch lineage | maintainer | draft | in-progress |
| [0064](0064-explicit-storage-upgrades.md) | Explicit storage upgrades | maintainer | accepted | in-progress |
| [0065](0065-isolated-branch-merge-publication.md) | Isolated branch merge publication | maintainer | superseded | not-started |
| [0066](0066-one-seam-type.md) | One seam type for test-time behavior substitution | maintainer | draft | in-progress |
| [0067](0067-detached-table-commits.md) | Detached table commits | maintainer | accepted | complete |
| [0068](0068-graph-commit-record.md) | Graph commit record | maintainer | draft | not-started |
| [2026-09-09](2026-09-09-identity-credentials-and-applied-policy.md) | Identity credentials and applied policy authorization | maintainer | accepted | complete |
| [2026-09-10](2026-09-10-server-lifecycle-and-online-deployment.md) | Server lifecycle and online deployment | maintainer | superseded | not-started |
| [2026-09-14](2026-09-14-compatibility-surfaces.md) | Compatibility surfaces | maintainer | draft | not-started |
| [2026-09-16](2026-09-16-session-settings.md) | Session settings | maintainer | draft | in-progress |
| [2026-09-18](2026-09-18-shared-schema-gate.md) | Shared schema gate and the write critical section | maintainer | accepted | complete |
| [2026-09-21](2026-09-21-detached-only-tables.md) | Detached-only tables | maintainer | accepted | in-progress |
| [2026-09-24](2026-09-24-shared-expression-model.md) | Shared expression model | maintainer | draft | in-progress |
| [2026-09-26](2026-09-26-self-contained-server-testing.md) | Self-contained server testing with GQT and DST | maintainer | draft | not-started |
| [2026-09-29](2026-09-29-server-runtime-and-online-deployment.md) | Server runtime and online deployment | maintainer | accepted | in-progress |
| [2026-09-30](2026-09-30-typed-edge-alternation.md) | Typed edge alternation and bounded wildcard traversal | maintainer | accepted | complete |
| [2026-09-30](2026-09-30-v012-http-admission.md) | HTTP contract admission | maintainer | accepted | complete |
| [2026-09-30](2026-09-30-exact-merge-receipts.md) | Exact merge receipts | maintainer | accepted | complete |
| [2026-09-30](2026-09-30-owned-server-operations.md) | Owned server operations | maintainer | accepted | complete |
| [2026-09-30](2026-09-30-schema-contract-in-manifest.md) | Schema contract in the manifest | maintainer | draft | in-progress |
| [2026-10-01](2026-10-01-engine-settlement-and-resource-bounds.md) | Engine settlement and resource bounds | maintainer | accepted | partial |
| [2026-10-08](2026-10-08-index-facts-as-planner-input.md) | Index facts as planner input | maintainer | accepted | complete |
| [2026-10-10](2026-10-10-unpublished-graph-commits.md) | Unpublished graph commits | maintainer | accepted | partial |
| [2026-10-10](2026-10-10-merge-base-block-registry.md) | Block registry for merge base lookup | maintainer | draft | in-progress |
| [2026-10-11](2026-10-11-unattached-graph-branches.md) | Unattached graph branches | maintainer | draft | not-started |
| [2026-10-15](2026-10-15-bulk-load-as-a-query-plan.md) | Bulk load as a query plan | maintainer | draft | partial |
| [2026-10-16](2026-10-16-engine-catalogue.md) | Engine catalogue | maintainer | draft | in-progress |
| [2026-10-16](2026-10-16-graph-access-serving-and-cross-process-writes.md) | Graph access and cross-process writes | maintainer | accepted | in-progress |
| [2026-10-19](2026-10-19-http-api-conventions.md) | HTTP API conventions | maintainer | accepted | complete |
| [2026-10-19](2026-10-19-storage-outcomes-and-restartable-ownership.md) | Storage outcomes per operation and restartable ownership | maintainer | accepted | in-progress |
| [2026-10-20](2026-10-20-operator-connections-and-credential-providers.md) | Operator profiles and credential providers | maintainer | draft | in-progress |
| [2026-10-26](2026-10-26-change-discovery-by-fragment-identity.md) | Change discovery by fragment and row identity | maintainer | draft | in-progress |
| [2026-11-07](2026-11-07-gq-3.md) | GQ 3: the language, its search contracts, one break and the programme | maintainer | draft | in-progress |
| [2026-10-29](2026-10-29-remote-optimize-through-the-serving-owner.md) | Remote optimize through the serving owner | maintainer | accepted | in-progress |
| [2026-11-09](2026-11-09-writer-epoch-fence.md) | Writer epoch fence on the branch manifest | maintainer | draft | in-progress |
| [2026-11-10](2026-11-10-writes-carried-over-row-preserving-publications.md) | Writes carried over row-preserving publications | maintainer | draft | in-progress |
| [2026-11-10](2026-11-10-graph-shallow-clone.md) | Graph shallow clone | maintainer | draft | in-progress |
| [2026-11-19](2026-11-19-branch-row-in-the-catalog.md) | Branch existence in the catalog | maintainer | draft | not-started |
| [2026-11-25](2026-11-25-organization-m2m-applications.md) | Organization M2M applications in the CLI | maintainer | draft | in-progress |
| [2026-11-26](2026-11-26-graph-writes-through-one-log.md) | Graph writes through one log: WAL, group commit, memtable | maintainer | draft | not-started |
| [2026-11-29](2026-11-29-server-state-transitions-and-recovery.md) | Server state transitions and recovery | maintainer | accepted | complete |
| [2026-12-01](2026-12-01-lean-harness-for-the-gq-core.md) | A Lean harness for the GQ core | maintainer | draft | in-progress |
| [2026-12-02](2026-12-02-infrastructure-for-specialized-storage-formats.md) | Infrastructure for specialized storage formats: the catalog writer | maintainer | draft | in-progress |
| [2026-12-13](2026-12-13-rust-package-publication.md) | Rust package publication | maintainer | draft | not-started |
| [2026-12-14](2026-12-14-remote-load-checks.md) | Remote load checks | maintainer | draft | in-progress |

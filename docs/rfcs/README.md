# Omnigraph RFCs

Find a proposal and its implementation status in the [registry](#registry).
To propose a change, start with the [RFC template](0000-template.md).
Public and maintainer proposals follow the same review and acceptance rules.

## When an RFC is required

Write an RFC before committing the project to any of these choices.

- A new query, schema, CLI, HTTP or SDK contract
- An on-disk or wire format, recovery protocol or compatibility change
- A storage substrate or dependency that constrains future architecture
- A cross-cutting correctness, authorization or operational boundary
- A proposed change to the deny-list or another hard-to-reverse decision

The [invariants and deny-list](../dev/invariants.md) apply to every RFC.
An issue and implementation PR usually cover a routine fix, refactor,
dependency update or documentation correction that can be reverted cheaply.

## File and heading format

Name the file `YYYY-MM-DD-kebab-title.md` using the date drafting starts.
The filename without `.md` is the RFC ID. Authors can start on the same day
with different slugs. Use `# RFC: Title` as the heading and link to the file
by title. If the title changes, keep the file and record the change in its
decision log. Revise the same file throughout review and implementation.

### Numbered RFCs 0001 to 0068

Earlier RFCs keep their `NNNN-kebab-title.md` filenames, `# RFC NNNN: Title`
headings and `RFC NNNN` reference labels. The numbered series closed at
0068. Only proposals with existing reservations may still use those numbers.
The [documentation checker](../../scripts/check-docs.py) lists the allocated
and reserved numbers. All new proposals use dated IDs.

## Required frontmatter

Copy the YAML block from the [template](0000-template.md). Use its keys and
list syntax. The registry mirrors this metadata. In the body, explain a
disposition or implementation result only when it adds context.

| Field | Value |
|---|---|
| `rfc`, `title` | Filename without `.md` and the title from the heading. Keep four-digit RFC IDs quoted. |
| `track` | `public` or `maintainer`, according to where the proposal originated. |
| `status` | `draft`, `accepted`, `rejected` or `superseded`. See the [lifecycle](#lifecycle). |
| `implementation` | `not-started`, `in-progress`, `partial`, `complete`, `removed` or `n/a`. |
| `authors` | A non-empty list of names or handles. |
| `created`, `updated` | Dates in `YYYY-MM-DD` form. For dated RFCs, `created` matches the filename. |
| `discussion` | A durable issue or PR URL, or `null`. |
| `supersedes`, `superseded_by` | Lists of quoted RFC IDs. Record both directions when one decision replaces another in full. |
| `blocked_on` | The evidence or dependency still needed. A proposal awaiting evidence stays `draft` until the maintainers decide it. |

## Lifecycle

| Status | Meaning |
|---|---|
| `draft` | Under review. Merging a draft gives it a durable home. Product behavior needs an accepted decision. |
| `accepted` | Maintainers approved the decision and its boundaries. Track implementation separately as work lands. |
| `rejected` | Maintainers declined the proposal. Keep the reason. Set implementation to `removed` for a withdrawn experiment, or `n/a` or `not-started` as appropriate. |
| `superseded` | Another RFC owns the decision or proposal. Link the two records and keep the earlier rationale. |

A maintainer can replace one draft with another. The earlier disposition
must say that the replacement is still a draft. An accepted RFC remains
authoritative until maintainers accept its replacement. Update both RFCs’
supersession fields when the replacement takes effect.

For acceptance, identify the affected invariants, compatibility consequences,
operational boundaries and evidence gates. Record shared dependencies and
which RFC owns them so reviewers can judge each decision independently.

## Process

1. Copy [the template](0000-template.md) to `YYYY-MM-DD-kebab-title.md`, dated
   the day drafting starts.
2. Fill in the frontmatter, add the matching [registry row](#registry) and
   open a PR with the RFC in `draft` status.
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

List numbered RFCs first, then dated RFCs in creation order. Link each RFC
by its number or creation date. Keep its title, track, status and implementation
in sync with the frontmatter.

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
| [2026-10-29](2026-10-29-remote-optimize-through-the-serving-owner.md) | Remote optimize through the serving owner | maintainer | accepted | in-progress |
| [2026-11-09](2026-11-09-writer-epoch-fence.md) | Writer epoch fence on the branch manifest | maintainer | draft | in-progress |
| [2026-11-10](2026-11-10-writes-carried-over-row-preserving-publications.md) | Writes carried over row-preserving publications | maintainer | draft | in-progress |
| [2026-11-10](2026-11-10-graph-shallow-clone.md) | Graph shallow clone | maintainer | draft | in-progress |
| [2026-11-19](2026-11-19-branch-row-in-the-catalog.md) | Branch existence in the catalog | maintainer | draft | not-started |
| [2026-11-25](2026-11-25-organization-m2m-applications.md) | Organization M2M applications in the CLI | maintainer | draft | in-progress |
| [2026-11-26](2026-11-26-graph-writes-through-one-log.md) | Graph writes through one log: WAL, group commit, memtable | maintainer | draft | not-started |
| [2026-11-29](2026-11-29-server-state-transitions-and-recovery.md) | Server state transitions and recovery | maintainer | accepted | complete |
| [2026-12-02](2026-12-02-infrastructure-for-specialized-storage-formats.md) | Infrastructure for specialized storage formats: the catalog writer | maintainer | draft | in-progress |

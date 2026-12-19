# Omnigraph ADRs

An architecture decision record (ADR) is a short, permanent record of one
decision: the problem, what was chosen, the options that were not chosen and
why, and what follows from the choice. A proposal is written and reviewed as an
[RFC](../rfcs/README.md). When the RFC is decided, an ADR replaces it.

An ADR records a decision as it was made. **It is never edited, by a person or
an agent**, and it does not describe current behavior: that is in
[the contract](../dev/contract.md), the guides and the code. To change a
decision, propose a new RFC. When that RFC is decided, its ADR names the decision
it replaces, and the index below changes the status of the old one. The old page
stays as it is.

## When an ADR is written

- An accepted RFC is built. Its ADR replaces it.
- An RFC is rejected, or replaced by another proposal. Its ADR records why. If
  nothing in it is worth keeping, the RFC is deleted with no ADR.
- A decision too small for an RFC, but costly to forget, can get an ADR
  directly. It is reviewed in its pull request.

The pull request that adds an ADR deletes the RFC it came from. It also
updates every link and citation elsewhere that pointed at the RFC, and
regenerates documentation built from them, such as `openapi.json`; it changes
no behavior. A citation of a line in the RFC's text links that line at a pinned
revision. The RFC's full text stays in Git: `git log -- docs/rfcs/<same filename>`. The pull request that
writes the ADR for a draft is the maintainer decision on it, so a draft that
shipped is recorded as `accepted`.

## File and heading format

- An ADR keeps the id of the RFC it came from: `NNNN-kebab-title.md` for RFCs
  0001 to 0068, `YYYY-MM-DD-kebab-title.md` for the others. An ADR with no RFC is
  dated the day it was written. An id is never in both `docs/rfcs/` and
  `docs/adr/`.
- Heading: `# ADR NNNN: Title` for a numbered ADR, `# ADR: Title` for a dated
  one. Cite an ADR as `ADR NNNN`, or by its title.

## Template

```markdown
# ADR NNNN: Title

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** YYYY-MM-DD, as RFC NNNN
- **Outcome:** accepted and shipped.

## Context

The problem, and what forced a choice.

## Proposal

Only for a proposal that was not adopted: what it proposed.

## Decision

What was chosen. For a proposal that was not adopted: why it lost, and what
replaced it.

## Alternatives

- **An option that was not chosen.** Why it lost.

## Consequences

What the decision costs, what it rules out, and what it left out.
```

- Keep the sections in this order. Leave out Proposal when the proposal was
  adopted.
- Write what was decided then, not how the code works now. Leave out plans,
  evidence, measurements and review history. One or two pages is enough.
- Cite another ADR or RFC by its number or title, with no link to a repository
  file. A linked file can move, and the page cannot follow it.
- Open an issue for anything that was left unbuilt and is still wanted, and name
  it under Consequences.

## Seal

Each row of the index carries the page's seal, the first 16 hex digits of the
SHA-256 of its bytes: `shasum -a 256 <file> | cut -c1-16`. `scripts/check-docs.py`
refuses a page that no longer matches its seal or does not follow the template.
When a later decision replaces an ADR, change its status in the index. The page
stays as it is.

## Index

Rows are in id order: numbered ADRs first, then dated ADRs by date. The status is
the decision's current status. Implementation says how much of it was built.

| ADR | Decision | Status | Implementation | Seal |
|---|---|---|---|---|
| [0002](0002-config-cli-architecture.md) | Config and CLI architecture | superseded | partial | `a50dabeb9dd055f7` |
| [0003](0003-mcp-server-surface.md) | MCP server surface | accepted | complete | `6fd3ecc0c6b96d3e` |
| [0004](0004-cluster-graph-schema-apply.md) | Cluster graph and schema apply | accepted | complete | `d079267aecd3212f` |
| [0005](0005-server-cluster-boot.md) | Server boot from cluster state | accepted | complete | `e0c51b28b294bc27` |
| [0006](0006-object-storage-cluster-roots.md) | Object-storage cluster roots | accepted | complete | `d9b35128f814f508` |
| [0007](0007-operator-config.md) | Per-operator configuration | accepted | complete | `4c5156e540ed7f4a` |
| [0008](0008-retire-omnigraph-yaml.md) | Retire `omnigraph.yaml` | accepted | complete | `a8d3470d95f3e110` |
| [0009](0009-unified-access-paths.md) | Unified embedded and remote access paths | accepted | complete | `8bbc171eb37f3528` |
| [0010](0010-cli-planes.md) | Explicit CLI planes | superseded | partial | `3aeaf18d9638b064` |
| [0011](0011-cli-addressing-and-config.md) | CLI addressing and configuration | accepted | complete | `89791f5f0f2dd2f5` |
| [0012](0012-embedding-provider-config.md) | Provider-independent embedding configuration | accepted | complete | `846b6d13362824a0` |
| [0013](0013-write-path-latency.md) | Write-path latency and bounded history cost | superseded | partial | `844fb5a22e749ef0` |
| [0018](0018-ingest-wal.md) | Streaming-ingest WAL on Lance MemWAL | rejected | removed | `d5d9cfa7f038f2a0` |
| [0019](0019-heads-and-fences.md) | Heads and fences | superseded | partial | `1a0bb7670c8c2f76` |
| [0022](0022-unified-write-path.md) | Unified graph-write protocol | accepted | complete | `dadf1141af85c6dc` |
| [0023](0023-key-conflict-fencing.md) | Substrate-native key-conflict fencing | accepted | complete | `8dd21e04f9f70d5d` |
| [0024](0024-durable-table-heads.md) | Durable table heads | rejected | not-started | `9085427bb49a9fea` |
| [0025](0025-checkpoint-retention.md) | Checkpoint-pinned retention | rejected | not-started | `db8b96a399cd7a84` |
| [0026](0026-memwal-streaming-ingest.md) | MemWAL streaming ingest | rejected | removed | `59816a45a25e8a33` |
| [0027](0027-lineage-merge-deltas.md) | Lineage-based merge deltas | accepted | complete | `d9c45d1a732aa5af` |
| [0028](0028-stable-schema-identity.md) | Stable schema identity and table incarnation | accepted | complete | `812b46406e7faee9` |
| [0029](0029-azure-blob-storage.md) | Native Azure Blob storage | accepted | partial | `e5804f819c76e068` |
| [0030](0030-cdc-time-travel.md) | Graph diffs, change feeds and retained history | accepted | partial | `bd2f455f8e8fc863` |
| [0033](0033-blob-management.md) | Blob management | accepted | partial | `14cda9909752a324` |
| [0034](0034-durable-recovery-authority.md) | Durable recovery authority and outcomes | superseded | not-started | `305b8de27936f337` |
| [0035](0035-served-operation-ownership.md) | Served operation ownership | superseded | not-started | `274e60cd97cd97ff` |
| [0036](0036-atomic-runtime-activation.md) | Atomic runtime activation and graph availability supervision | superseded | not-started | `bd6ce193dfe04006` |
| [0037](0037-deterministic-simulation-harness.md) | Deterministic simulation harness | accepted | partial | `7d9fdc4dda97017f` |
| [0038](0038-typed-storage-failures.md) | Typed storage failures | accepted | complete | `0f513af6d0639b19` |
| [0039](0039-end-to-end-benchmark.md) | The end-to-end benchmark | accepted | partial | `55eecdabdd7e3c09` |
| [0040](0040-system-column-namespace.md) | System column namespace | accepted | complete | `952a04d7e287d09f` |
| [0041](0041-inline-stored-queries.md) | Inline and stored queries | accepted | partial | `9589aec03a49e5fc` |
| [0042](0042-incarnation-suffixed-branch-refs.md) | Incarnation-suffixed native branch refs | accepted | complete | `d036718e76658d9f` |
| [0043](0043-full-text-index-compatibility.md) | Full-text index compatibility and explicit rebuild | accepted | complete | `328e855eeabb5c94` |
| [0044](0044-edge-keys.md) | Edge keys: derived edge identity | accepted | complete | `909beabb28bd65dc` |
| [0045](0045-gq-logic-tests.md) | GQ logic tests | accepted | partial | `593b9624307b8c3f` |
| [0046](0046-index-status.md) | Read-only index status | accepted | partial | `ff147a01a1b21d81` |
| [0047](0047-search-plan-truth.md) | Search plan validation and result guarantees | accepted | complete | `65e73eeafe745fa7` |
| [0049](0049-control-plane-seams.md) | Control-plane seams: observe, readiness witness, bounded shutdown | accepted | complete | `99817fa97a86bf59` |
| [0051](0051-json-output-via-arrow.md) | JSON output via Arrow | accepted | partial | `d8ed925aa6c3cd05` |
| [0052](0052-managed-control-plane-cli.md) | Managed control-plane CLI | accepted | complete | `429723bc1426b432` |
| [0053](0053-offline-data-token-verification.md) | Offline data-token verification | accepted | complete | `2533d52004228c2e` |
| [0054](0054-default-actor-provenance.md) | Default graph actor provenance | rejected | removed | `e6ab84975d5eda86` |
| [0055](0055-gq-branch-statements.md) | Branch statements in GQ | accepted | complete | `51dc57c1b6debdc4` |
| [0057](0057-bounded-merge-preparation.md) | Accepted-context reuse and bounded merge preparation | accepted | partial | `6207dcb257fa14eb` |
| [0059](0059-config-cli-coherency.md) | Named targets and CLI coherency | accepted | complete | `8760ecb7cc635966` |
| [0061](0061-managed-cluster-lifecycle.md) | Managed cluster lifecycle and config preparation | accepted | complete | `da5e5509fb321320` |
| [0062](0062-manifest-version-clock.md) | Manifest version as the table registration clock | accepted | complete | `cd1505f41fecde92` |
| [0063](0063-self-contained-branch-lineage.md) | Self-contained branch lineage | superseded | partial | `aa04ebd31ed76183` |
| [0064](0064-explicit-storage-upgrades.md) | Explicit storage upgrades | superseded | removed | `2708255f6cc6e920` |
| [0065](0065-isolated-branch-merge-publication.md) | Isolated branch merge publication | superseded | not-started | `98ff65fd3b53c846` |
| [0066](0066-one-seam-type.md) | One seam type for test-time behavior substitution | accepted | complete | `93e8c60b49cf036f` |
| [0067](0067-detached-table-commits.md) | Detached table commits | accepted | complete | `674820295eeae9fe` |
| [0068](0068-graph-commit-record.md) | Graph commit record | superseded | partial | `68d477637eefca84` |
| [2026-09-09](2026-09-09-identity-credentials-and-applied-policy.md) | Identity credentials and applied policy authorization | accepted | complete | `99d0aebba8b71a92` |
| [2026-09-10](2026-09-10-server-lifecycle-and-online-deployment.md) | Server lifecycle and online deployment | superseded | not-started | `de9640f735cc9849` |
| [2026-09-16](2026-09-16-session-settings.md) | Session settings | accepted | complete | `2ad2576c2faf00a4` |
| [2026-09-18](2026-09-18-shared-schema-gate.md) | Shared schema gate and the write critical section | accepted | complete | `e4f7a2bb0061387d` |
| [2026-09-21](2026-09-21-detached-only-tables.md) | Detached-only tables | accepted | complete | `a4b01dfe88056924` |
| [2026-09-24](2026-09-24-shared-expression-model.md) | Shared expression model | accepted | complete | `b8d4a105bac6cc11` |
| [2026-09-26](2026-09-26-self-contained-server-testing.md) | Self-contained server testing with GQT and DST | rejected | not-started | `c75a5dd730f7c92a` |
| [2026-09-29](2026-09-29-server-runtime-and-online-deployment.md) | Server runtime and online deployment | accepted | partial | `a8eec7f5b5d71c10` |
| [2026-09-30](2026-09-30-exact-merge-receipts.md) | Exact merge receipts | accepted | complete | `cc435127c8a07e7c` |
| [2026-09-30](2026-09-30-owned-server-operations.md) | Owned server operations | accepted | complete | `4eaf6f70f8c1dbf5` |
| [2026-09-30](2026-09-30-schema-contract-in-manifest.md) | Schema contract in the manifest | accepted | complete | `9cd4890c3b5d67b6` |
| [2026-09-30](2026-09-30-typed-edge-alternation.md) | Typed edge alternation and bounded wildcard traversal | accepted | complete | `bd7d7cc9d389b5ae` |
| [2026-09-30](2026-09-30-v012-http-admission.md) | HTTP contract admission | accepted | complete | `44e77dbe5e00cfa1` |
| [2026-10-01](2026-10-01-engine-settlement-and-resource-bounds.md) | Engine settlement and resource bounds | accepted | partial | `f6d5df674d530e25` |
| [2026-10-08](2026-10-08-index-facts-as-planner-input.md) | Index facts as planner input | accepted | complete | `5ee0131de32af402` |
| [2026-10-10](2026-10-10-merge-base-block-registry.md) | Block registry for merge base lookup | accepted | complete | `5e959b608e51750c` |
| [2026-10-10](2026-10-10-unpublished-graph-commits.md) | Unpublished graph commits | accepted | complete | `aa700876a7a088c2` |
| [2026-10-11](2026-10-11-unattached-graph-branches.md) | Unattached graph branches | accepted | complete | `952dac04d551912b` |
| [2026-10-16](2026-10-16-engine-catalogue.md) | Engine catalogue | accepted | complete | `7c1cde80541ab167` |
| [2026-10-16](2026-10-16-graph-access-serving-and-cross-process-writes.md) | Graph access and cross-process writes | accepted | partial | `6addbea029aab7c1` |
| [2026-10-19](2026-10-19-http-api-conventions.md) | HTTP API conventions | accepted | complete | `aad21fd11ef2dedd` |
| [2026-10-19](2026-10-19-storage-outcomes-and-restartable-ownership.md) | Storage outcomes per operation and restartable ownership | accepted | complete | `384aef4ca8f80423` |
| [2026-10-20](2026-10-20-operator-connections-and-credential-providers.md) | Operator profiles and credential providers | accepted | complete | `cd2ba9fed525e176` |
| [2026-10-26](2026-10-26-change-discovery-by-fragment-identity.md) | Change discovery by fragment and row identity | accepted | complete | `328000c34689de7e` |
| [2026-10-29](2026-10-29-remote-optimize-through-the-serving-owner.md) | Remote optimize through the serving owner | accepted | partial | `a0f16dc8b5776faf` |
| [2026-11-10](2026-11-10-graph-shallow-clone.md) | Graph shallow clone | accepted | complete | `6849f90ecb6a23a2` |
| [2026-11-10](2026-11-10-writes-carried-over-row-preserving-publications.md) | Writes carried over row-preserving publications | accepted | complete | `b96df918c6b3dce3` |
| [2026-11-25](2026-11-25-organization-m2m-applications.md) | Organization M2M applications in the CLI | accepted | complete | `ae5d8a3ec2cbe89a` |
| [2026-11-29](2026-11-29-server-state-transitions-and-recovery.md) | Server state transitions and recovery | accepted | complete | `3fc7561cb5f306a2` |
| [2026-12-03](2026-12-03-internal-format-registry.md) | Internal format registry | accepted | complete | `380f27c15581f456` |
| [2026-12-14](2026-12-14-remote-load-checks.md) | Remote load checks | accepted | complete | `ab859452eb8407ed` |
| [2026-12-15](2026-12-15-logical-graph-fingerprints.md) | Logical graph fingerprints | accepted | partial | `6cb763ac6b1113dd` |

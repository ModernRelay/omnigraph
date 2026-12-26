# Developer guide

These pages describe the system that exists now: its architecture, invariants,
change boundaries, and test ownership. Proposals belong in [RFCs](../rfcs/),
past decisions in [ADRs](../adr/); user behavior belongs in the
[user guide](../user/).

## Before every change

1. Read [Architectural invariants](invariants.md).
2. Use the domain map in [Lance alignment](lance.md), read the complete
   upstream pages relevant to the task, then read the matching
   [compatibility fences](lance-fences.md).
3. Use [Testing](testing.md) and [test ownership](test-ownership.md) to find
   existing coverage and establish a focused baseline before adding or
   changing tests.

## Understand the system

| Topic | Guide |
|---|---|
| How to reason about a data system: contract, mechanism, distribution of work | [First principles of data systems](systems.md) |
| What each kind of operation promises, and where the engine differs today | [The contract](contract.md) |
| The workload hypothesis, what it asks for, and its evidence | [The work](workload.md) |
| Components, authority, and read/write/control flows | [Architecture](architecture.md) |
| Non-negotiable guarantees and deny-list | [Architectural invariants](invariants.md) |
| Query planning, traversal, search, and mutation orchestration | [Execution](execution.md) |
| Atomic multi-table publication | [Write path](writes.md) |
| Crash classification and convergence | [Recovery](recovery.md) |
| Three-way branch integration | [Merge](merge.md) |
| Managed and external Blob boundaries | [Blob internals](blob.md) |
| Cluster apply, serving snapshots, and writer ownership | [Control plane](control-plane.md) |
| Bounded graph-batch ingestion | [Ingestion](ingestion.md) |
| Model-checked protocols: the record gate and the writer fence, and the code checked against the writer fence | [TLA+ models](../../verification/tla/README.md) |
| Policy decisions and branch visibility | [Lean policy audit](lean/README.md) and [upgrade proposal](lean/lean-upgrade-proposal.md) |
| Release, wire, storage, and dependency compatibility | [Versioning](versioning.md) and [internal formats](../../crates/omnigraph-formats/README.md) |
| Lance behaviors Omnigraph depends on, works around or forbids | [Lance compatibility fences](lance-fences.md) |

## Change and verify it

| Task | Guide |
|---|---|
| Apply the testing rules and find where a test goes | [Testing](testing.md) |
| Find the owning suite, helpers, failpoints, commands and cloud gates | [Test ownership](test-ownership.md) |
| Keep local builds warm across features and worktrees | [Local builds](local-builds.md) |
| Qualify takeover on real AWS S3 before a release | [Native S3 qualification](native-s3-qualification.md) |
| Maintain HTTP naming, OpenAPI coverage, and compatibility | [HTTP API conventions](http-api.md) |
| Understand PR and release workflows | [CI and releases](ci.md) |
| Change required checks, repository policy, or who is requested to review | [Branch protection](branch-protection.md) |
| Write or reorganize documentation | [Documentation guide](documentation.md) |
| Review a parser boundary regression example | [Camel-case filtering case study](case-studies/camel-case-filtering.md) |

The workflow YAML, code, and tests are authoritative for exact command lines,
serialized fields, constants, and assertions. Developer docs explain ownership
and invariants rather than duplicating those details.

## History and decisions

- [RFC process and registry](../rfcs/README.md)
- [Architecture decision records](../adr/README.md)
- [Release notes](../releases/)
- Git history for superseded implementation plans and handoff notes

An ADR records why a decision was made; it does not replace the current guides
above. A roadmap belongs in an issue, not in `docs/dev/`.

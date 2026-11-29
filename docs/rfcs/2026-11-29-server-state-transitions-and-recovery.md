---
rfc: "2026-11-29-server-state-transitions-and-recovery"
title: "Server state transitions and recovery"
track: maintainer
status: draft
implementation: not-started
authors:
  - aaltshuler
created: 2026-11-29
updated: 2026-11-29
discussion: https://github.com/ModernRelay/omnigraph/issues/1589
supersedes: []
superseded_by: []
blocked_on:
  - "Enumerate authoritative effects for the first supported backend and demonstrate exclusion or settlement for each."
  - "Pass both delayed-publication orders on that backend with an independent reader."
---

# RFC: Server state transitions and recovery

## Summary

When a replacement server answers its first query, can the previous writer
still change the answer? On the current S3 serving path, it can. This RFC
proposes a stronger, separately observable handoff: once the server reports
that handoff complete, no request from the predecessor can newly change
authoritative state. Until the server can establish that fact, a caller
requiring it must keep the replacement out of service.

The decision is about the evidence required at that boundary. The inventory
below traces the other places a local transition meets a durable one. It also
identifies smaller fixes that can ship independently. It proposes no general
operation journal or new wire protocol for those fixes.

## Motivation

An isolated test of the stock 0.17.1 binary held a conditional manifest write
in flight, killed its writer and started a successor on the same MinIO root.
The successor served the acknowledged history. Releasing the old request
*before* the successor's first mutation added a row. Releasing it *after* that
mutation returned HTTP 412 and left the row absent. In both runs the graph
kept its acknowledged history.

Both outcomes follow §7 of [Storage outcomes per operation and restartable ownership](2026-10-19-storage-outcomes-and-restartable-ownership.md#7-restartable-ownership-the-lock-lease).
The old request can still win its numbered version. A successful restart
therefore answers a different question from whether the previous writer has
finished affecting readers. An application that resumes writes on the strength
of a health probe has no way to tell those cases apart.

## User and operational behavior

| What a caller observes | What the caller can do |
|---|---|
| Ordinary boot returns 200 from `/readyz`. | Inspect the intended graph. An empty valid inventory can be ready. A healthy graph beside a blocked one can yield 200 `degraded`. This establishes no writer handoff. |
| The original process exits after a clean drain. | Use the backend's existing exact release and admission procedure. File and S3 have different lock semantics. A clean Azure process exit alone does not establish release. |
| The old writer dies with a publication in flight. | With today's S3 lease, takeover retains the documented late-write behavior. Under the proposed stronger contract, callers requiring a completed handoff can resume only when native storage can prove the cutoff. Elapsed time, PID exit and a successful query supply no such proof. |
| The server has a durable deployment or recorded operation ID. | Look up that ID under the caller's existing permissions. Check the active graph separately when the result involves new serving bindings. |
| An ordinary write loses its response. | Reconcile against a known precondition or application identity where available. Repeating an unkeyed insert can add another row. A 412 on a guarded retry alone cannot identify the original commit. |

## Design

### Where state lives today

The inventory describes [the surveyed source](https://github.com/ModernRelay/omnigraph/tree/ae474788503a8848cfa49f22dcec1915c2e54a4f).
“Local” means that the state disappears with the process. “Durable” means a
successor can read it from storage. “Derived” identifies an answer the server
reconstructs from other facts. The table names the authority at each boundary.

| Machine | Transition and surviving evidence |
|---|---|
| Process preflight and first bootstrap | Ordinary boot parses options, takes ownership and opens the inventory. First S3 bootstrap separately records initialization and a retained lock for exact receipt-based handoff. A missing reply grants no new bootstrap attempt. |
| Cluster admission | A local root has an unleased lock. S3 keeps the lifetime lock, lease heartbeats and conditional supersession claim in storage. In-flight I/O accounting belongs to the live process. |
| Graph open | A process-local registry moves each configured graph from loading to ready or blocked. An absent graph and a configured graph which failed to open have different dispositions. |
| Readiness | Process health, aggregate boot readiness and a specific graph's availability are derived observations. The boot digest can outlive later binding changes. |
| View transition | A local ticket closes admission and drains prior captures. A valid owner installs verified bindings or resumes the original view. A closed view may outlive its ticket. |
| Shutdown | Admission closes, owners drain, storage I/O settles and an eligible owner releases the exact lock. Uncertainty retains ownership. Abrupt death skips this sequence. |
| Storage settlement | The originating scope tracks admitted I/O locally. Storage determines which requests took effect. A successor cannot recover an outstanding-request count from the previous process. |
| Identity and MCP | Credential verification and trust refresh precede the operation's policy checks. A stale trust snapshot expires. An MCP disconnect does not revoke work already admitted. |
| Request admission and response | Local permits cover input, execution or streaming delivery. An owned operation can finish after the observer disconnects. Input and concurrency limits do not bound every engine allocation. |
| Reads, Blob and export | One snapshot owns the read. Producers and stream charges are local. HTTP success headers can precede a truncated body. Restart a read against the intended snapshot. |
| Mutation and load | Stage changes, publish through the graph manifest, return the result. Ordinary requests have no durable caller-selected ID. A load that first creates a branch can leave that branch if the load fails. |
| Branch, merge and proposal | Branch identity, heads, proposals and retirement survive the process. Format 18 can leave a registered branch without a usable chain or a tombstoned chain awaiting retirement. Merge and optional source deletion have independent outcomes. |
| Change feed | Commit history is durable. The reader holds its position. A baseline becomes usable after its terminal record. Lost history requires a new baseline. |
| Deployment acceptance | A plan is transient. A conditional ledger write accepts an exact ID. Lookup distinguishes a retained result, in-progress work, mismatched input and expiration. |
| Per-graph deployment effects | Durable steps progress from not started to started to settled. Recovery binds the original deployment and records settlement intent before acting. |
| Runtime activation | The result revision is durable. Installing verified graph bindings and policy changes the live registry. Looking up the result does not replay installation. |
| Recorded maintenance | A durable `optimize` record can be accepted, running or publishing. The publication nonce and settlement branch can resolve it. The local worker can disappear while the record remains in doubt. |

The existing owners are [Server runtime and online deployment](2026-09-29-server-runtime-and-online-deployment.md),
[Owned server operations](2026-09-30-owned-server-operations.md),
[Graph access and cross-process writes](2026-10-16-graph-access-serving-and-cross-process-writes.md)
and [Remote optimize through the serving owner](2026-10-29-remote-optimize-through-the-serving-owner.md).
Their ledgers and results retain their present meanings.

### What completes a writer handoff

A handoff has one observable cutoff. Every predecessor effect that became
authoritative before the cutoff must be reflected in the successor's view of
the affected state. Every predecessor request arriving after it must either
be incapable of changing authoritative state or be refused by storage. A late
upload of an unreachable immutable object is harmless under this rule. A
delayed delete of a reachable object is not. A predecessor's published but
unacknowledged commit may legitimately appear in the recovered graph.

The server owns admission and reporting. Native cluster and storage code own
the evidence. For each class of effect available to the predecessor, the
successor needs one of two proofs.

1. Admission is permanently closed for that predecessor, every producer of
   mutations has stopped, and every request it issued has settled. A zero
   in-flight count observed while the process can resume proves only an instant.
2. Storage enforces a condition the predecessor can no longer satisfy, even
   for requests already sent or issued after a suspended process resumes.

Only once all reachable effect classes have one of those proofs does the
successor open the resulting authoritative state and report completion.
If it cannot establish either fact for even one class, it must leave the
stronger guarantee unavailable. Normal startup readiness retains its meaning.

Lance 13.0.0's `ConditionalPutCommitHandler` uses `PutMode::Create` for a
numbered manifest. Omnigraph selects the graph state that manifest publishes.
The existing engine writer epoch applies to claimed branches. At format 18,
branch row creation and retirement go through `main`. The branch-chain
tombstone asserts no epoch.
Coverage also differs for older ref metadata, collector deletes and optimize's
configuration commit. A claim on `main` cannot establish exclusion across all
served branches, the cluster deployment and operation records or destructive
cleanup. The first implementation must identify every reachable effect for its
backend and format and either cover it or refuse the handoff. [Catalog publication](../dev/lance-fences.md#catalog-publication),
[manifest request resolution](../dev/lance-fences.md#manifest-request-resolution),
[writer epoch support boundary](../dev/invariants.md#current-support-boundaries)
and [the narrower server claim proposal](https://github.com/ModernRelay/omnigraph/issues/1528).

## Invariants

Contract: keeps E1, E2, E4, E5, E6 and E7. This draft closes no gap. The
single-writer support boundary (G2), ordinary-write identity (G7) and
traversal memory (G15) remain as recorded in [the contract](../dev/contract.md#gaps).

Architectural invariants 2–5 preserve the single manifest publication,
coherent view, one publication per mutation and crash convergence. Invariants
10–12 preserve authorization, bounded and observable failures, and a single
source of truth. Status must observe the existing authority. A process-local
lock cannot fence another writer, and elapsed time cannot authorize cleanup.
The design requires neither a parallel WAL nor a queue for state already
derivable from the manifest. [Invariants and deny-list](../dev/invariants.md)

## Compatibility and reversibility

The proposal adds a distinct guarantee a caller can require. The existing S3
takeover semantics, ordinary probes and current client behavior remain valid.
No format, endpoint or default changes in this RFC. A stronger guarantee may
be advertised only for an explicitly qualified combination of backend, format
and writers. If an older writer or a direct writer can still alter the state,
that combination cannot advertise it. Falling back to the existing lease during
a handoff requested under the stronger contract would break that request.
Disabling the new capability must therefore refuse future requests for it.
Any mechanism requiring an on-disk change needs its own compatibility and
downgrade design before implementation.

## Alternatives

- **Keep the current lease contract.** It gives a usable restart path where a
  late predecessor write is acceptable. Callers needing a cutoff would still
  have to keep the endpoint unavailable or independently prove the old process has stopped and settled its I/O.
- **Claim only the main branch.** This protects the publications that assert
  that epoch and could justify a branch-level promise. A test on a different
  branch or a delayed cleanup request distinguishes it from a server handoff.
- **Re-read the head twice or wait one more lease interval.** Both reads can
  finish before a previously sent request lands. Extending the wait changes
  availability without establishing a storage precondition.
- **Record every request in a new server journal.** A journal could identify
  a caller's request, but cannot itself settle a request already at the
  backend. Deployment and maintenance already own durable records. Ordinary
  write identity has its own proposal. [Issue #513](https://github.com/ModernRelay/omnigraph/issues/513)

## Evidence and tests

The observations below distinguish executed experiments on the official
[0.17.1 release](https://github.com/ModernRelay/omnigraph/releases/tag/v0.17.1)
from paths traced on the surveyed source. These experiments establish local
behavior; backend qualification requires a separate run on that backend.

| Finding | Evidence and acceptance test |
|---|---|
| **Writer handoff** | **Reproduced on MinIO.** On a populated root with two branches, a cgroup OOM killed the writer with a conditional manifest PUT in flight. Its exit was 137 and the OOM counter advanced. In the predecessor-first run the PUT returned 200 and its row became visible. In the successor-first run it returned 412 and the row remained absent. Both retained four acknowledged snapshots. Repeat both orders around a reported handoff, including before any successor write. An independent reader must observe zero new predecessor effects after the cutoff and recover all four acknowledged snapshots with their original rows, commits and parent links. Repeat for each effect class or withhold that capability. [Lease](../../crates/omnigraph-cluster/src/lease.rs) |
| **Startup refusal** | **Reproduced on a file root.** Invalid `OMNIGRAPH_SHUTDOWN_GRACE_SECONDS` exited 1 after acquiring the lock. Correcting it on the same root returned `state_lock_held`. Validate pure options before acquiring ownership. The corrected start must succeed with no administrator action. Also interrupt startup after acquisition and verify exact release only where no effect could have escaped. [Entrypoint](../../crates/omnigraph-server/src/main.rs) · [Boot tests](../../crates/omnigraph-server/tests/boot_settings.rs) |
| **Missing ordinary write receipt** | **Reproduced on a file root.** Drop an authenticated insert's successful response, publish an unrelated write, retry. The unguarded retry added a second row and commit. The head-guarded control returned 412 and retained one row, without identifying its original commit. Preserve this distinction in any request-ID design and test across restart. [G7](../dev/contract.md#gaps) · [Issue #513](https://github.com/ModernRelay/omnigraph/issues/513) |
| **Merge cleanup by name** | **Source finding.** After a merge releases its gates, optional deletion resolves the source by name. Exercise the post-merge boundary by advancing the source and, separately, recreating its name. Require the merge receipt to survive, the changed source to be preserved and a matching source to be deleted. A recorded merge ID addresses a different failure. [Handler](../../crates/omnigraph-server/src/handlers.rs) · [Existing merge tests](../../crates/omnigraph-server/tests/integration/data_routes.rs) · [Recorded merge proposal](https://github.com/ModernRelay/omnigraph/pull/1553) |
| **Abandoned graph transition** | **Source and existing unit test.** In the public embedding API, a dropped or expired closed same-view ticket can leave inventory reporting `wait_for_transition`. Require status to distinguish a live owner from a graph needing intervention. An expired ticket must never reopen the view and a healthy neighboring graph must stay queryable. [Registry and tests](../../crates/omnigraph-server/src/registry.rs) |
| **Unsettled maintenance** | **Source finding.** An unchanged head cannot rule out a late publication. Four unresolved publications can block a fifth admission across the cluster. Admission already reports IDs, settlement branches and progress. Restart with four and submit a fifth on another graph. Preserve that diagnostic, retain uncertainty while proof is missing and verify that a settling publication frees the slot. [Limits](../../crates/omnigraph-cluster/src/operations.rs) · [Resolution](../../crates/omnigraph-server/src/recorded_operations.rs) |
| **Applied result without active bindings** | **Source finding.** Reading the achieved snapshot can fail after the result is durable, triggering process containment. Inject the read failure there. The original ID must still yield its exact receipt; observing it must never rerun effects. Check active revision, permissions and the availability of peer graphs separately. Reopen serving only with verified bindings. [Activation](../../crates/omnigraph-server/src/deployment.rs) |
| **Unbounded traversal working memory** | **Documented G15.** Cold adjacency builds are single-flight per handle and cache entries are capped by count. Construction and retention still lack byte bounds. Exercise one large cold traversal and successive historical ones under a fixed memory budget. Require a bounded answer or refusal and a successful query on a neighbor. This finding does not identify the workload behind the injected OOM. [G15](../dev/contract.md#gaps) · [Issue #724](https://github.com/ModernRelay/omnigraph/issues/724) |

Use the existing [testing map](../dev/testing.md). A deterministic storage
test should exercise each publication order and a predecessor publication
that settles just *before* the cutoff. A process test must use actual
termination, an independently opened reader and a nonempty, branched root.
In a second process test, suspend the predecessor, attempt the handoff, then
resume it and issue a fresh mutation. Either the handoff must have been
refused, or the resumed predecessor must be unable to change the graph.
A backend claim requires these tests against that service, including
previously issued destructive operations and a writer without the proposed
fence. A MinIO pass alone cannot qualify AWS S3.

## Rollout

1. Land the startup-order regression and fix independently. It can improve
   file-root startup without changing any writer-transfer semantics.
2. Record both current handoff outcomes as fixtures. Inventory effect paths
   for one backend and format. Keep the stronger handoff unavailable there
   while even one path lacks proof.
3. Implement and qualify the smallest native fence or settlement procedure
   covering that matrix. Only then expose the guarantee for that combination.
   At acceptance, record its relationship to §7 of the storage RFC. Update
   the contract and support boundaries when their stated guarantees change.
4. Track the remaining findings with their existing owners. Request IDs,
   process memory accounting and recorded merge each need their own design
   decisions. None is a prerequisite for fixing preflight or measuring the
   handoff.

## Unresolved questions

- Which native observation should identify a completed handoff to a caller:
  a result of admission or a separately requested status capability? Either
  must identify the storage root and successor and must leave ordinary
  aggregate readiness meaningful.
- Which effect classes can native S3 fence atomically today, and which need
  an additional storage precondition or a narrower support boundary? If
  any reachable class is uncovered, should the first supported contract
  cover only a branch and be named accordingly?

## Decision log

- 2026-11-29: Proposed the writer-handoff cutoff after observing both arrival
  orders on 0.17.1. The other recovery gaps are recorded with their evidence
  and test owners. The existing storage RFC continues to govern lease takeover.

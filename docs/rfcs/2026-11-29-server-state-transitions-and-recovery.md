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
  - "Name the first supported scope, backend, format and writers. Prove settlement or exclusion for every earlier owner and every effect visible in that scope."
  - "Pass the applicable cutoff and interrupted-handoff cases on that backend, with a successful handoff, generation-bound admission and independent observation."
---

# RFC: Server state transitions and recovery

## Summary

When a replacement server answers its first query, an earlier writer's
request can still change the answer. This RFC proposes a separate handoff
guarantee for a named scope and successor. At completion, the successor has
recovered the effects that took place before the cutoff. Every earlier owner
has lost the ability to change what a caller can read, write or recover in
that scope. A caller relying on the result requires that successor's
generation when submitting work.

Reserve a server-wide claim for a qualified cluster root, including its
graphs and control records. A mechanism that covers only head publications
on one branch must name that narrower operation and branch lifetime.

## Motivation

An isolated test of the stock 0.17.1 binary held a conditional manifest write
in flight, killed its writer and started a successor on the same MinIO root.
The successor served the acknowledged history. Releasing the old request
*before* the successor's first mutation added a row. Releasing it *after* that
mutation returned HTTP 412 and left the row absent. In both runs the graph
kept its acknowledged history. In the second run, the successor's write had
already taken the numbered version the old request named.

A third MinIO trial inserted a clean owner between the crash and the late
write. A was killed with its conditional PUT still pending. B acquired the
ordinary lease, served the original rows, released its lock and exited 0.
C acquired the lease with a third lock ID and served those same rows. MinIO then accepted A's
PUT with HTTP 200. C's next authenticated query returned A's additional row.
The peer branch and all four earlier snapshots and their ancestry survived.
Neither B nor C wrote to the branch before delivery.

These outcomes follow the existing S3 lease contract. An application that
resumes writes on the strength of a health probe cannot tell whether a
request from an earlier owner can still win its numbered version.
[Storage outcomes per operation and restartable ownership, §7](2026-10-19-storage-outcomes-and-restartable-ownership.md#7-restartable-ownership-the-lock-lease)

## User and operational behavior

| What a caller observes | What the caller can do |
|---|---|
| Ordinary boot returns 200 from `/readyz`. | Inspect the intended graph. An empty valid inventory can be ready. A healthy graph beside a blocked one can yield 200 `degraded`. This establishes no writer handoff. |
| The original process exits after a clean drain. | Follow the backend's ordinary admission procedure. S3 can release the lock while a numbered-manifest PUT reported as `outcome_unknown` can still publish. The native Azure server retains its lock on clean exit. |
| The old writer dies with a publication in flight. | With today's S3 lease, takeover retains the documented late-write behavior. Under the proposed stronger contract, callers requiring a completed handoff can resume only when native storage can prove the cutoff. Elapsed time, PID exit and a successful query supply no such proof. |
| The server stopped during deployment. | Inspect the original deployment ID on the storage root. An outstanding deployment requires exact-ID reconciliation. A complete result allows a restart to verify and install the achieved bindings. |
| A recorded optimize operation lost its response. | Look up its ID under the graph's existing permissions. A lookup may resolve an orphan and persist its outcome. |
| An ordinary write loses its response. | Reconcile against a known precondition or application identity where available. Repeating an unkeyed insert can add another row. A 412 on a guarded retry alone cannot identify the original commit. |

An **outstanding deployment** blocks ordinary startup for the whole cluster,
including healthy peers. Establish that the prior writers stopped and their
accepted graph and control I/O settled. Exclude competing admissions and
unlocks, transfer any retained lock by its exact ID, then reconcile the
original deployment on the explicit storage target with `--writers-stopped`.
Under an installed graph policy, settling a started schema change requires
`schema_apply` and deletion requires `read` and `schema_apply`. A handoff
that excludes old publications alone cannot attest to all accepted I/O
having settled. Successful reconciliation retains its own lock. Transfer
ownership again before serving.
[Inspect and recover a deployment](../user/clusters/index.md#inspect-and-recover-a-deployment)

A **complete deployment** can have `active: false`. A failure to read the
achieved state during activation contains the process and can leave the lock
held. A file-root restart then requires quiescence and exact-ID unlock. Once
the backend admits a successor, it verifies the achieved bindings on restart.
With one blocked graph and a healthy peer, default boot can serve the peer
and report `degraded` while activation remains false. `--require-all-graphs`
refuses that startup. [Deployment activation](../../crates/omnigraph-server/src/deployment.rs)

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
| Graph open | A process-local registry moves each configured graph from loading to ready or blocked. What the caller can learn about a graph depends on its grants. |
| Readiness | Process health, aggregate boot readiness and a specific graph's availability are derived observations. The boot digest can outlive later binding changes. |
| View transition | A local ticket closes admission and drains prior captures. A valid owner installs verified bindings or resumes the original view. A closed view may outlive its ticket. |
| Shutdown | Admission closes and logical owners drain. An eligible owner releases its exact lock when the storage scope is idle and clear of unsettled mutable keys. A conditional create of a numbered manifest can pass this check with its publication still in doubt. Abrupt death skips the drain. |
| Storage settlement | The originating scope tracks admitted I/O locally. Storage determines which requests took effect. A successor cannot recover an outstanding-request count from the previous process. |
| Identity and MCP | Credential verification and trust refresh precede the operation's policy checks. A stale trust snapshot expires. An MCP disconnect does not revoke work already admitted. |
| Request admission and response | Local permits cover input, execution or streaming delivery. An owned operation can finish after the observer disconnects. Input and concurrency limits do not bound every engine allocation. |
| Reads, Blob and export | One snapshot owns the read. Producers and stream charges are local. HTTP success headers can precede a truncated body. Restart a read against the intended snapshot. |
| Mutation and load | Stage changes, publish through the graph manifest, return the result. Ordinary requests have no durable caller-selected ID. A load that first creates a branch can leave that branch if the load fails. |
| Branch, merge and proposal | Branch identity, heads, proposals and retirement survive the process. Format 18 can leave a registered branch without a usable chain or a tombstoned chain awaiting retirement. Merge and optional source deletion have independent outcomes. |
| Change feed | The reader installs the complete baseline durably before saving the cursor from its terminal record. A retention gap requires a new baseline. |
| Deployment acceptance | A conditional ledger write binds the deployment ID and input digest. Exact-ID lookup returns the retained record. A caller can compare its digest or resubmit the captured input under the same ID to verify equality. An expired result grants no replay. |
| Per-graph deployment effects | Reconciliation can mark unstarted schema or creation work `NotAttempted`, verify query-only work, or **begin an accepted deletion** and continue through verified root absence. Started schema work uses a persisted settlement intent. The original deployment owns each outcome. |
| Runtime activation | The result revision is durable. Installing verified graph bindings and policy changes the live registry. Looking up the result does not replay installation. |
| Recorded maintenance | A durable `optimize` record can be accepted, running or publishing. The publication nonce and settlement branch can resolve it. The local worker can disappear while the record remains in doubt. |

The existing owners are [Server runtime and online deployment](2026-09-29-server-runtime-and-online-deployment.md),
[Owned server operations](2026-09-30-owned-server-operations.md),
[Graph access and cross-process writes](2026-10-16-graph-access-serving-and-cross-process-writes.md)
and [Remote optimize through the serving owner](2026-10-29-remote-optimize-through-the-serving-owner.md).
Their ledgers and results retain their present meanings.

### What completes a writer handoff

A cutoff orders effects by when storage applies them. The recovered view
includes an unacknowledged commit that won its version before the cutoff,
subject to the retention and deletion decisions that followed it.
A pre-cutoff deletion of an entire managed graph requires recovering its
absence. After the cutoff, even a request sent long before it must be unable
to change the promised outcome. A server-wide guarantee covers the ability
to create a graph at a vacated root. A late immutable file there can prevent
creation even though no manifest references it.

The server owns admission and reporting. Native cluster and storage code
must establish the following in order.

1. **Exclude every earlier owner.** For each effect in scope, prove either
   that its earlier producers have permanently stopped and all their relevant
   requests have settled, or that storage rejects any effective write they
   can still issue or have already sent. This includes a suspended writer
   that tries to acquire authority again when it resumes. A proof may cover
   generations together, or extend an already proven cutoff. An intervening
   ordinary lease and a clean release provide no such starting point.
2. **Recheck serving admission.** Under its own current lock, the successor
   rereads the ledger and reruns admission against the state after exclusion.
   If an earlier acceptance took effect just before the cutoff and left a
   deployment outstanding, only reconciliation of its exact ID is admissible.
   Otherwise the server rebuilds and verifies the applicable graph and policy
   bindings from the achieved revision. It must establish this view before
   admitting competing work. If it already serves ordinary traffic, it must
   serialize installation with deployment and revalidate the revision there.
   [Cluster admission](../../crates/omnigraph-cluster/src/admission.rs)
3. **Bind the caller to that successor.** The result identifies the canonical
   root, qualified scope and successor's lock ID. Admission of work that
   requires this result must verify the same serving generation. A delayed
   reply received after another owner takes the endpoint grants no admission
   to that owner. It must establish a cutoff of its own.

Ordinary readiness keeps its existing meaning. If evidence is missing for
any effect within the requested scope, the stronger handoff is unavailable.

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

### Interrupted handoff

A successor can die after a durable fencing step or after completing the
handoff but before its reply arrives. For example, a claim on `main` can
survive the loss of its process-local holder while a second branch remains
unclaimed. Today's ordinary server can reopen that graph and later receive
`writer_fenced` on a write. An implementation using such claims must give a
newly admitted owner a way to inspect the durable claims, take any authority
it needs and finish the proof across the full scope. Until then the handoff
stays incomplete. If that build cannot resume it, it must identify the
supported recovery procedure. A caller with a missing reply can rely on a
new observation only after verifying the current generation and scope.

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
Disabling the capability refuses future requests for it. Before rollout,
qualify a recovery path for durable fences already installed when handoff
stopped partway. Finish recovery with a capable owner before downgrading to
a build that cannot resume it. Any on-disk change needs its own compatibility design.

## Alternatives

- **Keep the current lease contract.** It gives a usable restart path where a
  late predecessor write is acceptable. Callers needing a cutoff would still
  have to keep the endpoint unavailable or establish a cutoff independently.
- **Qualify branch-head publication first.** Name the graph lifetime, branch
  incarnation and the publications that assert its epoch. Deletion ends
  that scope, and recreation requires a new handoff. This promise covers
  head publication only. Snapshot retention, branch availability, root reuse
  and cluster control records each need their own evidence.
- **Re-read the head twice or wait one more lease interval.** Both reads can
  finish before a previously sent request lands. Extending the wait changes
  availability without establishing a storage precondition.
- **Record every request in a new server journal.** A journal could identify
  a caller's request, but cannot itself settle a request already at the
  backend. Deployment and maintenance already own durable records. Ordinary
  write identity has its own proposal. [Issue #513](https://github.com/ModernRelay/omnigraph/issues/513)

## Evidence and tests

### Observations on 0.17.1

The experiments used the official [0.17.1 release](https://github.com/ModernRelay/omnigraph/releases/tag/v0.17.1).

- In the two-owner MinIO trials, a cgroup OOM killed the writer (exit 137
  and an increased OOM counter). In the three-owner trial, the first writer
  received `SIGKILL`, and two successive servers acquired distinct lock IDs.
  Authenticated branch queries and commit listings supplied the rows and
  history reported above. All three runs used ordinary lease admission.
- On a file root, removing a managed graph and creating it again succeeded.
  After another removal verified absence, the fixture restored one old
  `__manifest/data/*.lance` file to simulate a late upload. The same create
  returned `graph_root_exists`. The native check includes nested objects
  when establishing absence on object storage. [Root existence](../../crates/omnigraph-cluster/src/store.rs)
- A file-root fixture seeded an orphan `accepted` optimize record before
  restart. The record was still `accepted` after readiness. The first authorized
  operation GET returned `interrupted`, persisted the terminal record and
  freed the active slot. Thus even an admitted lookup can issue a control
  write during recovery. [Operation lookup](../../crates/omnigraph-server/src/recorded_operations.rs)

### Qualifying a handoff

Use a nonempty, branched root and an independent read-only observer as well
as the successor's authenticated serving path. Inspect control objects
without using a lookup that can itself settle them. Delay a specific storage
request and record its result. A passing configuration must both complete a
supported handoff and refuse one whose evidence is incomplete.

| Interrupt or release the request here | Required observation |
|---|---|
| Hold a numbered manifest PUT across process death. Deliver it immediately before the cutoff, then in a separate run after completion and before any successor write. Also run the successor-first order on the same version. | An old PUT that wins before the cutoff appears with its rows, commit ID and parent on the first read admitted under the handoff. After completion it cannot add a row. Retained snapshots on both branches still open, and a subsequent authorized successor write succeeds. |
| Hold A's PUT through B's ordinary admission and clean release, then let C request a handoff. Separately, let a writer get `outcome_unknown` for its PUT and exit by graceful shutdown. | C or the direct successor must withhold completion until the outstanding publication has settled or been excluded. After a reported cutoff, releasing the request cannot change the view. [Storage scope](../../crates/omnigraph-storage/src/scoped.rs) |
| Pause an owner with its monotonic clock stopped. Advance the successor's clock, attempt handoff, and resume the owner before its next heartbeat. | If the handoff completed, the old owner cannot publish a fresh mutation or regain the claimed authority. A process pause in which the old lease deadline already elapsed exercises only the existing local refusal. [Stopped-clock lease test](../../crates/omnigraph-cluster/src/state_lock.rs) |
| Let an earlier deployment acceptance land between the initial boot read and the cutoff. In another run park the control write issued by an operation GET. | The outstanding deployment prevents serving, including on healthy peers. For the lookup, a pre-cutoff transition is present in the recovered record. A lookup write delivered after completion leaves that record intact. |
| Publish a format-18 branch registration, then hold creation of its tree. | The branch lists by name with no head, and a read returns 409 `branch_not_ready`. A tree that became visible before the cutoff is readable. If completion is reported while the tree is absent, the old request cannot make the branch readable afterward. [Branch recovery](../dev/recovery.md#graph-branch-controls) |
| Hold a copy of an earlier conditional tag create across successful removal of a proposal's tag. Deliver it after the cutoff. | The removed proposal stays unaddressable by its commit ID and cannot become publishable again, even if the live branch head never moves. [Catalog tag recovery test](../../crates/omnigraph-catalog/src/tests.rs) |
| Hold a collector delete of an object needed by a retained snapshot, or a write under a graph root being removed and reused. | A delayed delete cannot damage retained data after completion. A whole-graph deletion completed before the cutoff yields the expected absence and permits legitimate recreation. A late file from the old lifetime cannot block that create or change the replacement graph. Verify the peer graph in both orders. |
| Kill the successor after its first durable fence, then restart with an authorized recovery owner. In a second run, delay a successful reply until a different owner has taken the same endpoint. | Partial progress yields no completion. Recovery can finish using durable evidence. Work requiring the first successor's result refuses admission on the replacement, which must obtain its own proof. |

Extend the existing [test owners](../dev/testing.md) for deterministic
ordering, process death and storage faults. Run the applicable cases on the
service being qualified, including a writer without the proposed fence.
The local MinIO trials establish ordinary lease behavior. AWS S3
qualification remains open.

### Other recovery findings

| Finding | Evidence and acceptance test |
|---|---|
| **Startup refusal** | **Reproduced on file roots.** Invalid `OMNIGRAPH_SHUTDOWN_GRACE_SECONDS` and an occupied listener port each caused exit 1. After correcting the setting or freeing the port, the next start returned `state_lock_held`. Validate pure options before acquisition. For a completed bind refusal, release the exact lock when no work could have escaped. Both corrected starts must succeed without administrator action. Interrupt startup separately to verify retention when effects are uncertain. [Entrypoint](../../crates/omnigraph-server/src/main.rs) · [Boot tests](../../crates/omnigraph-server/tests/boot_settings.rs) |
| **Missing ordinary write receipt** | **Reproduced on a file root.** Drop an authenticated insert's successful response, publish an unrelated write, retry. The unguarded retry added a second row and commit. The head-guarded control returned 412 and retained one row, without identifying its original commit. Preserve this distinction in any request-ID design and test across restart. [G7](../dev/contract.md#gaps) · [Issue #513](https://github.com/ModernRelay/omnigraph/issues/513) |
| **Merge cleanup by name** | **Source finding.** The engine releases the source gate after capture, while the target merge is still running. Optional deletion later resolves the name. Advance the source before target publication, and separately recreate its name at the captured head before cleanup. Preserve both changed sources and the merge outcome. Delete an eligible source only if its incarnation and head still match the original capture at deletion. Include `already_up_to_date`, whose `commit` is null. [Merge failpoint tests](../../crates/omnigraph/tests/failpoints.rs) · [Served merge tests](../../crates/omnigraph-server/tests/integration/data_routes.rs) |
| **Abandoned graph transition** | **Source and existing unit test.** In the public embedding API, a dropped or expired closed same-view ticket can leave inventory reporting `wait_for_transition`. Require status to distinguish a live owner from a graph needing intervention. An expired ticket must never reopen the view and a healthy neighboring graph must stay queryable. [Registry and tests](../../crates/omnigraph-server/src/registry.rs) |
| **Unsettled maintenance** | **Source finding.** Four unresolved publications can block a fifth optimize on another graph. Today's refusal includes graph names, IDs and resolution progress from the cluster-wide record. Restart with four and test with two maintainers whose grants cover different graphs. Preserve the capacity refusal and disclose details only for records the caller may inspect. An unchanged settlement head keeps the outcome in doubt. Verify a settling publication frees the slot. [Record and limits](../../crates/omnigraph-cluster/src/operations.rs) · [Admission diagnostic](../../crates/omnigraph-server/src/recorded_operations.rs) |
| **Deployment interruption** | **Source finding.** Kill the process just after acceptance, including with an accepted deletion that has removed no files. Restart must refuse serving until exact-ID reconciliation and ownership transfer. Separately, fail the live process's achieved-snapshot read after the result is durable. Verify containment closes admission on healthy peers too. After ownership transfer, verify the original receipt without replay and check active bindings and permissions with a blocked peer under both boot policies. [Deployment failure windows](../../crates/omnigraph-cluster/tests/failpoints.rs) · [Boot and activation tests](../../crates/omnigraph-server/tests/boot_settings.rs) |
| **Unbounded traversal working memory** | **Documented G15.** Cold adjacency builds are single-flight per handle and cache entries are capped by count. Construction and retention still lack byte bounds. Exercise one large cold traversal and successive historical ones under a fixed memory budget. Require a bounded answer or refusal and a successful query on a neighbor. This finding does not identify the workload behind the injected OOM. [G15](../dev/contract.md#gaps) · [Issue #724](https://github.com/ModernRelay/omnigraph/issues/724) |

## Rollout

1. Land the startup-order regression and fix independently. It can improve
   file-root startup without changing any writer-transfer semantics.
2. Record the ordinary two- and three-owner outcomes as fixtures. Inventory
   effect paths for one scope, backend and format, including recovery writes.
   Keep the handoff unavailable there while even one path lacks proof.
3. Implement and qualify the smallest native fence or settlement procedure
   covering that matrix. Only then expose the guarantee for that combination.
   At acceptance, record its relationship to §7 of the storage RFC. Update
   the contract and support boundaries when their stated guarantees change.
4. Track the remaining findings with their existing owners. Request IDs,
   process memory accounting and recorded merge each need their own design
   decisions. None is a prerequisite for fixing preflight or measuring the
   handoff.

## Unresolved questions

- Should the caller obtain the generation-bound result at admission or via
  a separate status capability, and how will routing enforce it?
- Which scope can native S3 qualify first, and which native evidence can a
  new owner use to resume a partially completed fence there?

## Decision log

- 2026-11-29: Proposed the writer-handoff cutoff after observing both arrival
  orders on 0.17.1. The other recovery gaps are recorded with their evidence
  and test owners. The existing storage RFC continues to govern lease takeover.
- 2026-11-29: The three-owner trial showed why a clean intervening release
  cannot anchor a cutoff. Require proof across prior owners, revalidate
  admission after exclusion, and bind completion to the serving generation.
  Include interrupted fencing, deployment recovery and managed-root reuse
  in qualification. A branch-head guarantee must name its exact scope.

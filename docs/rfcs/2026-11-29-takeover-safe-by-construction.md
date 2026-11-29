---
rfc: "2026-11-29-takeover-safe-by-construction"
title: "Takeover is safe by construction: every mutable write is fenced"
track: maintainer
status: draft
implementation: not-started
authors:
  - ragnorc
created: 2026-11-29
updated: 2026-11-29
discussion: https://github.com/ModernRelay/og-control-plane/issues/272
supersedes: []
superseded_by: []
blocked_on:
  - "a route that stamps cluster-managed graphs to the stamp this RFC requires (`omnigraph upgrade` refuses a graph inside a cluster today)"
  - "the G9 conformance suite named in Evidence, landed and green on S3"
  - "the stamp order and the claim scope of 2026-11-09-writer-epoch-fence, whose phases 2 and 3 this RFC depends on"
---

# RFC: Takeover is safe by construction: every mutable write is fenced

> A term set in ***bold italics*** is being defined at that exact spot.

## Summary

After a successor server is admitted, no request a predecessor sent, whether
the predecessor is dead, killed, partitioned or alive, can change a chain, a
ledger or an object that the successor or a reader observes. This RFC makes that
a property of the storage layer instead of a fact an orchestrator establishes.
Every write under a graph or cluster root is either **fenced**, meaning
conditional on a version the successor has already moved past, or **fresh**,
meaning a key no reader can reach until a fenced publication names it. A write
that is neither is a defect of the design, not a case for an operator to prove
away. Liveness evidence (a lease, a heartbeat, a Pod state, an exit code) decides
only *when* a successor may try; it is never part of safety.

The decision has four parts. The server claims `main` after admission, and every
other branch before its first publication there. A new **ledger claim** writes
`state.json` and `operations.json` once at admission, so a predecessor's late
conditional write to either fails. The remaining unfenced writes are fenced or
shown unreachable, row by row, in §Write classes. The server refuses to serve,
with a typed code and before any write, when the ledger holds an outstanding
authority that needs settlement; that refusal is the only reason an orchestrator
keeps a writer stopped.

The graph format, the publication protocol, the S3 lock and its lease, and the
epoch row of [Writer epoch fence on the branch manifest](2026-11-09-writer-epoch-fence.md)
do not change. This RFC extends that RFC from the branch chain to every mutable
write and does not replace it.

Contract: keeps E1, E2, E4 and read:2; closes G2 on S3 roots when complete; adds
no operation. G2 and the Boundary's Processes paragraph change in the
implementation PR of phase 4, not here.

## Motivation

A managed production writer on stock 0.17.1 was OOM-killed on 2026-11-29. The
control plane recorded the exit and held the cluster, and reads returned 409
for more than three hours (`og-control-plane` issue 272; the same shape as its
issue 241). The hold exists because the engine does not yet say, in storage,
that a replacement cannot be harmed by the dead process. So the operator
compensates: it denies the takeover claim write in IAM
(`operator/internal/provisioning/policies.go`, `NoNativeLeaseTakeover`) and
holds a crashed writer until an administrator restores the cluster.

Today's engine closes some of that gap and not the rest:

- **The lock lease** ([Storage outcomes per operation and restartable ownership](2026-10-19-storage-outcomes-and-restartable-ownership.md);
  `crates/omnigraph-cluster/src/lease.rs`, `state_lock.rs`) lets a successor
  take a silent S3 lock after 1.5 leases. Its own text says it is "not a fence
  for the requests a dead owner sent before it fenced" (`lease.rs`, module
  comment).
- **The writer epoch** (`crates/omnigraph-catalog/src/publisher.rs`,
  `assert_writer_epoch`) fences head-moving publications on a branch chain a
  process claimed. Only the embedded engine claims. `omnigraph-server` never
  does, and `docs/dev/invariants.md` (Current support boundaries) says so. A
  successor that never claims fences nothing.
- **The ledger and the operation record** are conditional puts against their
  own version (`crates/omnigraph-cluster/src/store.rs`, `write_state`,
  `write_operations`). A takeover replaces `lock.json` only
  (`state_lock.rs`, `take_over`), so a predecessor's late conditional write to
  `state.json` still lands.
- **Some writes sit outside the publisher** and are listed as unfenced in
  `docs/dev/invariants.md` and `docs/dev/writes.md`: the collector's deletes,
  `optimize`'s configuration commit, and below stamp 18 the branch ref files.

An evidence gate in the operator would compensate for these gaps and be deleted
when they close. The gaps are the engine's to close.

## User and operational behavior

- **Replacement is one path.** A server that exits for any reason, a clean
  release, a panic, SIGKILL, an OOM kill or a lost node, is replaced the same
  way: the lease decides when the successor may take the lock, and the fences
  decide that nothing stale lands afterwards. An operator needs no per-cause
  branch and no proof that the predecessor stopped.
- **Admission order.** After the successor holds the lock it claims the ledger,
  reads the outstanding authority from that same claim, claims `main`, and only
  then listens. A branch other than `main` is claimed by the server before its
  first publication there.
- **Typed refusals before serving.** A refusal happens before the first write of
  the successor, so nothing has changed: `cluster_deployment_outstanding`
  (exists, `admission.rs`), `ledger_upgrade_required` (exists),
  `state_lock_held` (exists), and the new `writer_stamp_unqualified`, where a
  graph on a leased S3 root is below the stamp §Format requires. At runtime a
  superseded process that still publishes receives `writer_fenced` (exists) on
  each refused publication, and a lapsed lease already makes the server exit 2
  without releasing (`lease.rs`, `fence_holder`).
- **Direct writers on a cluster graph.** A direct CLI writer holds the cluster
  lock and therefore runs `--claim` on the branch it publishes, as the epoch RFC
  specifies. A claim only raises an epoch, so running it under the lock is safe.
- **Backends.** The fence is qualified for S3. Local roots have no atomic
  conditional update (`crates/omnigraph-storage/src/lib.rs`,
  `supports_conditional_update` is false), Azure keeps its admission wrapper,
  and neither gains takeover from this RFC.

## Design

### The invariant

> **Takeover safety.** Let a successor hold the cluster lock, have landed its
> ledger claim, and have landed its claim on a chain. From then on, no request
> sent by any process that did not hold that claim changes that chain, the
> ledger, or the operation record, or deletes an object the chain or the ledger
> reaches.

The invariant is per chain, because a branch's `__manifest` is the object its
publishes compare and swap on. A chain the successor has not yet claimed is
unchanged from today: a predecessor's request already sent may land on it as one
publication whose outcome its caller never saw, which is the unknown outcome of
E4. The server therefore claims a chain before its first publication there and
reads an unclaimed chain as today. The invariant has no clock and no liveness
input. It is the same sentence the control plane's invariant I12 requires: an
expiry, placement, a deleted Pod or a heartbeat is not proof.

### Write classes

Every key under a graph root, a cluster root and the lease prefix, with its
fence now and after this RFC. "Fresh" rows rest on the key classes in
`crates/omnigraph-storage/src/scoped.rs` (`key_class`).

| Class | Keys | Fence today | After this RFC |
|---|---|---|---|
| Branch-chain publication | `__manifest/_versions/<n>.manifest` by conditional create | Version CAS, head precondition, epoch assertion (`publisher.rs`, `assert_writer_epoch`), on a claimed branch only | Same code. The server claims `main` after admission and each branch before its first publication there, so every chain a successor writes is claimed |
| The claim | the same keys | One publication under `ExactBranchIdentity` | Unchanged. Two claims racing leave one holder. A later claim by a later lock holder fences the first, so exclusion between successors rests on the lock's if-match, not on the claim |
| Ledger | `__cluster/state.json` | If-match on its ETag (`store.rs`, `write_state`) | **Ledger claim.** The successor re-puts it once, if-match on the version it read, with `state_revision` advanced. The counter strictly increases, so the bytes and the ETag change, and a predecessor's if-match on the old ETag fails |
| Operation record | `__cluster/operations.json` | If-match on its ETag (`store.rs`, `write_operations`) | **Ledger claim, second put.** The record gains an optional `admitted_lock_id` (a ULID, unique per acquisition) written by the claim. A predecessor's late put fails on the changed ETag |
| Lock | `__cluster/lock.json` | If-match takeover; the old owner's release is if-match too (`state_lock.rs`) | Unchanged |
| Lease beats and claim | `__cluster/lease/<lock_id>/*` | Fresh keys under the owner's own lock id, which no successor watches after takeover | Unchanged. The `superseded.json` claim is no longer a gate the control plane needs to deny (§What this lets the control plane delete) |
| Table data and index files | `data/*.lance`, `_transactions/*.txn`, `_deletions/*`, `_indices/<uuid>/*`, blob sidecars | Fresh immutable keys, retrying client | Unchanged. Unreachable until a fenced publication pins them. A multipart upload to a fresh key lands whole or not at all, and only the dead process could send its Complete. A reader that lists these prefixes is the collector, which freezes its inventory before judging (`collector.rs`, `judge_staging`) |
| Detached table versions | `_versions/d<n>.manifest`, random version (`docs/dev/lance-fences.md`) | Fresh key | Unchanged. A late landing is an unreferenced file the collector reclaims |
| Collector deletes | detached manifests, orphan files, trees | Not fenced. Run under the exclusive cluster admission | A delete targets only what no retained version names and whose publishing authority is gone: the head moved past the staging's, or, new, the branch's epoch is above the staging's `omnigraph.staged_under_writer_epoch` (specified in the epoch RFC, not in the code today). A late delete from a predecessor can therefore remove only a key no live authority can reach. Native tree names are incarnation-suffixed (RFC 0042), so a delete cannot hit a recreated name |
| `optimize` configuration commit | `lance.auto_cleanup.*` keys of `main`'s `__manifest` (`optimize.rs`, `clear_stale_auto_cleanup_config`) | Not fenced. A Lance `update_config` that rebases past the publisher's commits | Moved onto the chain: a publication that asserts the holder, or removed. It removes keys that nothing reads, so it changes no state a reader sees. It is listed so that it is decided, not forgotten |
| Retired-row entry removal on `main` | `main`'s config map (`docs/dev/writes.md`, outside the publisher) | Not fenced. An `UpdateConfig` with `None` values, which Lance refuses on a concurrent write of the same key (`optimize.rs`, `remove_config_keys` comment) | Same, plus the epoch property rule above. A recreated branch writes the same key, so Lance's conflict refusal applies. Qualified by test |
| Lance ref metadata and ref unlinks | `_refs/branches/*`, tags (`branch_control.rs`, `replace_metadata`, `unlink_branch_ref`) | Not fenced; a ref name can be reused | **Below stamp 18 they are not fenceable.** At stamp 18 existence is a row on `main`, so create and delete are publications, and a native tree name is not reused. The stamp is therefore a prerequisite (§Format) |
| Graph deletion | whole graph root | Recorded in the ledger as `Started` before any removal | Fenced by the ledger claim. A `Started` record that a predecessor wrote is an outstanding authority and refuses the successor's serving (§Typed refusals) |
| Upgrade stamp route | every live branch's `__manifest` | Offline, every process stopped | Unchanged. It is the one write that is not fenced, because it has no concurrent writer by construction |
| Change-feed cursors | none under the root | Held by the consumer (contract read:5) | Nothing to fence |

### The ledger claim

At admission, after the lock is held and the first read of `state.json`, the
successor performs one conditional put of `state.json` against the version it
read. The put changes nothing except advancing `state_revision`, which
`deployment/execution.rs` already advances on every deployment write. It then
puts `operations.json` the same way with `admitted_lock_id` set. If either put
reports a conflict, a predecessor's late write landed in between; the successor
re-reads and repeats, bounded by a fixed number of attempts.

This is where the outstanding-authority check must live. The successor reads
`outstanding` from the state it is about to claim, so the check and the fence are
one conditional write: no predecessor write can add an outstanding `Started`
record between them. `admission.rs` reads the state before and after taking the
lock today and checks `outstanding` between two plain reads. The new order is
lock, read, check, claim, and the claim's success proves the checked state is
the state that stands.

A byte-changing write is required because the CAS token is the ETag
(`omnigraph-storage/src/lib.rs`, `read_text_versioned`). A put of identical bytes
keeps the ETag and would leave a predecessor's if-match valid. The strictly
increasing counter and the unique lock id make the bytes differ by construction,
with no content comparison to reason about.

### Claims on chains

The server claims `main` after admission and before it listens, as phase 3 of
the epoch RFC specifies. For a branch other than `main` the server claims
lazily, before its first publication on that branch in this lock's lifetime. The
epoch RFC rejected an implicit claim by a branch's creator and a claim at every
open because maintenance and `cluster apply` beside the server would fence it.
That objection does not apply under a cluster root: every writer there holds
the cluster lock, so there is one claimant at a time, and the lock holder's
claim is deliberate by definition. The epoch RFC left who may claim a held agent
branch unresolved; this RFC resolves it for the lock holder and leaves other
claimants as that RFC states.

Lazy claiming matters for cost. Claiming every branch at startup serialises one
S3 publication per branch before the server listens. With a few hundred
branches that is minutes. A lazy claim costs one extra version per branch per
successor, spread over use.

### Format

The epoch row needs stamp 17 and branch rows need stamp 18
(`crates/omnigraph-catalog/src/migrations.rs`, `CONTROL_FACTS_STAMP`,
`BRANCH_ROWS_STAMP`). No publish raises a branch to either: `stamp_after_publish`
writes `max(loaded, 16)`, and only `omnigraph upgrade`'s stamp-only route raises
a graph. The CLI refuses any graph inside a cluster
(`crates/omnigraph-cli/src/upgrade.rs`). So a claim on an older managed graph
fails with the message in `require_control_facts`.

What managed 0.17.x graphs are on, from the code and the control plane's pin:

- **Created by 0.17.x.** Stamp 18. A fresh graph takes `INTERNAL_MANIFEST_SCHEMA_VERSION`
  (`migrations.rs`, 18) in its manifest create commit, and a publish writes
  back the stamp it loaded, so it keeps 18 and carries the epoch row and branch
  rows.
- **Created earlier and served in place.** The control plane's pin says 0.17.1
  "serves existing format-16 and format-17 graphs in place"
  (`conformance/upstream.yaml` in `og-control-plane`). These stay at their stamp:
  16 has no epoch row and no branch rows, so it cannot claim, and its branch
  refs are unfenced.

Code cannot establish which stamp each production tenant is at. That is
a per-deployment fact, readable with `omnigraph upgrade <graph> --check` on a
direct target. The RFC therefore requires a route that stamps a cluster-managed
graph to 18 under the exclusive cluster admission, with writers stopped, a
verified backup and the existing `stamp-v14-to-v18` receipts (`docs/dev/versioning.md`).
Stamp 18 and not 17 is the requirement because it also turns the ref-file class
into publications. The server refuses a leased S3 root below 18 with
`writer_stamp_unqualified`, naming the upgrade, so a graph that cannot be fenced
is never served as if it were.

### Typed refusals

A successor refuses before its first write, so a refusal changes no state
beyond the completed lock (`admission.rs`, the comment before `captured`). The
refusal set is closed:

| Code | Meaning | Next action |
|---|---|---|
| `cluster_deployment_outstanding` | the ledger holds an outstanding deployment (a `Started` schema, birth or delete) | settle it by original id under exclusive admission (`docs/dev/control-plane.md`) |
| `writer_stamp_unqualified` (new) | the root is below stamp 18 | the stamp route above |
| `ledger_upgrade_required` | the ledger is not version 2 | `cluster upgrade-ledger` |
| `state_lock_held` | a live owner beats | none; the lease decides |

The first two are the only reasons an orchestrator keeps a writer stopped. The
process reports the code on stderr today as `[code] message`. A machine-readable
channel (exit status or termination message) is unresolved below.

### What this lets the control plane delete

On completion of phases 1 to 3, `og-control-plane` can remove, in this order:

1. the `superseded.json` IAM deny (`operator/internal/provisioning/policies.go`,
   `NoNativeLeaseTakeover`), which exists only because "the denial prevents an
   autonomous Kubernetes replacement from acquiring" the lock before operator
   checks (`intent-api/OMNIGRAPH_014_ADOPTION.md` in `og-control-plane`);
2. the unclean-exit hold path: `WriterExitedUncleanly`,
   `WriterRestartHistoryLost` and the retained-restart history logic
   (`operator/internal/controller/serving_availability.go`, `writer_hold.go`).
   A crashed writer is replaced like a clean one.

The hold remains for the typed refusals above. The control plane's
immediately shippable work, which does not depend on this RFC, is in
`og-control-plane` issue 272: retain the full termination record for diagnosis,
one `writerHeld()` predicate, one availability verdict in the Intent API, and a
typed 409 body.

## Invariants

Against [the architectural invariants](../dev/invariants.md):

- **2, one publication door.** Unchanged. The claims are publications on the
  existing chains; the ledger claim is an ordinary conditional put of the
  existing ledger.
- **4, a mutation publishes once; 5, crash convergence.** A predecessor's staging
  stays unreachable. One more proof that a staging's authority is gone is
  specified: the branch's epoch above the recorded one.
- **8, integrity failures are loud.** `writer_fenced` and the refusals above are
  typed.
- **11, bounded failures.** The ledger claim retries a fixed number of times; every refusal is typed and terminal.
- **12, one source of truth.** Safety has one owner, the storage fence. The
  operator's evidence no longer competes with it. The claim writes no fact the
  lock and ledger do not already hold.
- **13, evidence matches the boundary.** §Evidence.

Deny list: "process-local locks presented as distributed writer fencing" stays
rejected, and this RFC removes the case where the lease and the lock were read
as one. A lease says when, a fence says whether.

Known gaps this RFC leaves, stated so they are decided: the Upgrade stamp route
is unfenced and relies on stopped writers; a request on the wire can still land
late, and the design makes its landing harmless for each class and does not bound
its delay; a chain a successor has not yet claimed can receive a predecessor's
last publication, which E4 already covers as an unknown outcome.

## Compatibility and reversibility

- **Storage.** Stamp 18 is required, as above. The operation record gains an
  optional field. `operations.json` and `state.json` both use
  `deny_unknown_fields`, so a binary older than this RFC refuses a record
  carrying `admitted_lock_id`. `state.json` gains no field, which keeps its
  stated constraint that an older binary can still read it
  (`crates/omnigraph-cluster/src/operations.rs`, module comment).
- **`state_revision` side effect.** Every admission advances it. Callers that
  compare it to detect change (`DeploymentStatus`, authorization bases in
  `authorization.rs`) see a bump per restart. A plan authorized before a
  takeover is refused on its base afterwards, which is the intent.
- **Wire.** One new refusal code. No existing field changes.
- **Mixed binaries.** Before the stamp route, as today. A server binary without
  this RFC's claims continues to work on an unclaimed root, and is refused with
  `writer_fenced` on a claimed one.
- **Revert.** Remove the claims and the new code; the epoch rows stay readable by
  a binary that keeps the row kind. The stamp route is the one irreversible step
  (downgrade is export and load, as in the epoch RFC), so it ships last and
  separately.

## Alternatives

| Alternative | Why not | What it trades away |
|---|---|---|
| An evidence gate in the operator: admit a successor only when pod, node and ledger evidence proves the predecessor stopped | It compensates for fence gaps. Its inputs (a terminated container, a node that reads Ready) can be true while a request is still on the wire, and its ledger read races the dead writer's late write. It would be deleted when the fence closes | Quick relief for one repository against a safety argument that cannot be completed |
| One cluster-wide epoch on `main` | A branch publication is a compare and swap on its own chain. A generation stored on `main` is not on that chain, so a late publish at a branch slot conflicts with nothing. Reading it per publish adds a request and is still not atomic with the put. The epoch RFC reached the same conclusion for another reason: it fences every other branch's writer | One claim at startup against a fence that does not hold |
| Claim every branch at admission | Serialises one S3 publication per branch before listening | A simpler rule against startup minutes at hundreds of branches |
| A generation counter in `state.json` | `state.json` must stay readable by older binaries; `state_revision` already advances and changes bytes | A dedicated name against a format change |
| A conditional delete for the collector | The backend has no conditional-delete guarantee (`docs/dev/control-plane.md`) | A stronger primitive against an unqualified one; reachability is the fence instead |
| A lease with a longer timeout | A lease says when, never whether; a paused or partitioned owner wakes after any timeout | None; it is part of today's design |

## Evidence and tests

Following [the testing map](../dev/testing.md). Every row of §Write classes has a
test, and no test passes by waiting.

- **DST oracle** (`crates/omnigraph-dst/src/harness.rs`, `WorldOp::WriterClaim`
  and its oracle). Extend the world with a predecessor's late write of each
  class: a branch publication, a ledger put, an operation-record put, a
  collector delete, a configuration commit and a ref operation, each issued
  after the successor's claim. Oracle: after the claim at version `v`, no
  request from a process below the claim changes any state a reader observes.
  The actors share one process registry today (epoch RFC), so the extension
  models two processes with two registries, not one holder.
- **Failpoints** (`crates/omnigraph/tests/failpoints.rs`,
  `run_rfc023_external_writer_action`, and `crates/omnigraph-cluster/tests/failpoints.rs`).
  Park the predecessor before each write of the table, take over, run the
  successor's claims, release the predecessor, and assert its request is
  refused or lands on an unreachable key. Add: a late ledger put after the ledger
  claim; a late `Started` record between the successor's read and its claim
  (the claim must conflict, re-read and refuse with
  `cluster_deployment_outstanding`).
- **Lease and lock units** (`lease.rs`, `state_lock.rs` in-source tests under
  paused time). Unchanged; add the admission order test: lock, ledger claim,
  `main` claim, listen.
- **S3 suites** (`crates/omnigraph-cluster/tests/s3_cluster.rs`, gated on
  `OMNIGRAPH_S3_TEST_BUCKET`). The takeover journey on a real bucket: SIGKILL a
  server holding an in-flight publication and a ledger write, start a successor,
  assert acknowledged commits, branch heads and the typed refusal when a
  `Started` record exists. A skip on a configured CI backend is a failure.
- **G9 conformance.** `og-control-plane`'s `conformance/upstream.yaml` lists no
  suite today. This RFC names the one that lands there: gate `G9`, package
  `omnigraph-cluster`, test `takeover_fence`, a test file exercising the DST
  and failpoint cases above against the pinned commit. G9 requires proof of "no
  accepted stale mutation after transfer" (`og-control-plane`
  `specs/00-RFC-Main.md`).
- **Stamp route** (`db::upgrade::tests`). A cluster-managed graph at 16 is raised
  to 18 under exclusive admission, keeps its history and heads, and is then
  claimable.
- **Real kill.** A disposable managed S3 cluster, acknowledged writes, a memory
  hog under a low limit for a real OOM kill, a kubelet retry and an operator
  restart mid-way. This is og-control-plane's acceptance for issue 272 and runs
  on the control plane's harness once phases 1 to 3 ship.

Acceptance: every test above green on S3; the DST oracle reports no state
changed by a late request of any class; a successor serves after SIGKILL with
no operator action when the ledger is clean and refuses with the typed code
when it is not.

## Rollout

1. **Ledger claim and admission order**, with `writer_stamp_unqualified` not yet
   enforced. Shippable alone: it closes the ledger class on every S3 root and
   changes no format. The stale-ledger race in the tests above is the
   evidence.
2. **`main` claimed after admission** (phase 3 of the epoch RFC) **and lazy claims
   on first publication**, on graphs already at stamp 17 or above. Depends on the
   epoch RFC's phase 2 and on direct writers running `--claim`.
3. **The collector's epoch rule and the configuration commit** moved onto the chain
   or removed. Shippable with 2.
4. **The cluster-managed stamp route and `writer_stamp_unqualified` enforced.**
   The only irreversible step. Ships last and separately, one cluster at a time.
5. **The G9 suite lands**, the control plane bumps its pin and deletes the IAM
   deny and the unclean-exit hold.

`implementation` moves to `in-progress` at phase 1 and to `complete` at phase 5.
Phases 1 to 3 improve safety for graphs that are already at 17 or above and
restore service only there; a graph below 17 gains nothing until phase 4.

## Unresolved questions

- **Does the claim share `state_revision`?** The RFC chooses it to avoid a format
  change. The alternative is a dedicated optional field with a ledger version
  bump. Decide with the maintainers of `deployment/execution.rs` before accepting.
- **How the typed refusal reaches an orchestrator.** `stderr` text carries it
  today. An exit status per code, or a termination message at a configured path,
  must exist before the control plane can map a refusal to a hold without
  parsing logs.
- **Who may claim a held agent branch that is not the lock holder's.** Left as
  the epoch RFC states it.

## Decision log

- 2026-11-29: Created, from the investigation of og-control-plane issue 272 and
  its stress test. The decisions, each with what it rejects:
  - **Safety is the storage fence.** Rejected: an operator evidence gate, which
    compensates for gaps and races the dead writer.
  - **Per-branch epochs stay; the ledger is claimed once.** Rejected: a
    cluster-wide epoch, which is not on a branch's compare-and-swap chain.
  - **Lazy claims for non-`main` branches.** Rejected: claiming every branch at
    admission, which serialises startup by branch count.
  - **Stamp 18 is the managed-graph prerequisite.** Rejected: stamp 17 alone,
    which leaves ref files unfenced.
  - **The epoch RFC is not rewritten.** This RFC extends its scope from the branch
    chain to every mutable write and depends on its phases 2 and 3. No sentence
    of that RFC is superseded.

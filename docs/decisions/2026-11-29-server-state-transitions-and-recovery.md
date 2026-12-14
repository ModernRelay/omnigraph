# Server takeover and recovery on an object store

**Decides:** a successor never proves that the earlier owner stopped: its claim and stamps take the versions that owner could still win, no object name is used twice, and a delete follows a published release, so a late request loses, lands unread or is harmless.
**Contract:** keeps E1, E2, E4, E7, branch:1, reclaim:3
**Code:** `crates/omnigraph-cluster/src/admission/stamps.rs`, `crates/omnigraph-cluster/src/store.rs`, `crates/omnigraph-cluster/src/types.rs`, `crates/omnigraph-catalog/src/writer_epoch.rs`, `crates/omnigraph-catalog/src/cleanup_release.rs`, `crates/omnigraph/src/db/omnigraph/collector.rs`, `crates/omnigraph-server/src/lib.rs`

## Context

An object store checks no owner on a request, so a successor cannot prove that the earlier owner stopped. A killed server's conditional manifest write can arrive after two successors served, and it lands if nobody took the version it names. Three more effects were open. `cleanup` decided privately what to drop, so a stalled run could delete what a later branch pins. A graph declared again reused every object name of the removed one. A late conditional put to the ledger or the operation record landed if the object was unchanged.

## Decision

- A takeover of a branch is complete once the successor's claim exists on that branch's chain ([writer epoch fence](2026-11-09-writer-epoch-fence.md)). There is no server-wide handoff record.
- The ledger carries an admission stamp: the lock ID and an admission generation. Only the holder of the current lock transfers it, and a transfer raises the generation by one. The operation record copies the same pair. A stamp never advances `state_revision`.
- Every control-object write compares its admission with the stamp and puts conditionally on the version it read. A higher generation, or another lock ID at that generation, is refused `cluster_admission_superseded`.
- An admission submits at most six stamp attempts per object. Exhaustion is `cluster_stamp_contention`: completed stamps stay and no dependent work starts.
- A managed graph handle captures the admission that opened it. A claim writes that generation into the epoch row. A claim or publish under an older generation is refused. A new admission publishes a fresh claim even when the process still holds the epoch.
- The server stamps both control objects before it serves. It claims `main` of each graph before that graph becomes writable, at boot and at online activation.
- Direct apply, exact-ID reconciliation and direct CLI graph writes stamp the ledger under their own lock before their first effect. A direct write to a branch another owner claimed needs `--claim` and the `branch_claim` permission.
- Ledger v5 records each graph's root by name, `<id>.<incarnation>.omni`. Accepting a create allocates the name before the first graph write. The name resolves under the root the ledger is read from. Removing a graph deletes its recorded root, and declaring the ID again allocates a new incarnation.
- Graph access refuses an earlier ledger version. There is no in-place conversion to v5.
- At graph format 20, `cleanup` publishes its retention decision on `main` before it deletes: a preparation, then an inventory of merge-input tags, then a completed release. Only completion authorizes deletes. A release holds a floor for each branch incarnation and the exact exceptions below it. Floors only advance.
- Every `cleanup` first checks its writer authority against a fresh read of `main`. On a claimed root a displaced or never-admitted caller gets `writer_fenced` before any delete.
- A fork or a merge whose input a completed release excluded is refused as reclaimed. Missing bytes alone never prove a release.
- `branch list --detailed` reports `held`: a fresh read of the chain's head shows the claim of this handle's admission. Readiness says nothing about an earlier owner.

## Rejected

- **Prove that earlier owners stopped and their requests settled:** no store reports that a dead client's request will never arrive.
- **The lease alone, or one more wait interval:** a paused holder wakes after any interval.
- **A server-wide handoff record:** a second authority to keep in step with the chains.
- **Validate before each delete without publishing:** the validation is stale when the delete is sent.
- **Rely on the store to refuse a delete:** support differs by backend and is absent on local roots.
- **Refuse to declare a removed graph ID again, or mark the old root:** the refusal makes a name permanent, and a late delete can remove the marker.

## Not built

- Nothing claims a branch other than `main` after a restart, so a takeover is complete on `main` only until an explicit claim.
- A branch delete publishes its tombstone before the retired row, so a delete an earlier owner began can finish after the successor's claim.
- The sweep of files no manifest names still rests on a bound on the collector's clock offset.

---
rfc: "2026-11-09-writer-epoch-fence"
title: "Writer epoch fence on the branch manifest"
track: maintainer
status: draft
implementation: in-progress
authors:
  - azimafroozeh
created: 2026-11-09
updated: 2026-12-20
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - "Decide who may take over an already claimed named branch on a managed graph after restart."
  - "Decide whether GQ needs a branch claim statement and, if so, its spelling under ADR 0055."
---

# RFC: Writer epoch fence on the branch manifest

> [Server state transitions and recovery](../adr/2026-11-29-server-state-transitions-and-recovery.md)
> binds a managed graph's branch claims to the admission that opened the handle
> and defines the fresh read behind the detailed listing.
> Historical: the process-only holder on a managed graph and the cached detailed listing.
> Current: the branch epoch, publication and settlement rules below, with the
> admission and reporting changes in §User and operational behavior and §Design.

The [writer epoch guide](../dev/writes.md#writer-epoch) describes the shipped
engine checks. The [operator guide](../user/operations/troubleshooting.md#writer-epoch)
covers the current controls. The standalone `branch claim` command, HTTP route
and GQ statement below remain proposals.

This draft keeps [E2, E4 and the versions boundary](../dev/contract.md).
The one-writer restriction in G2 remains in force.

## Summary

Every graph branch gets a ***writer epoch***, a number on the branch's own `__manifest` naming the generation of the process allowed to move its head. A process ***holds*** an epoch for a branch only after a ***claim*** it published landed, a publication writing the next epoch onto the ***chain***, the branch's numbered `__manifest` versions; a reload never raises what a process holds, and a refusal clears it. Every publication that moves a branch head asserts the held epoch against the rows the publisher reloads on each attempt and is refused on a mismatch with the typed, non-retryable `WriterFenced`. After a takeover the older generation's publishes cannot land. On its bound branch, while it holds it, a process can skip specific probes: its writes take the ***installed head***, the head the handle's coordinator keeps for its bound branch and the last publish there installed, as their authority, and its `Latest` reads bind the ***installed snapshot***, the snapshot of that head. The epoch is a ***control fact***, a `__manifest` row that changes no `table` row and no schema contract and records no graph commit; a claim moves no head and costs at most one version.

This is delta 7 of ADR 0013, "Monotonic `writer_epoch` in `__manifest`, CAS-claimed at writer init, checked on every publish", built as a control fact and claimed deliberately, never at writer init (Alternatives).

The next `__manifest` version is written only if absent. Ordinary writes
keep `ExactGraphHead`. Schema apply, branch control and `cleanup` still
require a single writing process. Deciding that a writer is gone stays
outside the engine.

## Motivation

The problem before writer epochs was as follows.

Writer exclusion across processes is a sentence and two deployment-level locks: "Run one mutation-capable writer process per cluster" (`docs/user/deployment.md`), the cluster admission lock that servers and direct CLI writers acquire, and on Azure the Blob lease of `omnigraph-azure-admission` (`docs/dev/architecture.md`). No publish checks either. The deny list names the gap: "process-local locks presented as distributed writer fencing" (`docs/dev/invariants.md`). Every handle of one root shares one `WriteQueueManager` through `for_root` (`crates/omnigraph/src/db/write_queue.rs`); two processes share nothing.

The commit path is safe across processes: a publish lands only if the branch's head commit id and native branch identifier equal the ones its `WriteTxn` captured (`check_publish_precondition`, `crates/omnigraph-catalog/src/publisher.rs`) and the version is written only if absent. It cannot express ownership. Under one writer per branch, an agent's branch moved by the server that took the write and `main` by the cluster lease holder, a server that stalls, is replaced by a successor and wakes can publish with its head precondition intact, and the branch has two writers. A lock timeout does not close this: a paused holder wakes after any timeout and its late write carries no "now" the store can check.

ADR 0013 named the guard, delta 7: a monotonic `writer_epoch` in `__manifest`, a true cross-process conditional write, checked on every publish. Its step 5 bundled the epoch with the sidecar `PublishPlan`, delta 6; [ADR 0067](../adr/0067-detached-table-commits.md) removed the sidecar; the epoch remained unbuilt at that point.

The same gap costs every operation a head read before the fence, because no process can know the head is its own: one HEAD request before each warm read of the bound branch (`crates/omnigraph/tests/integration/warm_read_cost.rs`) and two probes per write, one at `open_write_txn` and one beside its staging in `early_revalidation` (`crates/omnigraph/src/db/omnigraph.rs`). A fence makes them redundant on a held bound branch; for `omnigraph-server`, whose handle is bound to `main`, that branch is `main`.

## User and operational behavior

A branch starts at epoch 0. The current format already includes the
writer epoch. A standalone engine may claim a branch explicitly. A cluster
server claims `main` under its admission before opening the graph to writes.
The following design includes proposed controls for other branches.

- **Proposed `branch claim <name>`** (CLI, direct or served; HTTP `POST /graphs/{graph_id}/branches/claim`, body `{"branch": "<name>"}`, a fourth `BranchAction`, `200 {"writer_epoch": N}`; in GQ a possible fifth branch statement on the grammar of [ADR 0055](../adr/0055-gq-branch-statements.md), dispatched like `branch create` at the `mutate` door and returning one row with one column `writer_epoch`) raises the branch's epoch by one, unless the caller already holds it on this branch incarnation, and makes the caller its ***owner***. On a managed graph, holder identity includes the admission that opened the handle. The process that will write runs it: the successor for a handed-over branch, the admitted server for `main`, the server that created an agent branch right after `branch_create`, and the server that receives an explicit claim for a named branch after restart. Who may trigger that takeover remains open (§Unresolved questions). A claim by a process that exits leaves the branch without an owner until the next claim. Every claim is explicit. A new claim publishes one version without moving the graph head. A standalone caller may claim at any epoch. A managed caller must pass the admission check in §The check. A lost acknowledgement is settled inside the operation (§The claim).
- **`--claim`** runs the claim and the direct operation in one process.
  On a managed graph it supports `main` only. Eligible commands publish
  or run a confirmed cleanup. An earlier claim by another CLI invocation
  expires with that process.
- **The refusal.** `WriterFenced { held, read, current }`: registry code `writer_fenced`, HTTP 409, `disposition.action` `refresh`, `disposition.effects` `none`, detail `writer_fenced: {held, read, current}`; `held` the process's epoch, absent when it holds nothing; `read` the epoch a claim read, present only when a claim is refused; `current` the rows' epoch; `is_retryable_publish_conflict` false. The staging is unreferenced and the collector reclaims it. The refusal clears only the holder used by the attempt. A managed handle keeps its captured admission on every retry. A superseded admission retires its handles and leaves the successor's holder intact. The caller reads `branch list --detailed` from the successor or by direct CLI, never from the fenced process, compares the epoch with the one it recorded, and claims only as a deliberate takeover. A client answered `writer_fenced` by a server holding nothing resends through the server the orchestrator routes the branch to; the detail names no server.
- **A process holding nothing on a claimed branch** cannot move its head.
  Use a served maintenance route where available, such as
  [remote optimize](../adr/2026-10-29-remote-optimize-through-the-serving-owner.md)
  when enabled. For direct maintenance on a stopped cluster use `--claim`
  on the command targeting `main`. A new serving admission must claim again.
- **A claim aborts a concurrent schema apply or settlement** on the branch with `ReadSetChanged`: both publish under `ExactGraphVersion`, refused on a version move, not retried, as `optimize`'s configuration commit already does to them.
- **`branch list --detailed`** (HTTP `GET /graphs/{graph_id}/branches?detailed=true`) gains `writer_epoch`: a required integer, `0` without a row or with only a row copied from the fork source, a row defined below as inherited. The listing also reports `held`. For each branch the process holds, it reads the current head from storage and compares the branch incarnation and epoch with the holder. On a managed graph the row must also match the handle's admission generation. Ordinary reads keep their existing probe rules.
- **Policy.** The claim takes its own action, `branch_claim`, target-branch scoped like `branch_merge`; a claim a request or `--claim` triggers is checked as `branch_claim` for that actor, a claim the server runs on its own behalf, after `branch_create` or after admission, is not policy-checked.
- **Operator responsibility.** The engine exposes the epoch and whether the answering process holds it. When an orchestrator directs a branch takeover, it records the epoch its successor claimed, decides by heartbeat, timeout or inspection, has the successor claim, and stops or restarts the fenced process, whose reads of its bound branch stay stale until its next publish is refused. The promise: once the claim's version exists, no publish by a process holding a lower epoch, or none, lands on that branch; of two claims racing for one branch, exactly one holds it.
- **The owner's probe savings.** While a process holds its handle's bound branch, an ordinary write can skip head probes around staging and a bound-branch read can skip its initial probe; both use the snapshot of the owner's last publish, which a handle other than the one that published reloads once (§The owner's probes). The [writer epoch guide](../dev/writes.md#writer-epoch) lists the captures that still probe. The publish's load of the rows remains. A held branch that is not the handle's bound branch, and every branch a process holds nothing on, probes as today; for `omnigraph-server` that bound branch is `main` (Design). The window: after a takeover the older owner's reads are stale until its next publish is refused, which clears its holder; an owner that only reads is stale until the orchestrator stops or restarts it.

## Design

### The row

A control-fact row on the branch's own `__manifest`:

```text
object_id    = "writer_epoch"
object_type  = "writer_epoch"
metadata     = {"epoch": 3, "native": "agent-7.01JC…", "attempt_id": "01JD…"}
```

`epoch` is the generation; `native` the native branch the claim was published on; `attempt_id` the ULID the claiming operation minted before its first attempt, the control fact's identity as [Graph access and cross-process writes](../adr/2026-10-16-graph-access-serving-and-cross-process-writes.md) requires. The payload rides the `metadata` column as the `schema_contract` row's does; no record field is added. `ManifestRows` carries it as one optional field, the loader accepts the object type, `to_batch` emits it, and `ManifestState`, with the catalog `Snapshot` that copies its fields, carries the resolved epoch: the row's `epoch` when its `native` is the chain's, else 0. At most one row per branch.

A managed claim also writes the admission generation issued by the cluster ledger. Standalone claims use the row above.

A branch without a row is at epoch 0. A branch created from a source branch at version `v` carries the source's rows at `v`, this one included; a row whose `native` is not the chain's own is ***inherited*** and reads as 0. The new branch's first claim replaces it.

### The holder

A process holds, per root identity and branch name, the epoch of the last claim it landed, in a process-wide registry beside `for_root`'s (`crates/omnigraph/src/db/write_queue.rs`), not in the `WriteQueueManager`, which handles hold by `Arc` and the registry by `Weak`. Set only by a landed claim; never refreshed from a reload, reopen or read; cleared by a `WriterFenced` refusal; ends with the process. A process that has not claimed, or was refused, holds nothing.

The entry carries the native branch its claim was published on, as the row does. An entry whose native is not the chain's own is dropped by the publish or claim whose load finds it, and the process holds nothing there: a branch recreated under its name starts at epoch 0 on a new native branch, so what a process held on the deleted one never counts on it, equal epochs included.

For a managed graph, holder lookups, updates and withdrawals use the handle's captured admission and branch incarnation. This also applies to retries and delayed completions. A later admission in the same process must land its own claim.

The entry also carries the chain version of the process's last publication on the branch, through any handle, the claim included: each publication it lands raises it and nothing else does. The probe skip compares it (§The owner's probes).

### The check

The check runs in `publish_attempts`, on every attempt, over the rows `load_publish_state` loaded, before `check_publish_precondition`, for every precondition kind; `check_publish_precondition` gains one arm, the claim's kind (§The claim), the identifier compare alone, and is otherwise unchanged. No request. The rows' epoch is the resolved epoch above.

An ordinary publish asserts the holder, resolved against the chain's native (§The holder): nothing held and rows at 0, proceed at 0; holds `E` and rows at `E`, proceed; else `WriterFenced { held, current }`, not retryable, and the holder is cleared. A claim asserts what its first load read: `E` is the resolved epoch of the claim's first attempt; every retry asserts rows at `E` and writes `E + 1`; rows elsewhere, `WriterFenced` with `read` the `E` it read. A standalone claim by the holder of `E` with rows at `E` returns `E` without publishing. On a managed graph, each attempt first checks the row's admission generation against the handle's captured admission. A higher generation refuses the claim before the put. Reusing a held epoch also requires the captured admission to hold that epoch on this branch incarnation and its generation to match the loaded row.

### The claim

`Omnigraph::claim_branch_writer`, reaching the catalog's `claim_writer_epoch`: a publication whose only change is the row, under a precondition of its own, `PublishPrecondition::ExactBranchIdentity { branch, branch_identifier }`, the name and identifier captured at the claim's first load; its arm in `check_publish_precondition` runs the identifier compare and returns before the head compare, so a branch recreated under the same name refuses the claim and a moved head does not. No other path writes the row. It is the first control-fact publication, a third kind beside a row publication with lineage and a no-op: no lineage intent, the loaded head unchanged, no `check_head_record` (the publisher's check that the loaded head matches the lineage row), no history settlement, `parent_commit_id` empty, `after_publish` with no new commit, the version put, and the lost-acknowledgement arm, which today returns in doubt for a publication without lineage, reading the attempted version's `writer_epoch` row instead. A publication that changes `table` rows or the schema contract records a graph commit. A publication of control facts alone records none. [Graph access and cross-process writes](../adr/2026-10-16-graph-access-serving-and-cross-process-writes.md) records the proposed drop record as unbuilt.

A lost acknowledgement is settled by the graph-access RFC's read-back: the attempted version holding a `writer_epoch` row with this attempt id is the claim landed; another's attempt id with no acknowledgement, lost; after an acknowledgement, or when the read-back fails, in doubt. Lost answers `writer_fenced` with `read` the epoch read; in doubt answers `outcome_unknown`, `disposition.action` `reconcile`, and the caller reads `branch list --detailed` before claiming again. The head read-back cannot tell two claims apart, which is why the attempt id is on the row.

Two claims racing read `E` at chain version `N` and target `N + 1`: one lands with `E + 1`; the other's retry finds `E + 1`, not `E`, and is refused.

### The race with a late write

The successor's claim and a write by the owner holding `E` both target `N + 1`. The older write lands first: a legitimate last write of its generation; the claim's retry reloads, the rows are still at `E`, its precondition reads no head, it lands at `N + 2`; the older generation's next publish asserts `E` against `E + 1` and is refused. The claim lands first: the older write's retry asserts `E` against `E + 1` and is refused, its staging unreferenced. The version number orders both, which is why the epoch lives on the chain the publisher compares and swaps on.

### The proposed collector change

`StagingWitness` records `omnigraph.staged_against_branch_incarnation` and `omnigraph.staged_against_graph_head` (`crates/omnigraph-core/src/staging.rs`); this RFC adds `omnigraph.staged_under_writer_epoch`, the staging process's held epoch or 0. `judge_staging` gains one Dead case before the head comparison: a recorded epoch below the branch's resolved epoch in the run's snapshot. `BranchView` gains the epoch from the `Snapshot` the collector opens per live branch, which carries it from `ManifestState` (§The row); a staging without the property is judged by head alone; no age enters.

### The owner's probes

The probes are head reads the fence makes redundant: on a held branch no other process can move the head. Today a write probes the head at `open_write_txn`, again beside its staging puts in `early_revalidation`, and revalidates under its gates in `revalidate_write_txn_with` (`crates/omnigraph/src/db/omnigraph.rs`); a `Latest` read on the bound branch probes in `resolve_target_inner` through `probe_latest_incarnation`. The installed head exists for the handle's bound branch only. While the process holds that branch all four sites skip: the write takes the installed head as its authority, the object `write_authority_for_known_branch` builds today, no probe runs beside staging, revalidation compares against the installed head alone, the read binds the installed snapshot. The installed head is a handle's own: each `Omnigraph` open builds its coordinator, a publish installs on the handle that ran it (`install_coordinator`), and a view from `with_runtime_bindings` shares its parent's. A second handle of the owner process would otherwise never see the first one's publishes, so a handle skips only while its installed head is not behind the version the holder records (§The holder), a comparison in memory; behind it, the handle reloads its head, as it does today when a probe finds the head moved, with no head read before, and then skips. A held branch that is not the bound branch probes as today; `omnigraph-server` opens its handle bound to `main`, so its skip reaches `main` and the agent branches it holds keep their probes. The publish's load in `publish_attempts` remains and asserts the epoch.

A wrong assumption costs a write nothing new: on a held branch a claim is the only publication of another process that lands, so the owner's publish after it is refused at its load with `WriterFenced`, the holder is cleared, and the write is refused; nothing redoes it. `optimize`'s configuration commit, outside the publisher (§Publications outside `publish_prepared`), moves the version and neither a row nor the head: a read binds the same rows and a write lands past it, as today. It costs a read staleness: rows from before the successor's publish until the owner's next publish is refused and clears the holder, or until the orchestrator stops the owner. On an unclaimed branch nothing is held and nobody skips. Two developer-guide passages change: the bound-branch revalidation sentence of `docs/dev/writes.md` and the read-view freshness paragraph of `docs/dev/architecture.md` each gain the clause that the installed head is the complete authority while the process holds the branch's epoch.

### `main` and the lease

The admitted server claims a managed graph's `main` at boot or online
activation before installing a writable handle. A fresh deployment also
orders this claim before preparing an existing graph's schema intent.
The Azure admission wrapper starts the server and publishes nothing.
Standalone engines have no cluster admission. Their processes can use
`Omnigraph::claim_branch_writer`.

### Publications outside `publish_prepared`

The epoch check applies to every publication that moves the branch head,
including a schema apply and publication of a proposal. Staging a detached
candidate carries the epoch without asserting it.
[Branch existence in the catalog](../adr/2026-11-19-branch-row-in-the-catalog.md)
settled branch control. Registration and retirement assert the epoch on
`main`. A tombstone ends the branch's chain without an epoch assertion and
leaves its `writer_epoch` row intact.

### Sibling sentences this RFC amends

On acceptance this RFC supersedes these sentences of [Graph access and cross-process writes](../adr/2026-10-16-graph-access-serving-and-cross-process-writes.md), §Engine, cited at the last revision of its RFC text. That decision is now a frozen ADR, so the replacement sentences are this RFC's own:

- **[`:738-741`](https://github.com/ModernRelay/omnigraph/blob/88f3275db9d159970f8df296ed86d2bff32c4435/docs/rfcs/2026-10-16-graph-access-serving-and-cross-process-writes.md#L738-L741)**, the control-fact definition, "a branch's tombstone on its own chain, a branch's registration on main, and a proposal's drop record on its target branch's chain": gains "and a branch's writer epoch on its own chain".
- **[`:744-746`](https://github.com/ModernRelay/omnigraph/blob/88f3275db9d159970f8df296ed86d2bff32c4435/docs/rfcs/2026-10-16-graph-access-serving-and-cross-process-writes.md#L744-L746) and [`:748-752`](https://github.com/ModernRelay/omnigraph/blob/88f3275db9d159970f8df296ed86d2bff32c4435/docs/rfcs/2026-10-16-graph-access-serving-and-cross-process-writes.md#L748-L752)**, "`check_publish_precondition` fails closed, whatever the precondition, when a fact names the attempt's branch, name or candidate" and the refusal table: gain a fourth row, the writer epoch on the branch's own chain, refusing when the rows' epoch is not the one the attempt holds, `writer_fenced`; and the sentence "the writer epoch is checked in `publish_attempts` before the precondition, the other facts in `check_publish_precondition`".
- **[`:898-899`](https://github.com/ModernRelay/omnigraph/blob/88f3275db9d159970f8df296ed86d2bff32c4435/docs/rfcs/2026-10-16-graph-access-serving-and-cross-process-writes.md#L898-L899)**, "a fact that does not name them never makes them refuse": becomes "a fact that does not name them never makes them refuse; the writer epoch names no attempt and refuses a whole generation by comparison".

## Invariants

Against [the architectural invariants](../dev/invariants.md):

- **3, one coherent accepted view.** The epoch is the process's holder, set by a claim, asserted at the publish's load, never revalidated from a reload; an ordinary publish's retry asserts the same holder, a claim's the value its first load read. On a held bound branch the fence makes the installed head the complete authority, so the revalidation reads nothing and the write's view is still one view captured once. Freshness: today a bound-branch capture reflects every publish completed before its probe, from any process; on a held branch it reflects every publish the owner process completed, through any of its handles, and after a takeover may omit the successor's until the older owner's next publish is refused or the orchestrator stops it, a stated bound. A process holding nothing keeps the probe.
- **5, crash convergence.** One more proof that a staging's authority is gone, the branch's epoch above the recorded one; age proves nothing; no side record.
- **8, integrity failures are loud.** `WriterFenced` is typed.
- **11, bounded failures.** `WriterFenced` is not retried; the claim's read-back is bounded by the publisher's attempt budget.
- **12, one source of truth.** The row is the only record of the branch's epoch; the process's holder is a copy of what it published, never commit authority. The lease says who may claim `main`, the row says that a claim landed. The row carries no fact the chain already holds.
- **13, evidence matches the boundary.** Compatibility, refusal, crash and rebuild evidence on checked-in instruments, below.

Deny list: "process-local locks presented as distributed writer fencing" is what this RFC stops relying on; the gates stay contention optimizations. "Silent retries" and "acknowledgement before durable graph visibility" are untouched: a claim is acknowledged when its version exists, a refusal is never retried.

The [support boundary](../dev/invariants.md#current-support-boundaries)
still requires one writer process. Cleanup checks its authority on `main`
before inventory and again before the sweep. A takeover can still overlap
individual deletes and the removal of a retired entry. The `optimize`
configuration commit also carries no epoch assertion.

No invariant is weakened.

## Compatibility and reversibility

[Internal format registry](../adr/2026-12-03-internal-format-registry.md)
superseded ADR 0064. A cluster upgrades its processes together. Each
branch and retained commit must pass the same [catalog admission
checks](../dev/versioning.md#current-storage-contract). Publishing checks
the input stamp and writes the current stamp. An incompatible root stays
with its originating build. Moving its data requires an
[export and rebuild](../dev/versioning.md#rebuild) in a fresh root.

The proposed claim interfaces would reuse `branch_claim` and
`writer_fenced`. They require no new storage stamp or Lance behavior.
The [branch grammar](../adr/0055-gq-branch-statements.md) shipped. Whether
to add an explicit claim statement is still open.

## Alternatives

| Alternative | Reason not selected |
|---|---|
| No epoch: the cluster admission lock, the Azure lease and the one-process rule, as today | The minus-one design. Fails at the takeover: a stalled lock holder wakes after a successor started, its head precondition holds, its publish lands, two writers share a branch. Outside today's support boundary, which the one-writer-per-branch direction requires lifting |
| A claim at every writer init (SlateDB; ADR 0013's "CAS-claimed at writer init") | Every open would fence the previous opener; maintenance and `cluster apply` beside the server would fence the server on every run. A deliberate claim keeps the takeover a decision |
| The epoch in its own object, `__fences/<branch>`, by `write_text_if_match` | One more GET per publish or a cached value; two objects, two orders; the e_tag put is emulated on the local backend ([Storage outcomes per operation and restartable ownership](../adr/2026-10-19-storage-outcomes-and-restartable-ownership.md)), which ADR 0013 ruled out for the epoch. The chain is what every publish reads |
| The epoch in the Lance ref's `BranchContents` metadata | `replace_metadata` is "one-object publication, without a native CAS" (`crates/omnigraph-core/src/branch_control.rs`): two claims both land |
| A lease with a timeout, in the engine | A paused holder wakes after any timeout; a late write carries no "now". The lease decides who may claim; it cannot fence |
| One epoch per store | A takeover on one branch fences every other branch's writer |
| One designated writer process, no fence | The boundary stays a sentence; direct CLI, `cluster apply` and maintenance remain second writers. Routing composes with the fence |
| Adopt the rows' epoch on a process's first publish | A restarted old owner is a new process and rejoins a branch a successor holds. Refusal makes every rejoin a visible claim |
| An implicit claim by the branch's creator in its first publish | Saves one publish per agent branch and costs a two-valued holder state, a first-publish path that writes lineage and the row together, a policy hole (an actor allowed to create but not to claim would claim) and a contradiction with every "deliberate" sentence |
| Keep the probes on a held branch | One head read per warm read and one per write for a fact the fence already establishes; the probes stay where the fence does not reach, every branch a process holds nothing on |
| Skip the write probes only, keep the `Latest` read probe | The read probe is the larger count and the same fact; keeping it buys a reader of the owner nothing the owner's own publishes do not already install |
| A holder that is a number per branch name, with no native | The epoch restarts on a branch recreated under its name, so a process that held the deleted branch at `E` passes the check on the new one at `E`: at 1 for every branch a server creates and claims once |
| One installed head shared by every handle of a process; or the probe skip only for a process with one handle | The first moves the coordinator out of the handle, a change larger than the fence; the second turns the skip off when a second handle opens. The holder's version is one comparison in memory |
| Maintenance on a claimed branch through served routes only | `schema apply`, `index build` and `index rebuild` are direct commands with no served route, so every claimed branch would lose them until one exists. `--claim` keeps the direct commands and keeps the claim explicit |

Precedent audit. Origin: ADR 0013 delta 7, a `writer_epoch` field of its `PinnedSnapshot` and `Expectations`, never built; here a control-fact row, claimed deliberately. ADR 0013 exempted maintenance commits from the epoch; this RFC fences every publication through the publisher and leaves what sits outside the publisher unfenced (Invariants). Nearest landed pattern: `StagingWitness`, the authority a publish compares on recorded in the staged transaction; the epoch property extends it. The `schema_contract` row: a non-table row with its payload in `metadata`. The stable-identity `Allocator` (`crates/omnigraph-compiler/src/catalog/schema_ir.rs`) rests on the contract's `ExactGraphVersion` publication and the main-only schema rule, not on a single-writer rule. SlateDB keeps `writer_epoch` inside its own manifest, the object it compare-and-swaps, and fails the old writer's next operation with `Fenced` (`slatedb/src/manifest/store.rs`, `slatedb-txn-obj/src/lib.rs`); it diverges in four places: a bump at every writer open, a check on every manifest refresh, a separate `compactor_epoch` for maintenance, a fence entry in the next WAL slot after the bump; here the claim is deliberate, the fenced writer learns at its next publish, maintenance asserts the same holder, the version CAS is the one layer.

## Evidence and tests

Following [the testing map](../dev/testing.md). GQT runs every session in the case's one process, so the two-process cases are Rust tests on the child-process helper `run_rfc023_external_writer_action` (`crates/omnigraph/tests/failpoints.rs`), whose family already parks a publish before its put. Every behavior below has its owning sentence above.

- **`crates/omnigraph-catalog` in-source:** the row round-trips through `to_batch` and the loader; a second row is refused; epoch 0 without a row and with an inherited one; the check's outcomes for a publish and for a claim, with an entry of another native dropped.
- **`failpoints.rs`:** a parent holding a branch at epoch 1 parks before its manifest put, the child claims, the parent's publish fails `WriterFenced` with its staging unreferenced and its holder cleared; the race in both orders, the parent's write below the claim and its next publish refused; two processes claim at once, one succeeds and `branch list --detailed` shows one epoch; a second process on a claimed branch is refused with `held` absent until it claims; the owner's own claim returns its epoch and writes no version; a claim's lost acknowledgement at the put reads back its own attempt id, or the child's and reports the loss; a crash after the claim, the successor restarts, claims again, writes; a claim during a parked schema apply refuses the apply with `ReadSetChanged` on the version; a claim on a branch recreated under its name is refused by the identifier; a parent holds a branch at epoch 1, the child deletes it, recreates it under its name and claims it to epoch 1, and the parent's next publish there fails `WriterFenced` with `held` absent; the window: the parent holds and reads, the child claims and publishes a row, the parent's next read returns the pre-claim snapshot, its next publish is refused, the read after sees the row.
- **Collector (`failpoints.rs` collector family):** a staging against an unchanged head is Dead once the branch's epoch moved past the recorded one, Live when it did not; a staging without the property, judged by head alone.
- **The owner's probes (`integration/warm_read_cost.rs`, `integration/write_cost.rs`):** on a held bound branch a `Latest` read issues no head read and a write no probe at open or beside staging, the publish's load its only `__manifest` read; a held branch that is not the bound branch, and a process holding nothing, probe as today; with two handles of one process on the held bound branch, the second's `Latest` read after the first's publish returns the new row with no head read, and its read after that reloads nothing.
- **The direct claim (`crates/omnigraph-cli/tests/integration/cli_data.rs`):** on a branch whose claiming process has exited, `index build` is refused `writer_fenced` with `held` absent; with `--claim` it raises the epoch by one and builds; the next command without the flag is refused.
- **Catalog admission:** exercise publication with the current stamp and
  refusal of unsupported stamps before effects. Extend the catalog's
  `migrations.rs` guards and the [format tests](../dev/testing.md#internal-format-tests).
- **`forbidden_apis.rs`:** only `claim_writer_epoch` writes the row.
- **DST:** `WorldOp::WriterClaim` in `crates/omnigraph-dst/src/harness.rs`, oracle "after a claim at version `v`, no publish by a process whose holder was below the claim exists above `v`"; the actors share one process registry, so this exercises the check and the collector against one holder, not the fence between two.
- **Cost:** `write_cost.rs` and `write_cost_s3.rs` assert equal request counts for a write with and without the row on a branch the process does not hold, on the local and S3 backends; `branch_control_cost.rs` records the claim at one publish; the DST storage-cost golden gains the claim's row.

Acceptance: every test green; on an unheld branch a write's request delta exactly zero per backend; on a held branch the probe reads gone from the write's and the `Latest` read's counts, as the two cost tests print them; the claim at one publish.

## Rollout

The epoch row, holder checks, `branch_claim` permission and bound-branch
probe savings shipped in 0.16.0 (#1350). The implementation for
[#1528](https://github.com/ModernRelay/omnigraph/issues/1528) binds the
serving claim on `main` to the cluster admission generation, reports
`held` in the detailed listing and supports direct `--claim`. Catalog
registration and retirement now check `main`'s epoch.

Public takeover of an already claimed named branch remains open. Its
authorization must be settled before exposing a command or route. The
collector change above and native AWS release qualification need their
own evidence.

## Unresolved questions

- Who may take over a held named branch after a restart? The maintainers
  must decide whether any admitted server may act or whether the control
  plane must trigger the takeover. A claim must be explicit. A retry can
  never initiate one.
- Does GQ need a claim statement? If so, specify its spelling and the
  permission check alongside the other branch statements.

## Decision log

- 2026-11-09: Created. The decisions, each with what it rejects:
  - **Where the epoch lives.** A control-fact row on the branch's own `__manifest`, one per branch, under the control-fact stamp and its upgrade route: the chain is what every publish reads and compares on. Rejected: its own object, a second read and a second order per publish; the Lance ref's metadata, which has no native CAS; one epoch per store, which fences every other branch's writer.
  - **Who holds it.** A process, only after an explicit claim it published landed. Rejected: a claim at every writer init, where every open fences the previous opener; an implicit claim by a branch's creator, a two-valued holder state and a policy hole for one saved publish; adopting the rows' epoch on a first publish, since a restarted old owner is a new process and would rejoin a branch a successor holds.
  - **The holder.** In a process registry, not in the `WriteQueueManager`, which ends with the root's last handle. A `WriterFenced` refusal clears it, since a fenced owner would otherwise skip its probes and read stale for the life of its process. The owner's own claim returns its epoch and publishes nothing, so a caller that lost the answer can ask again.
  - **The claim.** A publication under its own precondition, `ExactBranchIdentity`, since no existing precondition compares the branch identifier without the head; settled by the attempt id on the row, since a head read-back cannot tell two claims apart. The row carries the native branch it was claimed on and an inherited row reads as 0, so a fork starts unclaimed.
  - **What is fenced.** Every publication through the publisher, a publication of an unpublished commit asserting the publisher's holder and not the proposal's captured authority. `optimize`'s configuration commit stays unfenced, a Lance commit outside the publisher. The collector judges staging by epoch before head.
  - **The refusal.** `WriterFenced` is not retried; its disposition is `refresh`, the state and not the request having refused; a refused claim reports the epoch it read in a field of its own.
  - **The owner's probes.** Skipped on the handle's bound branch while the process holds it, the only branch with an installed head, which for `omnigraph-server` is `main`: on a held branch only a claim moves the chain. A fenced owner that only reads stays stale until the orchestrator stops or restarts it; the engine refreshes nothing on its own, since deciding that a writer is gone stays outside it.
  - **Gates.** The GQ spelling of the claim waits for ADR 0055's grammar, since product behavior takes no authority from a draft. The tombstone's relation to the epoch is decided with the graph-access RFC (`blocked_on`); this RFC prefers a tombstone row of the same family, so a tombstoned branch keeps its last epoch.
- 2026-11-09, from review of the RFC PR. Three decisions, each with what it rejects:
  - **The holder's branch.** The entry carries the native branch of its claim and counts only on that chain: the epoch restarts on a branch recreated under its name, so the number alone let a process that held the deleted branch at `E` publish on the new one at `E`. Rejected: carrying the epoch across a delete, which waits on the tombstone decision (`blocked_on`).
  - **The probe skip with several handles.** A handle skips only while its installed head is not behind the version the holder records for the process's last publication, and reloads when behind: the installed head is a handle's own, so a second handle of the owner would otherwise read its old snapshot with nothing to end it. Rejected: one installed head shared by a process's handles, a change larger than the fence; the skip for a single handle only.
  - **A claim for a direct command.** `--claim` runs the claim in the command's own process: a `branch claim` by direct CLI ends with its process before the command starts, so the stop, claim, run procedure had no surface to run on. Rejected: served routes only, which no RFC adds today for `schema apply`, `index build`, `index rebuild` or `repair`.
- 2026-11-20: amended by RFC 2026-11-19 "Branch existence in the catalog": the second `blocked_on` entry, §Publications outside `publish_prepared`, the support-boundary paragraph of §Invariants and rollout phase 4 now say the tombstone asserts no epoch, the branch rows make create and delete fenced, and the upgrade route and the collector's entry removal sit outside the publisher.
- 2026-11-29: The recovery RFC replaces “accepted at any epoch” and the
  process-wide claim shortcut on managed graphs with checks on the captured
  admission and branch incarnation. It replaces the installed-snapshot,
  zero-request detailed listing with a fresh head read for each locally held
  branch. Named-branch takeover after restart remains an open decision.
- 2026-12-20: reconciled the draft with the internal format registry and
  catalog branch decisions. The stamp ordering and upgrade route discussed
  above are historical. The tombstone rule is settled.

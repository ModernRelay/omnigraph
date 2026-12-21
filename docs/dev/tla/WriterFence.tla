------------------------------ MODULE WriterFence ------------------------------
(***************************************************************************)
(* Lease takeover and fencing of the serving writer of one graph root.     *)
(* Mirrors, at main 9742fbdb (RFC #1590 merged; #1597 and #1600 merged):   *)
(*   crates/omnigraph-cluster/src/state_lock.rs  lock.json, takeover (L3)  *)
(*   crates/omnigraph-cluster/src/admission/stamps.rs  ledger stamp (L2)   *)
(*   crates/omnigraph-cluster/src/admission.rs   bind_graph                *)
(*   crates/omnigraph-catalog/src/publisher.rs   writer-epoch claim and    *)
(*       publish: prepare_claim, put_claim, assert_writer_epoch,           *)
(*       merge_through (L1)                                                *)
(*   crates/omnigraph-catalog/src/writer_epoch.rs  holder, check           *)
(* Function names are given instead of line numbers because docs/dev       *)
(* does not cite mutable line numbers; the report has the lines.           *)
(*                                                                         *)
(* Promise: never two writers publishing to one graph root; a stale        *)
(* writer's publish is rejected.  Every landed publish carries the epoch   *)
(* its writer held; epochs of landed publishes never decrease, and no two  *)
(* publishes land on one manifest version.                                 *)
(*                                                                         *)
(* Timing is not modelled.  A successor may take the lock at ANY time (the *)
(* worst case of clock drift or a paused owner), so the check shows that   *)
(* safety rests on L1 (manifest CAS + epoch) and L2 (stamp), never on the  *)
(* lease's silence window (I12/I16: heartbeat loss is liveness only).      *)
(* Left out: the beat objects and superseded.json (they only make a        *)
(* takeover earlier or later), clean release, the operation record and     *)
(* the ledger's other writes, branches other than main (RFC unresolved     *)
(* question), cleanup/tombstone deletes (documented unfenced windows),     *)
(* table-data writes (detached, unreachable until published).              *)
(*                                                                         *)
(* Variant (constant Variant):                                             *)
(*   "main"       the code today                                           *)
(*   "noClaim"    before #1528: a server never claims main's epoch         *)
(*   "noEpoch"    publish does not assert the epoch                        *)
(*   "noStamp"    claim ignores whether the admission stamp is still mine  *)
(*   "leaseOnly"  fencing by the lease alone: publish is a blind put       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Procs, Variant, MaxVer, MaxGen, MaxCrash, MaxRestart, MaxPub,
          SilenceOnly   \* liveness assumption: a takeover starts only when the holder is gone (its beats are silent)
ASSUME Variant \in {"main", "noClaim", "noEpoch", "noStamp", "leaseOnly"}

VARIABLES
  lockSt, lockHolder, lockVer,   \* __cluster/lock.json: absent|held|released, holder, version
  ledgerGen,                     \* admission generation in the ledger stamp
  mver, epochRow, admRow,        \* the manifest head of main: version, writer epoch row, its admission
  log,                           \* landed graph publishes: <<[w, e, v]>>
  alive, pc, adm, held,          \* per process
  snap, tLock, ppc,              \* per process: claim/publish read snapshot, takeover lock snapshot, publish phase
  crashes, restarts, inc    \* inc: which incarnation a process name currently is

vars == <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, alive, pc, adm, held, snap, tLock, ppc, crashes, restarts, inc>>

NoSnap == [ver |-> 0, ep |-> 0, ad |-> 0]

Init ==
  /\ lockSt = "absent" /\ lockHolder = <<"none", 0>> /\ lockVer = 0
  /\ ledgerGen = 0
  /\ mver = 1 /\ epochRow = 0 /\ admRow = 0
  /\ log = <<>>
  /\ alive = [p \in Procs |-> TRUE] /\ pc = [p \in Procs |-> "idle"]
  /\ adm = [p \in Procs |-> 0] /\ held = [p \in Procs |-> 0]
  /\ snap = [p \in Procs |-> NoSnap] /\ tLock = [p \in Procs |-> 0] /\ ppc = [p \in Procs |-> "idle"]
  /\ crashes = 0 /\ restarts = 0 /\ inc = [p \in Procs |-> 0]

\* The lock_id of a process: unique per incarnation (a ULID in the code).
Me(p) == <<p, inc[p]>>

\* The holder recorded in lock.json no longer exists as a live process of that incarnation.
HolderGone == lockHolder = <<"none", 0>> \/ ~alive[lockHolder[1]] \/ inc[lockHolder[1]] # lockHolder[2]

Upd(f, p, v) == [f EXCEPT ![p] = v]

\* acquire_state_lock_leased: create-if-absent, or CAS over a released record.
Acquire(p) ==
  /\ alive[p] /\ pc[p] = "idle" /\ lockSt \in {"absent", "released"} /\ lockVer < MaxVer
  /\ lockSt' = "held" /\ lockHolder' = Me(p) /\ lockVer' = lockVer + 1 /\ pc' = Upd(pc, p, "locked")
  /\ UNCHANGED <<ledgerGen, mver, epochRow, admRow, log, alive, adm, held, snap, tLock, ppc, crashes, restarts, inc>>

\* take_over, step 1: read lock.json with its version (the successor watches beats next).
TakeoverRead(p) ==
  /\ alive[p] /\ pc[p] = "idle" /\ lockSt = "held" /\ lockHolder # Me(p)
  /\ (SilenceOnly => HolderGone)
  /\ tLock' = Upd(tLock, p, lockVer) /\ pc' = Upd(pc, p, "watching")
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, alive, adm, held, snap, ppc, crashes, restarts, inc>>

\* take_over, step 2: after the silence window, write_text_if_match(lock.json, version read).
\* The window is not modelled: the CAS may happen at any time.  The CAS alone decides the winner.
Takeover(p) ==
  /\ alive[p] /\ pc[p] = "watching" /\ lockVer < MaxVer
  /\ IF lockVer = tLock[p] /\ lockSt = "held"
        THEN /\ lockHolder' = Me(p) /\ lockVer' = lockVer + 1 /\ pc' = Upd(pc, p, "locked")
        ELSE /\ UNCHANGED <<lockHolder, lockVer>> /\ pc' = Upd(pc, p, "idle")   \* Held: the server does not start
  /\ UNCHANGED <<lockSt, ledgerGen, mver, epochRow, admRow, log, alive, adm, held, snap, tLock, ppc, crashes, restarts, inc>>

\* transfer_ledger: check_lock (the lock is still mine), then a ledger write conditional on its
\* version: generation + 1.  A lost lock ends the startup (cluster_admission_lost).
Stamp(p) ==
  /\ alive[p] /\ pc[p] = "locked" /\ ledgerGen < MaxGen
  /\ IF lockHolder = Me(p) /\ lockSt = "held"
        THEN /\ ledgerGen' = ledgerGen + 1 /\ adm' = Upd(adm, p, ledgerGen + 1) /\ pc' = Upd(pc, p, "stamped")
             /\ alive' = alive
        ELSE /\ alive' = Upd(alive, p, FALSE) /\ UNCHANGED <<ledgerGen, adm, pc>>
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, mver, epochRow, admRow, log, held, snap, tLock, ppc, crashes, restarts, inc>>

\* bind_graph (PR #1600): a successor's stamp seen while binding stops the whole startup.
Bind(p) ==
  /\ alive[p] /\ pc[p] = "stamped"
  /\ IF ledgerGen = adm[p]
        THEN pc' = Upd(pc, p, IF Variant = "noClaim" THEN "claimed" ELSE "bound") /\ alive' = alive
        ELSE alive' = Upd(alive, p, FALSE) /\ pc' = pc
  /\ held' = IF ledgerGen = adm[p] /\ Variant = "noClaim" THEN Upd(held, p, epochRow) ELSE held   \* noClaim: adopt whatever epoch is there
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, adm, snap, tLock, ppc, crashes, restarts, inc>>

\* prepare_claim: load the latest __manifest version, guard_stamp (the stamp is still mine) and
\* require_admission_claim (the row's admission is not newer than mine).
ClaimRead(p) ==
  /\ alive[p] /\ pc[p] = "bound"
  /\ \/ /\ Variant = "noStamp"
     \/ /\ Variant # "noStamp" /\ ledgerGen = adm[p] /\ admRow <= adm[p]
  /\ snap' = Upd(snap, p, [ver |-> mver, ep |-> epochRow, ad |-> admRow]) /\ pc' = Upd(pc, p, "claimRead")
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, alive, adm, held, tLock, ppc, crashes, restarts, inc>>

\* put_claim -> merge_through: one version CAS (put-if-absent of the next manifest version).
\* A lost CAS re-reads (budget ignored).  Landed: epoch = read + 1, admission = mine, holder recorded.
ClaimPut(p) ==
  /\ alive[p] /\ pc[p] = "claimRead" /\ mver < MaxVer
  /\ IF mver = snap[p].ver
        THEN /\ mver' = mver + 1 /\ epochRow' = snap[p].ep + 1 /\ admRow' = adm[p]
             /\ held' = Upd(held, p, snap[p].ep + 1) /\ pc' = Upd(pc, p, "claimed")
        ELSE /\ pc' = Upd(pc, p, "bound") /\ UNCHANGED <<mver, epochRow, admRow, held>>
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, log, alive, adm, snap, tLock, ppc, crashes, restarts, inc>>

\* publish_attempts, step 1: load_publish_state reads the manifest head.
PubRead(p) ==
  /\ alive[p] /\ pc[p] = "claimed" /\ ppc[p] = "idle" /\ Len(log) < MaxPub
  /\ snap' = Upd(snap, p, [ver |-> mver, ep |-> epochRow, ad |-> admRow]) /\ ppc' = Upd(ppc, p, "read")
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, alive, pc, adm, held, tLock, crashes, restarts, inc>>

\* assert_writer_epoch + the admission check: pure, on the rows read.  A fenced holder is released.
PubCheck(p) ==
  /\ alive[p] /\ ppc[p] = "read"
  /\ IF Variant \in {"noEpoch", "leaseOnly"} \/ (held[p] = snap[p].ep /\ snap[p].ad <= adm[p])
        THEN /\ ppc' = Upd(ppc, p, "checked") /\ held' = held
        ELSE /\ ppc' = Upd(ppc, p, "idle") /\ held' = Upd(held, p, 0)    \* WriterFenced / WriterAdmissionSuperseded
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, alive, pc, adm, snap, tLock, crashes, restarts, inc>>

\* merge_through: version N+1 is put-if-absent.  A lost CAS is a retryable conflict (re-read, re-check).
\* leaseOnly: a blind put (no version CAS): the lease belief is the only fence.
PubPut(p) ==
  /\ alive[p] /\ ppc[p] = "checked" /\ mver < MaxVer
  /\ IF Variant = "leaseOnly" \/ mver = snap[p].ver
        THEN /\ mver' = snap[p].ver + 1
             /\ log' = Append(log, [w |-> <<p, inc[p]>>, e |-> held[p], v |-> snap[p].ver + 1])
        ELSE /\ UNCHANGED <<mver, log>>
  /\ ppc' = Upd(ppc, p, "idle")
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, epochRow, admRow, alive, pc, adm, held, snap, tLock, crashes, restarts, inc>>

\* The process dies, is fenced by its own timer, or is deleted.  It cannot act afterwards.
Crash(p) ==
  /\ alive[p] /\ crashes < MaxCrash
  /\ alive' = Upd(alive, p, FALSE) /\ crashes' = crashes + 1
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, pc, adm, held, snap, tLock, ppc, restarts, inc>>

\* The lease keeper reads lock.json before each beat; a lock that is not mine fences the holder and
\* the server exits (lease.rs holds()/fence_holder, server lib.rs contain()).  A startup that never
\* held the lock is not yet beating.
Fenced(p) ==
  /\ alive[p] /\ pc[p] \notin {"idle", "watching"} /\ (lockHolder # Me(p) \/ lockSt # "held")
  /\ alive' = Upd(alive, p, FALSE)
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, pc, adm, held, snap, tLock, ppc, crashes, restarts, inc>>

\* The orchestrator starts a new process (a fresh identity: nothing carries over).  In the managed
\* cell only the operator may do this, and only on proof the predecessor is gone (I12/I16); the
\* model grants it as an environment step so liveness can be stated.
Restart(p) ==
  /\ ~alive[p] /\ restarts < MaxRestart
  /\ alive' = Upd(alive, p, TRUE) /\ pc' = Upd(pc, p, "idle") /\ adm' = Upd(adm, p, 0) /\ held' = Upd(held, p, 0)
  /\ snap' = Upd(snap, p, NoSnap) /\ tLock' = Upd(tLock, p, 0) /\ ppc' = Upd(ppc, p, "idle")
  /\ restarts' = restarts + 1 /\ inc' = Upd(inc, p, restarts + 1)
  /\ UNCHANGED <<lockSt, lockHolder, lockVer, ledgerGen, mver, epochRow, admRow, log, crashes>>

Next == \E p \in Procs :
  Acquire(p) \/ TakeoverRead(p) \/ Takeover(p) \/ Stamp(p) \/ Bind(p) \/ ClaimRead(p) \/ ClaimPut(p)
  \/ PubRead(p) \/ PubCheck(p) \/ PubPut(p) \/ Crash(p) \/ Fenced(p) \/ Restart(p)

\* Every step but Crash is weakly fair.  A takeover is enabled at any time here, so fairness of
\* TakeoverRead/Takeover stands for "silence is eventually observed by a live successor".
Fair(p) == Fenced(p) \/ Restart(p) \/ Acquire(p) \/ TakeoverRead(p) \/ Takeover(p) \/ Stamp(p) \/ Bind(p) \/ ClaimRead(p) \/ ClaimPut(p)
Spec == Init /\ [][Next]_vars /\ \A p \in Procs : WF_vars(Fair(p))

TypeOK ==
  /\ lockSt \in {"absent", "held", "released"} /\ ledgerGen \in 0..MaxGen /\ mver \in 1..MaxVer
  /\ restarts \in 0..MaxRestart
  /\ \A p \in Procs : pc[p] \in {"idle", "watching", "locked", "stamped", "bound", "claimRead", "claimed"}
                      /\ ppc[p] \in {"idle", "read", "checked"}

\* Landed publishes carry non-decreasing epochs: once a successor's claim is on the chain, no
\* predecessor publish lands.  This is the one-writer promise and the stale-writer rejection.
EpochMonotone == \A i, j \in 1..Len(log) : i < j => log[i].e <= log[j].e

\* No two publishes land on one manifest version.
UniqueVersions == \A i, j \in 1..Len(log) : i # j => log[i].v # log[j].v

\* Writers do not interleave: once another writer has published, an earlier writer never publishes
\* again.  (A publish the predecessor lands before the successor's claim is legal history, so
\* A, B is allowed; A, B, A is two writers publishing to one root.)
NoInterleave == \A i, j, k \in 1..Len(log) :
  (i < j /\ j < k /\ log[i].w = log[k].w) => log[j].w = log[i].w

\* An epoch is held by one process only.
SingleEpochHolder == \A p, q \in Procs : (held[p] > 0 /\ held[p] = held[q]) => p = q

\* The manifest's admission and epoch never decrease: an owner that lost its admission cannot claim again.
RowsMonotone == [][epochRow' >= epochRow /\ admRow' >= admRow]_vars

\* Liveness: with a bounded number of crashes and fair steps, some live process is eventually and
\* repeatedly the epoch holder.
Serving(p) == alive[p] /\ pc[p] = "claimed" /\ held[p] = epochRow /\ epochRow > 0
Progress == []<>(\E p \in Procs : Serving(p))
=============================================================================

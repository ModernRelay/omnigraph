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
(*   crates/omnigraph-cluster/src/lease.rs   the keeper's fence (Fenced)   *)
(*   crates/omnigraph-server/src/lib.rs      the serving claim, contain()  *)
(* Function names are given instead of line numbers because docs/dev       *)
(* does not cite mutable line numbers; the report has the lines.           *)
(*                                                                         *)
(* Promise: never two writers publishing to one graph root; a stale        *)
(* writer's publish is rejected.  Every landed publish was sent by the     *)
(* holder of the epoch the manifest records when it lands; epochs of       *)
(* landed publishes never decrease, and no two publishes land on one       *)
(* manifest version.                                                       *)
(*                                                                         *)
(* Store and failures: ObjectStore.tla (the contract's Boundary).  Every    *)
(* write of lock.json, the ledger and __manifest is a request that lands   *)
(* at any later time, also after its sender crashed, restarted or stopped  *)
(* waiting.  A sender that stopped waiting follows the code's in-doubt     *)
(* path: a lock write ends the startup, a stamp is read back once          *)
(* (stamps.rs StampBudget), a claim in doubt ends the startup (publisher.rs *)
(* claim_outcome_in_doubt; the serving claim does not try again), and a    *)
(* publish is returned in doubt and the next one reads the head again      *)
(* (publish_outcome_in_doubt).                                             *)
(*                                                                         *)
(* Timing is not modelled.  A successor may take the lock at ANY time (the *)
(* worst case of clock drift or a paused owner), so the check shows that   *)
(* safety rests on L1 (manifest CAS + epoch) and L2 (stamp), never on the  *)
(* lease's silence window (I12/I16: heartbeat loss is liveness only).      *)
(* Left out: the beat objects and superseded.json (they only make a        *)
(* takeover earlier or later), clean release, the operation record and     *)
(* the ledger's other writes, branches other than main (RFC unresolved     *)
(* question), cleanup/tombstone deletes (documented unfenced windows),     *)
(* table-data writes (detached, unreachable until published), a claim by  *)
(* a process that already claimed (the code allows it: every claim is a    *)
(* takeover; a process claims once here), and a publish by a process that  *)
(* never claimed (the code allows it on a branch no one claimed; a serving *)
(* process claims first).                                                  *)
(*                                                                         *)
(* Variant (constant Variant):                                             *)
(*   "main"       the code today                                           *)
(*   "noClaim"    before #1528: a server never claims main's epoch         *)
(*   "noEpoch"    publish does not assert the epoch                        *)
(*   "noStamp"    claim ignores the admission the manifest records: the    *)
(*                row's admission may be newer than the claimer's          *)
(*   "leaseOnly"  fencing by the lease alone: a claim and a publish are    *)
(*                blind puts                                               *)
(*   "observeLock"  main, recording the lock at each publication           *)
(*   "preflight"    the same observation with an ownership check before  *)
(*                  reading the predecessor                               *)
(*   "checkLock"    the graph log proposal's extra ownership check after  *)
(*                  reading the predecessor, with the same observation    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, ObjectStore

CONSTANTS Procs, Variant, MaxVer, MaxGen, MaxCrash, MaxRestart, MaxPub,
          MaxLate,      \* how many times a sender may stop waiting for a request that is still in flight
          SilenceOnly   \* liveness assumption: a takeover starts only when the holder is gone (its beats are silent)
ASSUME Variant \in {"main", "noClaim", "noEpoch", "noStamp", "leaseOnly",
                    "observeLock", "preflight", "checkLock"}

VARIABLES
  store,                         \* the objects: lock.json, the ledger, one object per __manifest version
  net,                           \* requests sent and not yet landed (ObjectStore.tla)
  log,                           \* ghost: landed graph publishes, in landing order: <<[w, e, at, v]>>,
                                 \* e the epoch the sender held, at the manifest's epoch as it landed
  alive, pc, adm, held,          \* per process
  snap, tLock, ppc,              \* per process: claim/publish read snapshot, takeover lock snapshot, publish phase
  first,                         \* per process: the epoch its claim's first attempt read ({} before it)
  wait,                          \* per process: the request it waits for ({} or one request)
  crashes, restarts, inc,        \* inc: which incarnation a process name currently is
  late,                          \* senders that stopped waiting so far
  unheard                        \* ghost: a write took effect that its sender never heard about

vars == <<store, net, log, alive, pc, adm, held, snap, tLock, ppc, first, wait, crashes, restarts, inc, late, unheard>>

Nobody == <<"none", 0>>
NoSnap == [ver |-> 0, ep |-> 0, ad |-> 0]
NoLock == [holder |-> Nobody, ver |-> 0]

\* Object names.  A __manifest version is its own object, created only if absent.
Lock == <<"lock", 0>>
Ledger == <<"ledger", 0>>
M(v) == <<"m", v>>

\* What a read of the store sees.
lockSt == IF Lock \in DOMAIN store THEN "held" ELSE "absent"
lockHolder == IF Lock \in DOMAIN store THEN store[Lock].holder ELSE Nobody
lockVer == IF Lock \in DOMAIN store THEN store[Lock].ver ELSE 0
ledgerGen == store[Ledger].gen
mver == CHOOSE v \in 1..MaxVer : M(v) \in DOMAIN store /\ \A u \in 1..MaxVer : M(u) \in DOMAIN store => u <= v
epochRow == store[M(mver)].ep
admRow == store[M(mver)].ad

Init ==
  /\ store = [n \in {Ledger, M(1)} |->
                IF n = Ledger THEN [gen |-> 0, by |-> Nobody] ELSE [ep |-> 0, ad |-> 0, w |-> Nobody]]
  /\ net = {}
  /\ log = <<>>
  /\ alive = [p \in Procs |-> TRUE] /\ pc = [p \in Procs |-> "idle"]
  /\ adm = [p \in Procs |-> 0] /\ held = [p \in Procs |-> 0]
  /\ snap = [p \in Procs |-> NoSnap] /\ tLock = [p \in Procs |-> NoLock] /\ ppc = [p \in Procs |-> "idle"]
  /\ first = [p \in Procs |-> {}] /\ wait = [p \in Procs |-> {}]
  /\ crashes = 0 /\ restarts = 0 /\ inc = [p \in Procs |-> 0] /\ late = 0 /\ unheard = FALSE

\* The lock_id of a process: unique per incarnation (a ULID in the code).
Me(p) == <<p, inc[p]>>

\* The holder recorded in lock.json no longer exists as a live process of that incarnation, or
\* never learned that it holds the lock (its create or replacement landed after it stopped
\* waiting), so it sends no beat.
HolderGone ==
  \/ lockHolder = Nobody \/ ~alive[lockHolder[1]] \/ inc[lockHolder[1]] # lockHolder[2]
  \/ pc[lockHolder[1]] \in {"idle", "watching", "acquiring"}

Upd(f, p, v) == [f EXCEPT ![p] = v]

\* A request's label: its kind, for a publish the epoch its writer held when it sent, and a tag.
\* A sender that stopped waiting and sends again sends a second request (ObjectStore.tla).  The tag
\* keeps it distinct from the one still in flight, as a commit id or an attempt id does in the
\* code: it is the smallest number no request of this sender and kind in flight carries.
Label(p, kind, epoch) ==
  <<kind, epoch, CHOOSE n \in 0..MaxLate :
                   /\ ~\E r \in net : r.from = Me(p) /\ r.what[1] = kind /\ r.what[3] = n
                   /\ \A m \in 0..MaxLate :
                        (~\E r \in net : r.from = Me(p) /\ r.what[1] = kind /\ r.what[3] = m) => n <= m>>

\* A process sends r and waits for the answer.
Send(p, r) == net' = net \cup {r} /\ wait' = Upd(wait, p, {r})

\* acquire_state_lock_leased: create-if-absent.  (A released record is not modelled.)  The lock
\* key is never deleted, so a create sent while the key exists can never land and is left out.
Acquire(p) ==
  /\ alive[p] /\ pc[p] = "idle" /\ Lock \notin DOMAIN store
  /\ Send(p, CreateReq(Me(p), Label(p, "lock", 0), Lock, [holder |-> Me(p), ver |-> 1]))
  /\ pc' = Upd(pc, p, "acquiring")
  /\ UNCHANGED <<store, log, alive, adm, held, snap, tLock, ppc, crashes, restarts, inc, late, unheard, first>>

\* take_over, step 1: read lock.json with its version (the successor watches beats next).
TakeoverRead(p) ==
  /\ alive[p] /\ pc[p] = "idle" /\ lockSt = "held" /\ lockHolder # Me(p)
  /\ (SilenceOnly => HolderGone)
  /\ tLock' = Upd(tLock, p, store[Lock]) /\ pc' = Upd(pc, p, "watching")
  /\ UNCHANGED <<store, net, log, alive, adm, held, snap, ppc, wait, crashes, restarts, inc, late, unheard, first>>

\* take_over, step 2: after the silence window, write_text_if_match(lock.json, version read).
\* The window is not modelled: the replacement may be sent at any time, and it alone decides the
\* winner.  One that does not apply ends the startup (StateLockAcquire::Held, state_lock_held:
\* the server does not start; another attempt is a new process with a new lock id).
Takeover(p) ==
  /\ alive[p] /\ pc[p] = "watching" /\ tLock[p].ver < MaxVer
  /\ Send(p, ReplaceReq(Me(p), Label(p, "lock", 0), Lock, tLock[p], [holder |-> Me(p), ver |-> tLock[p].ver + 1]))
  /\ pc' = Upd(pc, p, "acquiring")
  /\ UNCHANGED <<store, log, alive, adm, held, snap, tLock, ppc, crashes, restarts, inc, late, unheard, first>>

\* transfer_ledger: read the ledger, check_lock (the lock is still mine), then a ledger write
\* conditional on the version read: generation + 1, under my lock id.  A lost lock ends the
\* startup (cluster_admission_lost).  A write that loses the ledger to another stamp ends it
\* too: the loop reads again, finds a stamp at or above the generation it attempted, and returns
\* cluster_admission_superseded (Answer below).  It never stamps a second time.
Stamp(p) ==
  /\ alive[p] /\ pc[p] = "locked" /\ ledgerGen < MaxGen
  /\ IF lockHolder = Me(p) /\ lockSt = "held"
        THEN /\ Send(p, ReplaceReq(Me(p), Label(p, "stamp", 0), Ledger, store[Ledger], [gen |-> ledgerGen + 1, by |-> Me(p)]))
             /\ pc' = Upd(pc, p, "stamping") /\ alive' = alive
        ELSE /\ alive' = Upd(alive, p, FALSE) /\ UNCHANGED <<net, wait, pc>>
  /\ UNCHANGED <<store, log, adm, held, snap, tLock, ppc, crashes, restarts, inc, late, unheard, first>>

\* A stamp whose answer never came is read back once (StampBudget.submitted): check_lock (the
\* lock is still mine) and the stamp on the ledger is mine, or the startup ends
\* (cluster_admission_lost, cluster_stamp_outcome_unknown).  It is never sent again.
StampReadBack(p) ==
  /\ alive[p] /\ pc[p] = "stampDoubt"
  /\ IF lockHolder = Me(p) /\ lockSt = "held" /\ store[Ledger].by = Me(p)
        THEN /\ adm' = Upd(adm, p, ledgerGen) /\ pc' = Upd(pc, p, "stamped") /\ alive' = alive
        ELSE /\ alive' = Upd(alive, p, FALSE) /\ UNCHANGED <<adm, pc>>
  /\ UNCHANGED <<store, net, log, held, snap, tLock, ppc, wait, crashes, restarts, inc, late, unheard, first>>

\* bind_graph (PR #1600): a successor's stamp seen while binding stops the whole startup.
Bind(p) ==
  /\ alive[p] /\ pc[p] = "stamped"
  /\ IF ledgerGen = adm[p]
        THEN pc' = Upd(pc, p, IF Variant = "noClaim" THEN "claimed" ELSE "bound") /\ alive' = alive
        ELSE alive' = Upd(alive, p, FALSE) /\ pc' = pc
  /\ held' = IF ledgerGen = adm[p] /\ Variant = "noClaim" THEN Upd(held, p, epochRow) ELSE held   \* noClaim: adopt whatever epoch is there
  /\ UNCHANGED <<store, net, log, adm, snap, tLock, ppc, wait, crashes, restarts, inc, late, unheard, first>>

\* prepare_claim: load the latest __manifest version; assert_writer_epoch refuses the claim when the
\* row's admission is newer than the claimer's.  That row-to-claimer comparison is the whole
\* admission check: nothing in the claim reads the cluster ledger (guard_stamp in prepare_claim is
\* the storage-format stamp of __manifest).  So a deposed owner whose successor has stamped the
\* ledger and not yet claimed can still claim, and the successor's later claim fences it.
\* A claim keeps the epoch its first attempt read (ClaimIntent.read): an attempt after a lost
\* version CAS that reads another epoch is refused (check_writer_epoch, Claim { read }: Fenced),
\* which ends the startup.  It never claims above an epoch it did not read first.
ClaimRead(p) ==
  /\ alive[p] /\ pc[p] = "bound"
  /\ \/ Variant = "noStamp"
     \/ admRow <= adm[p]
  /\ IF first[p] \subseteq {epochRow}
        THEN /\ snap' = Upd(snap, p, [ver |-> mver, ep |-> epochRow, ad |-> admRow])
             /\ pc' = Upd(pc, p, "claimRead") /\ first' = Upd(first, p, {epochRow}) /\ alive' = alive
        ELSE /\ alive' = Upd(alive, p, FALSE) /\ UNCHANGED <<snap, pc, first>>
  /\ UNCHANGED <<store, net, log, adm, held, tLock, ppc, wait, crashes, restarts, inc, late, unheard>>

\* put_claim -> merge_through: one version CAS (put-if-absent of the next manifest version).
\* A lost CAS loads again (ClaimRead; the retry budget is ignored).  Landed: epoch = read + 1,
\* admission = mine, holder recorded.
\* leaseOnly: a blind put, as for a publish.
ClaimPut(p) ==
  /\ alive[p] /\ pc[p] = "claimRead" /\ snap[p].ver < MaxVer
  /\ LET name == M(snap[p].ver + 1)
         val == [ep |-> snap[p].ep + 1, ad |-> adm[p], w |-> Me(p)]
     IN  Send(p, IF Variant = "leaseOnly" THEN PutReq(Me(p), Label(p, "claim", 0), name, val)
                                           ELSE CreateReq(Me(p), Label(p, "claim", 0), name, val))
  /\ pc' = Upd(pc, p, "claiming")
  /\ UNCHANGED <<store, log, alive, adm, held, snap, tLock, ppc, crashes, restarts, inc, late, unheard, first>>

\* Moving the proposed check before the read allows an earlier in-flight
\* write to become this attempt's predecessor after the lock has changed.
Preflight(p) ==
  /\ Variant = "preflight" /\ alive[p] /\ pc[p] = "claimed" /\ ppc[p] = "idle"
  /\ lockHolder = Me(p)
  /\ ppc' = Upd(ppc, p, "ready")
  /\ UNCHANGED <<store, net, log, alive, pc, adm, held, snap, tLock, wait, crashes, restarts, inc, late, unheard, first>>

\* publish_attempts, step 1: load_publish_state reads the manifest head.
PubRead(p) ==
  /\ alive[p] /\ pc[p] = "claimed" /\ Len(log) < MaxPub
  /\ ppc[p] = (IF Variant = "preflight" THEN "ready" ELSE "idle")
  /\ snap' = Upd(snap, p, [ver |-> mver, ep |-> epochRow, ad |-> admRow]) /\ ppc' = Upd(ppc, p, "read")
  /\ UNCHANGED <<store, net, log, alive, pc, adm, held, tLock, wait, crashes, restarts, inc, late, unheard, first>>

\* Only the proposed variant also reads the persisted lock after PubRead.
\* Takeover can still land between this check and PubPut, or while the put is in flight.
PubCheck(p) ==
  /\ alive[p] /\ ppc[p] = "read"
  /\ IF Variant \in {"noEpoch", "leaseOnly"}
        \/ (held[p] = snap[p].ep /\ snap[p].ad <= adm[p] /\ (Variant = "checkLock" => lockHolder = Me(p)))
        THEN /\ ppc' = Upd(ppc, p, "checked") /\ held' = held
        ELSE /\ ppc' = Upd(ppc, p, "idle") /\ held' = Upd(held, p, 0)    \* WriterFenced / WriterAdmissionSuperseded
  /\ UNCHANGED <<store, net, log, alive, pc, adm, snap, tLock, wait, crashes, restarts, inc, late, unheard, first>>

\* merge_through: version N+1 is put-if-absent and carries the epoch and admission rows it read.
\* A lost CAS is a retryable conflict (re-read, re-check).
\* leaseOnly: a blind put (no version CAS): the lease belief is the only fence.
PubPut(p) ==
  /\ alive[p] /\ ppc[p] = "checked" /\ snap[p].ver < MaxVer
  /\ LET name == M(snap[p].ver + 1)
         val == [ep |-> snap[p].ep, ad |-> snap[p].ad, w |-> Me(p)]
     IN  Send(p, IF Variant = "leaseOnly" THEN PutReq(Me(p), Label(p, "publish", held[p]), name, val)
                                           ELSE CreateReq(Me(p), Label(p, "publish", held[p]), name, val))
  /\ ppc' = Upd(ppc, p, "putting")
  /\ UNCHANGED <<store, log, alive, pc, adm, held, snap, tLock, crashes, restarts, inc, late, unheard, first>>

IsPublish(r) == r.what[1] = "publish"

\* The answer to r, given to the process that still waits for it.  A stamp that lost the ledger
\* ends the startup (Stamp above); a claim that lost its version loads again with the epoch it
\* first read.  A lock replacement that lost ends the startup (Takeover above).  A lock create
\* that lost does not: the same startup reads the lock that won and may take it over
\* (state_lock.rs, the create conflict enters take_over), so the process is idle again.
Answer(p, r, ok) ==
  /\ wait' = Upd(wait, p, {})
  /\ pc' = Upd(pc, p, CASE r.what[1] = "lock"  -> IF ok THEN "locked" ELSE IF r.op = "create" THEN "idle" ELSE pc[p]
                        [] r.what[1] = "stamp" -> IF ok THEN "stamped" ELSE pc[p]
                        [] r.what[1] = "claim" -> IF ok THEN "claimed" ELSE "bound"
                        [] OTHER -> pc[p])
  /\ alive' = IF ~ok /\ (r.what[1] = "stamp" \/ (r.what[1] = "lock" /\ r.op # "create"))
                 THEN Upd(alive, p, FALSE) ELSE alive
  /\ adm' = IF r.what[1] = "stamp" /\ ok THEN Upd(adm, p, r.val.gen) ELSE adm
  /\ held' = IF r.what[1] = "claim" /\ ok THEN Upd(held, p, r.val.ep) ELSE held
  /\ first' = IF r.what[1] = "claim" /\ ok THEN Upd(first, p, {}) ELSE first
  /\ ppc' = IF IsPublish(r) THEN Upd(ppc, p, "idle") ELSE ppc

\* Observe only in the handoff experiment so the other configurations retain their state spaces.
\* Zero means the sender still held the lock. Each successful replacement increments lockVer.
Publication(r) ==
  IF Variant \in {"observeLock", "preflight", "checkLock"}
  THEN [w |-> r.from, e |-> r.what[2], at |-> epochRow, v |-> r.name[2],
        displaced |-> IF r.from = lockHolder THEN 0 ELSE lockVer]
  ELSE [w |-> r.from, e |-> r.what[2], at |-> epochRow, v |-> r.name[2]]

\* The environment: a request lands, now or much later.  The sender hears the answer only if it
\* is the same incarnation and still waits for this request.
Land(r) ==
  /\ r \in net
  /\ LET ok == Lands(store, r)  p == r.from[1] IN
     /\ store' = Apply(store, r) /\ net' = net \ {r}
     /\ log' = IF ok /\ IsPublish(r)
                 THEN Append(log, Publication(r)) ELSE log
     /\ IF alive[p] /\ inc[p] = r.from[2] /\ r \in wait[p]
          THEN Answer(p, r, ok)
          ELSE UNCHANGED <<alive, pc, adm, held, ppc, first, wait>>
     /\ unheard' = (unheard \/ (ok /\ ~(alive[p] /\ inc[p] = r.from[2] /\ r \in wait[p])))
  /\ UNCHANGED <<snap, tLock, crashes, restarts, inc, late>>

\* The sender stops waiting (a lost response, a timeout, an unclear answer).  The request stays
\* in flight.  What the sender does next is the code's in-doubt path for that write.
GiveUp(p) ==
  /\ alive[p] /\ wait[p] # {} /\ late < MaxLate
  /\ late' = late + 1 /\ wait' = Upd(wait, p, {})
  /\ LET r == CHOOSE q \in wait[p] : TRUE IN
     \* Never adopt a lock write whose answer was lost.  A claim in doubt ends the startup too.
     /\ alive' = IF r.what[1] \in {"lock", "claim"} THEN Upd(alive, p, FALSE) ELSE alive
     /\ pc' = Upd(pc, p, IF r.what[1] = "stamp" THEN "stampDoubt" ELSE pc[p])
     /\ ppc' = IF IsPublish(r) THEN Upd(ppc, p, "idle") ELSE ppc           \* publish_outcome_in_doubt
  /\ UNCHANGED <<store, net, log, adm, held, snap, tLock, first, crashes, restarts, inc, unheard>>

\* The process dies, is fenced by its own timer, or is deleted.  It cannot act afterwards.  Its
\* requests stay in flight.
Crash(p) ==
  /\ alive[p] /\ crashes < MaxCrash
  /\ alive' = Upd(alive, p, FALSE) /\ crashes' = crashes + 1
  /\ UNCHANGED <<store, net, log, pc, adm, held, snap, tLock, ppc, wait, restarts, inc, late, unheard, first>>

\* The lease keeper reads lock.json before each beat; a lock that is not mine fences the holder and
\* the server exits (lease.rs holds()/fence_holder, server lib.rs contain()).  A startup that never
\* held the lock is not yet beating.
Fenced(p) ==
  /\ alive[p] /\ pc[p] \notin {"idle", "watching", "acquiring"} /\ (lockHolder # Me(p) \/ lockSt # "held")
  /\ alive' = Upd(alive, p, FALSE)
  /\ UNCHANGED <<store, net, log, pc, adm, held, snap, tLock, ppc, wait, crashes, restarts, inc, late, unheard, first>>

\* The orchestrator starts a new process (a fresh identity: nothing carries over).  In the managed
\* cell only the operator may do this, and only on proof the predecessor is gone (I12/I16); the
\* model grants it as an environment step so liveness can be stated.
Restart(p) ==
  /\ ~alive[p] /\ restarts < MaxRestart
  /\ alive' = Upd(alive, p, TRUE) /\ pc' = Upd(pc, p, "idle") /\ adm' = Upd(adm, p, 0) /\ held' = Upd(held, p, 0)
  /\ snap' = Upd(snap, p, NoSnap) /\ tLock' = Upd(tLock, p, NoLock) /\ ppc' = Upd(ppc, p, "idle")
  /\ wait' = Upd(wait, p, {}) /\ first' = Upd(first, p, {})
  /\ restarts' = restarts + 1 /\ inc' = Upd(inc, p, restarts + 1)
  /\ UNCHANGED <<store, net, log, crashes, late, unheard>>

Next ==
  \/ \E p \in Procs :
       Acquire(p) \/ TakeoverRead(p) \/ Takeover(p) \/ Stamp(p) \/ StampReadBack(p) \/ Bind(p) \/ ClaimRead(p)
       \/ ClaimPut(p) \/ Preflight(p) \/ PubRead(p) \/ PubCheck(p) \/ PubPut(p)
       \/ GiveUp(p) \/ Crash(p) \/ Fenced(p) \/ Restart(p)
  \/ \E r \in net : Land(r)

\* Every step but Crash, GiveUp and the publish steps is weakly fair, and a request its sender
\* waits for lands.  A request whose sender stopped (crashed or fenced) is one nobody waits for:
\* nothing promises that it lands (ObjectStore.tla).  A takeover is enabled at any time here, so
\* fairness of TakeoverRead/Takeover stands for "silence is eventually observed by a live successor".
Answered(p) == alive[p] /\ \E r \in wait[p] : Land(r)
Fair(p) == Fenced(p) \/ Restart(p) \/ Acquire(p) \/ TakeoverRead(p) \/ Takeover(p) \/ Stamp(p) \/ StampReadBack(p)
           \/ Bind(p) \/ ClaimRead(p) \/ ClaimPut(p) \/ Answered(p)
Spec == Init /\ [][Next]_vars /\ \A p \in Procs : WF_vars(Fair(p))
\* The same steps with no fairness: nothing is promised to happen.  Used only to show that the
\* checker reports Progress when it does not hold.
SpecUnfair == Init /\ [][Next]_vars

\* contract: none.  The variables' ranges: a check of the model, not a promise.
TypeOK ==
  /\ lockSt \in {"absent", "held"} /\ ledgerGen \in 0..MaxGen /\ mver \in 1..MaxVer
  /\ restarts \in 0..MaxRestart /\ late \in 0..MaxLate
  /\ \A p \in Procs : pc[p] \in {"idle", "watching", "acquiring", "locked", "stamping", "stampDoubt", "stamped",
                                 "bound", "claimRead", "claiming", "claimed"}
                      /\ (ppc[p] \in {"idle", "read", "checked", "putting"}
                           \/ (Variant = "preflight" /\ ppc[p] = "ready"))
                      /\ Cardinality(wait[p]) <= 1 /\ (alive[p] => wait[p] \subseteq net)
                      /\ Cardinality(first[p]) <= 1 /\ (first[p] # {} => pc[p] \in {"bound", "claimRead", "claiming"})

\* contract: Boundary, Processes (G2).  A publish lands only from the holder of the epoch the
\* manifest records at that moment: from a successor's claim on, no publish of its predecessor
\* lands, whether or not the successor has published yet.  This is the stale-writer rejection.
StalePublishRefused == \A i \in 1..Len(log) : log[i].e = log[i].at

\* contract: Boundary, Processes (G2).  Landed publishes carry non-decreasing epochs.  Weaker than
\* StalePublishRefused (it needs a later publish to show a stale one); kept as the history-only
\* form of the one-writer promise.
EpochMonotone == \A i, j \in 1..Len(log) : i < j => log[i].e <= log[j].e

\* contract: E2, write:3.  No two publishes land on one manifest version.
UniqueVersions == \A i, j \in 1..Len(log) : i # j => log[i].v # log[j].v

\* contract: none.  A proposed bound on interference after lock replacement. Until the next
\* replacement at most one ordinary publish by displaced owners can land. This says nothing
\* about acquiring the lock, racing claims, elapsed time or the claimant hearing its answer.
AtMostOneDisplacedPublish ==
  \A i, j \in 1..Len(log) :
    (i < j /\ log[i].displaced # 0) => log[i].displaced # log[j].displaced

\* contract: none.  The zero bound must fail even with the fresh check.
NoDisplacedPublish == \A i \in 1..Len(log) : log[i].displaced = 0

\* contract: Boundary, Processes (G2).  Writers do not interleave: once another writer has
\* published, an earlier writer never publishes again.  (A publish the predecessor lands before
\* the successor's claim is legal history, so A, B is allowed; A, B, A is two writers publishing
\* to one root.)
NoInterleave == \A i, j, k \in 1..Len(log) :
  (i < j /\ j < k /\ log[i].w = log[k].w) => log[j].w = log[i].w

\* contract: Boundary, Processes (G2).  An epoch is held by one process only.
SingleEpochHolder == \A p, q \in Procs : (held[p] > 0 /\ held[p] = held[q]) => p = q

\* contract: Boundary, Processes (G2).  The manifest's admission and epoch never decrease: an
\* owner that lost its admission cannot claim again.
RowsMonotone == [][epochRow' >= epochRow /\ admRow' >= admRow]_vars

\* contract: none.  Not a promise.  It fails, which shows the model reaches a write that takes effect after its
\* sender crashed, restarted or stopped waiting (the failures of ObjectStore.tla).
NothingLandsUnheard == ~unheard

Serving(p) == alive[p] /\ pc[p] = "claimed" /\ held[p] = epochRow /\ epochRow > 0

\* Every process has stopped and no restart is left.
Spent == restarts = MaxRestart /\ \A p \in Procs : ~alive[p]

\* contract: none.  Not a promise of the contract, which promises no availability: a check that
\* the fences do not shut every writer out.  With a bounded number of crashes and fair steps, some
\* live process is eventually and repeatedly the epoch holder, unless every process has stopped
\* and no restart is left (a startup that loses a race or cannot learn its outcome ends, and the
\* model has a fixed number of restarts).  It says nothing about one publish ending (E5): a holder
\* may stay in a publish for ever here.
Progress == []<>(\E p \in Procs : Serving(p)) \/ <>[]Spent
=============================================================================

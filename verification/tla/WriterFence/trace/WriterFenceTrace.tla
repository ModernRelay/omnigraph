---------------------------- MODULE WriterFenceTrace ----------------------------
(***************************************************************************)
(* The trace spec of WriterFence: the model with what the code's store     *)
(* showed after each step, so that a recording of the code can be checked  *)
(* against it (verification/tla/README.md, "Trace validation").            *)
(*                                                                         *)
(* It adds no step and no constraint to WriterFence.  Each step is a step  *)
(* of WriterFence, and ghost variables copy what the step did to the       *)
(* store.  Three are what a reader of the store sees after it: the lock    *)
(* record, the ledger record and the head of __manifest.  Three are what   *)
(* the store's log shows: how the last request that took effect was        *)
(* conditioned (create, replace or put), how many requests took effect,    *)
(* and how many publishes of each process landed.  One is what the code    *)
(* knows of its own requests: how many of each process are sent and not    *)
(* landed.  A recorded observation                                         *)
(* names the values of some variables after one step; the checker searches *)
(* for the unrecorded steps between observations (everystate conform       *)
(* -hidden).  Every observation names all seven, so an unrecorded step     *)
(* cannot be a write the store did not answer, nor a request the code did  *)
(* not send.  The store of WriterFence                                     *)
(* is a function on tuples, which a recording cannot name, so the ghost    *)
(* variables carry its records.                                            *)
(*                                                                         *)
(* A version of __manifest carries the writer epoch and admission rows     *)
(* and the writer: the head record has the fields of the model's version   *)
(* object, `ver` first.                                                    *)
(***************************************************************************)
EXTENDS WriterFence

VARIABLES oLock, oLedger, oHead, oOp, oWrites, oPubs, oFlight

tvars == <<vars, oLock, oLedger, oHead, oOp, oWrites, oPubs, oFlight>>

HeadOf(s) == CHOOSE v \in 1..MaxVer : M(v) \in DOMAIN s /\ \A u \in 1..MaxVer : M(u) \in DOMAIN s => u <= v

\* The ghost variables after a step: read off the store the step produced.
Project ==
  /\ oLock' = IF Lock \in DOMAIN store' THEN store'[Lock] ELSE NoLock
  /\ oLedger' = store'[Ledger]
  /\ oHead' = LET h == HeadOf(store')
              IN [ver |-> h, ep |-> store'[M(h)].ep, ad |-> store'[M(h)].ad, w |-> store'[M(h)].w]
  \* Only Land takes a request out of `net`, one in a step: the request that landed.
  /\ LET gone == net \ net'
         effect == gone # {} /\ Lands(store, CHOOSE r \in gone : TRUE)
     IN /\ oOp' = IF effect THEN (CHOOSE r \in gone : TRUE).op ELSE oOp
        /\ oWrites' = IF effect THEN oWrites + 1 ELSE oWrites
  /\ oPubs' = [p \in Procs |-> Cardinality({i \in 1..Len(log') : log'[i].w[1] = p})]
  /\ oFlight' = [p \in Procs |-> Cardinality({r \in net' : r.from[1] = p})]

TInit ==
  /\ Init
  /\ oLock = NoLock
  /\ oLedger = store[Ledger]
  /\ oHead = [ver |-> 1, ep |-> store[M(1)].ep, ad |-> store[M(1)].ad, w |-> store[M(1)].w]
  /\ oOp = "none"
  /\ oWrites = 0
  /\ oPubs = [p \in Procs |-> 0]
  /\ oFlight = [p \in Procs |-> 0]

TNext == Next /\ Project

TSpec == TInit /\ [][TNext]_tvars
=============================================================================

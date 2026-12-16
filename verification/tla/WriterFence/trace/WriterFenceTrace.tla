---------------------------- MODULE WriterFenceTrace ----------------------------
(***************************************************************************)
(* The trace spec of WriterFence: the model with what the code's store     *)
(* showed after each step, so that a recording of the code can be checked  *)
(* against it (verification/tla/README.md, "Trace validation").            *)
(*                                                                         *)
(* It adds no step and no constraint to WriterFence.  Each step is a step  *)
(* of WriterFence, and three ghost variables copy what a reader of the     *)
(* store sees after it: the lock record, the ledger record and the head of *)
(* __manifest.  A recorded observation names the values of some variables  *)
(* after one step; the checker searches for the unrecorded steps between   *)
(* observations (everystate conform -hidden).  The store of WriterFence is *)
(* a function on tuples, which a recording cannot name, so the ghost       *)
(* variables carry its records.                                            *)
(*                                                                         *)
(* A version of __manifest carries the writer epoch and admission rows     *)
(* and the writer: the head record has the fields of the model's version   *)
(* object, `ver` first.                                                    *)
(***************************************************************************)
EXTENDS WriterFence

VARIABLES oLock, oLedger, oHead

tvars == <<vars, oLock, oLedger, oHead>>

HeadOf(s) == CHOOSE v \in 1..MaxVer : M(v) \in DOMAIN s /\ \A u \in 1..MaxVer : M(u) \in DOMAIN s => u <= v

\* The ghost variables after a step: read off the store the step produced.
Project ==
  /\ oLock' = IF Lock \in DOMAIN store' THEN store'[Lock] ELSE NoLock
  /\ oLedger' = store'[Ledger]
  /\ oHead' = LET h == HeadOf(store')
              IN [ver |-> h, ep |-> store'[M(h)].ep, ad |-> store'[M(h)].ad, w |-> store'[M(h)].w]

TInit ==
  /\ Init
  /\ oLock = NoLock
  /\ oLedger = store[Ledger]
  /\ oHead = [ver |-> 1, ep |-> store[M(1)].ep, ad |-> store[M(1)].ad, w |-> store[M(1)].w]

TNext == Next /\ Project

TSpec == TInit /\ [][TNext]_tvars
=============================================================================

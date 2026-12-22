---------------------------- MODULE ObjectStore ----------------------------
(***************************************************************************)
(* The store and the failures every protocol model assumes: the Boundary   *)
(* section of docs/dev/contract.md, stated once.                           *)
(*                                                                         *)
(*   The store.   Creating a name has exactly one winner.  A read sees     *)
(*                every completed write.                                   *)
(*   Failures.    A request may fail, land late or answer unclearly.  A    *)
(*                response may be lost.  A process may stop at any point.  *)
(*                                                                         *)
(* How a model uses it.  The model keeps two variables:                    *)
(*   store   a function from the names that exist to their values          *)
(*   net     the set of requests that were sent and have not landed        *)
(* A writer never changes `store`.  It adds a request to `net` and waits.  *)
(* One environment action lands any request of `net` at any later time:    *)
(*   store' = Apply(store, r), net' = net \ {r}                            *)
(* and gives the answer Lands(store, r) to the sender only if the sender   *)
(* is the same incarnation and still waits for r.  That one rule gives     *)
(* every failure above, as far as a model's bounds on senders that stop    *)
(* waiting and on crashes allow:                                           *)
(*   lands late        r lands after any number of other steps             *)
(*   response lost     the sender stopped waiting before r landed          *)
(*   answers unclearly the same, seen from the sender: it must read back   *)
(*   fails             r never lands (no fairness is promised for a        *)
(*                     request nobody waits for).  A store that answers    *)
(*                     "refused" for a reason other than the condition is  *)
(*                     this case with a sender that stops waiting, or      *)
(*                     that stops: the model must give the sender one of   *)
(*                     those two steps, and the code's path for a definite *)
(*                     error must do no more than its in-doubt path does   *)
(*   process stops     a crash leaves the requests of the process in `net` *)
(* A read is one step on `store`, so it sees every write that landed.  A   *)
(* read that fails is a step that does not happen, or a process that       *)
(* stops, so a model covers it only as far as its bound on crashes         *)
(* allows.  Under fairness a read is a step that happens: a liveness       *)
(* property assumes that the store answers every read with the value, not  *)
(* with an error.  That is a narrower condition than the "while the store  *)
(* answers" of the contract's E5.                                          *)
(*                                                                         *)
(* A delete removes a name (a collector deletes).  It lands like any       *)
(* request, and a name is free to create again afterwards.                 *)
(*                                                                         *)
(* A conditional replacement compares the value the writer read.  This is  *)
(* the weakest form a store gives (an S3 ETag is a digest of the content), *)
(* so a model that needs two writes of one name to differ must make their  *)
(* values differ, as the code does with a lock id or an attempt id.        *)
(*                                                                         *)
(* A listing is DOMAIN store: it sees every name that was created and not  *)
(* deleted, as a read does (S3 lists strongly consistently).               *)
(*                                                                         *)
(* Not modelled: a request that lands twice (a client that sends again     *)
(* sends a second request), and storage that lies (contract D24).          *)
(***************************************************************************)

\* A request.  `from` is the sender's incarnation and `what` is the sender's
\* own label for the request; the store reads neither.  `old` is the value a
\* conditional replacement expects; the other kinds carry NoOld there, so a
\* request holds one copy of the value it writes.
NoOld == "none"
Req(op, from, what, name, old, val) ==
  [op |-> op, from |-> from, what |-> what, name |-> name, old |-> old, val |-> val]

\* Create `name` only if it does not exist.
CreateReq(from, what, name, val) == Req("create", from, what, name, NoOld, val)
\* Replace `name` only if it still holds `old` (if-match).
ReplaceReq(from, what, name, old, val) == Req("replace", from, what, name, old, val)
\* Write `name` whatever it holds.
PutReq(from, what, name, val) == Req("put", from, what, name, NoOld, val)
\* Remove `name` whatever it holds (a name that does not exist stays free).
DeleteReq(from, what, name) == Req("delete", from, what, name, NoOld, NoOld)

\* Whether r takes effect on store s.  This is also the answer the store gives.
Lands(s, r) ==
  CASE r.op = "create"  -> r.name \notin DOMAIN s
    [] r.op = "replace" -> r.name \in DOMAIN s /\ s[r.name] = r.old
    [] r.op = "put"     -> TRUE
    [] r.op = "delete"  -> TRUE

\* The store after r arrives.
Apply(s, r) ==
  IF ~Lands(s, r) THEN s
  ELSE IF r.op = "delete" THEN [n \in DOMAIN s \ {r.name} |-> s[n]]
  ELSE [n \in DOMAIN s \cup {r.name} |-> IF n = r.name THEN r.val ELSE s[n]]
=============================================================================

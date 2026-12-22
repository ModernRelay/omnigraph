---------------------------- MODULE RecordGate ----------------------------
(***************************************************************************)
(* The recorded-operation record gate: one operation, its run, cancel      *)
(* callers and a successor process.  Mirrors                               *)
(*   crates/omnigraph-server/src/recorded_operations.rs   (S)              *)
(*   crates/omnigraph-cluster/src/operations.rs           (C)              *)
(*   crates/omnigraph/src/db/omnigraph/optimize.rs   the run's cancel      *)
(*       checks and what its report says of a cancel                       *)
(* at main 9742fbdb (post #1605, merge commit 288c52e0; pre-merge parent   *)
(* cd0eef46).  Line numbers below are for that commit; see README.md for   *)
(* how to refresh them.                                                    *)
(*                                                                         *)
(* Promise (contract E4, issue #1554): a cancel answered 202 is never lost:*)
(* once the operation has ended, its record carries a trace of the cancel. *)
(*                                                                         *)
(* Gate selects the code version:                                          *)
(*   "post"        main today.                                             *)
(*   "pre"         cd0eef46: the route wrote nothing, it only set the live *)
(*                 run's flag, and answered 202 from the snapshot.         *)
(*   "postNoCopy"  mutation of "post": the run's terminal write keeps the  *)
(*                 run's own copy of the record instead of the stored      *)
(*                 cancellation_request (drops the copy at C:748).         *)
(*                                                                         *)
(* Abstractions: one operation, one scope slot, one graph.  Cancelers are  *)
(* anonymous (the actor string is not modelled, nor its 256-byte bound).   *)
(* The reason text is reduced to one bit, `note`.  Table outcomes, nonce,  *)
(* digests, admission, the unresolved cap and the settlement-branch walk   *)
(* are left out: settlement is one step that picks succeeded or failed,    *)
(* and nothing promises that it happens (a lookup that finds the head      *)
(* unchanged leaves the publication in doubt, resolution.rs).              *)
(* Eviction of old terminal records (C push_terminal) is left out on       *)
(* purpose; the docs state a cancel on an evicted record answers unknown.  *)
(* Shutdown and deployment cancels (reason only, no request) are left out, *)
(* and so are the terminal state a deleted graph gives an unresolved       *)
(* record (unsettled), a terminal write the store refuses, and the pending *)
(* ending saved for it.  A hook write the store refuses is modelled        *)
(* (RunHookRefused).                                                       *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Cancelers, Gate, MaxCrash
ASSUME Gate \in {"post", "pre", "postNoCopy"}

Terminal == {"succeeded", "failed", "cancelled", "interrupted"}
Active   == {"running", "publishing", "unresolved"}

VARIABLES
  rec,        \* the stored record's state (C:112 OperationState)
  recCancel,  \* the stored record's cancellation_request is set (C:358)
  note,       \* the terminal record's reason says a cancel arrived (S:1289-1305, pre only)
  flag,       \* the live run's OptimizeCancellation flag and cancel_reason (S:215, S:289-314)
  runPc,      \* where the run task is
  runSaw,     \* what the engine's last cancel check saw (optimize.rs:1077-1078)
  ending,     \* the ending the run decided (S:1134-1169); "late" is succeeded with a cancel
              \* that arrived after the engine's last check (RunCancellation::ArrivedLate,
              \* optimize.rs:1179-1183); "silent" writes nothing (Ending::Silent)
  cPc,        \* each canceler: "idle" | "done"
  answered,   \* cancelers answered 202
  crashes     \* successor takeovers so far

vars == <<rec, recCancel, note, flag, runPc, runSaw, ending, cPc, answered, crashes>>

Init ==
  /\ rec = "running"          \* S:1029 transition to running; set_live at S:908-917 made the run live
  /\ recCancel = FALSE
  /\ note = FALSE
  /\ flag = FALSE
  /\ runPc = "pre"
  /\ runSaw = FALSE
  /\ ending = "none"
  /\ cPc = [c \in Cancelers |-> "idle"]
  /\ answered = {}
  /\ crashes = 0

\* --- the run (S:run, 1015) ----------------------------------------------

\* The engine's last cancel check reads the flag (optimize.rs:1077-1078).  It comes before the
\* publication: a cancel it sees discards the run's updates, so no hook follows.
RunEngine ==
  /\ runPc = "pre"
  /\ runSaw' = flag
  /\ runPc' = "checked"
  /\ UNCHANGED <<rec, recCancel, note, flag, ending, cPc, answered, crashes>>

\* The before-publish hook: transition to publishing under the gate (S:1064-1099).  Only a run
\* with something to publish that saw no cancel takes it; a run with nothing to publish goes
\* from the check straight to its ending.  Fails (run ends silently) if the record no longer
\* holds the run active.
RunHook ==
  /\ runPc = "checked" /\ ~runSaw
  /\ IF rec = "running"
       THEN /\ rec' = "publishing" /\ runPc' = "hooked"
       ELSE /\ rec' = rec /\ runPc' = "gone"
  /\ UNCHANGED <<recCancel, note, flag, runSaw, ending, cPc, answered, crashes>>

\* The store refuses the hook's write of `publishing`, or answers unclearly (publishing_in_doubt):
\* the run ends with Ending::Silent.  It is still live until then, so a cancel is answered
\* against it; its last hold of the gate writes nothing and clears the live entry.  The record
\* is left `running` with no run, an orphan, until something reads it (Interrupt).
RunHookRefused ==
  /\ runPc = "checked" /\ ~runSaw /\ rec = "running"
  /\ ending' = "silent" /\ runPc' = "decided"
  /\ UNCHANGED <<rec, recCancel, note, flag, runSaw, cPc, answered, crashes>>

\* The run decides its ending, with no gate held (S:1122-1169, :1301-1309):
\* a seen cancel gives cancelled; any other report succeeded; an error failed.  The report is
\* built here: a flag set after the last check and before this step is in it as ArrivedLate
\* (also across the hook: the cancel came while the record still said running), a flag set
\* after this step is in no report.
RunDecide ==
  /\ runPc \in {"checked", "hooked"}
  /\ ending' = IF runSaw THEN "cancelled" ELSE IF flag THEN "late" ELSE "succeeded"
  /\ runPc' = "decided"
  /\ UNCHANGED <<rec, recCancel, note, flag, runSaw, cPc, answered, crashes>>

RunDecideFail ==
  /\ runPc \in {"checked", "hooked"}
  /\ ~runSaw
  /\ ending' = "failed"
  /\ runPc' = "decided"
  /\ UNCHANGED <<rec, recCancel, note, flag, runSaw, cPc, answered, crashes>>

\* The terminal write: lock_operations (S:1198), update (S:1207) -> finish (C:736-751).
\* A record the run no longer holds active (a successor interrupted it) is not written, and a
\* silent ending writes nothing and leaves the run gone.
RunWrite ==
  /\ runPc = "decided"
  /\ IF rec \in {"running", "publishing"} /\ ending # "silent"
       THEN /\ rec' = IF ending = "late" THEN "succeeded" ELSE ending
            /\ recCancel' = IF Gate = "postNoCopy" THEN FALSE ELSE recCancel   \* C:746-748
            /\ note' = (Gate = "pre" /\ ending = "late")                      \* ArrivedLate prose, pre only
       ELSE /\ UNCHANGED <<rec, recCancel, note>>
  /\ runPc' = IF ending = "silent" THEN "gone" ELSE "done"
  /\ UNCHANGED <<flag, runSaw, ending, cPc, answered, crashes>>

\* --- the cancel route (S:cancel_operation 1460, find_authorized 1355) ----

\* One hold of the gate (S:1371) covers the lookup, the request write (S:1387)
\* and the answer, so the route is one step.  An ended record answers 200 and
\* writes nothing (C:693 CancellationOutcome::Ended).  The lookup first interrupts a record whose
\* run is gone (S:update -> interrupt_orphans), so no cancel is answered against an orphan.
Cancel(c) ==
  /\ cPc[c] = "idle"
  /\ ~(runPc = "gone" /\ rec \in {"running", "publishing"})
  /\ cPc' = [cPc EXCEPT ![c] = "done"]
  /\ IF rec \in Terminal
       THEN UNCHANGED <<recCancel, flag, answered>>            \* 200, record unchanged
       ELSE /\ answered' = answered \cup {c}                   \* 202
            /\ IF Gate = "pre"
                 THEN /\ UNCHANGED recCancel                   \* pre: no record write (cd0eef46 :1379-1389)
                      /\ flag' = IF rec = "publishing" /\ runPc # "gone" THEN flag ELSE (flag \/ runPc \notin {"gone", "done"})
                 ELSE /\ recCancel' = TRUE                     \* C:713-715, CAS before the answer
                      /\ flag' = IF rec = "publishing" THEN flag   \* recorded, not signalled (S:1403-1413)
                                 ELSE (flag \/ runPc \notin {"gone", "done"})
  /\ UNCHANGED <<rec, note, runPc, runSaw, ending, crashes>>

\* --- a successor process (S:update 576 -> interrupt_orphans C:664; settle C:779) ---

\* The writer is displaced or restarts: the run is gone and writes nothing (S:1143-1148).
Displace ==
  /\ crashes < MaxCrash
  /\ runPc \notin {"gone", "done"}
  /\ runPc' = "gone"
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<rec, recCancel, note, flag, runSaw, ending, cPc, answered>>

\* interrupt_orphans: running -> interrupted, publishing -> unresolved; the Operation moves whole.
Interrupt ==
  /\ runPc = "gone"
  /\ rec \in {"running", "publishing"}
  /\ rec' = IF rec = "running" THEN "interrupted" ELSE "unresolved"
  /\ UNCHANGED <<recCancel, note, flag, runPc, runSaw, ending, cPc, answered, crashes>>

\* settle: the walk of the settlement branch resolves an unresolved publication.
Settle ==
  /\ rec = "unresolved"
  /\ \E e \in {"succeeded", "failed"} : rec' = e
  /\ UNCHANGED <<recCancel, note, flag, runPc, runSaw, ending, cPc, answered, crashes>>

Done == /\ runPc = "done" /\ UNCHANGED vars

Next ==
  \/ RunHook \/ RunHookRefused \/ RunEngine \/ RunDecide \/ RunDecideFail \/ RunWrite
  \/ \E c \in Cancelers : Cancel(c)
  \/ Displace \/ Interrupt \/ Settle

\* A run that ended with the gate: no more steps except late cancels.  Deadlock
\* is allowed when nothing is left to do.
Spec == Init /\ [][Next]_vars /\ WF_vars(RunHook) /\ WF_vars(RunEngine)
        /\ WF_vars(RunDecide) /\ WF_vars(RunWrite) /\ WF_vars(Interrupt)

\* The same steps with no fairness: nothing is promised to happen.  Used only to show that the
\* checker reports RunEnds when it does not hold.
SpecUnfair == Init /\ [][Next]_vars

\* --- properties ----------------------------------------------------------

\* contract: none.  The variables' ranges: a check of the model, not a promise.
TypeOK ==
  /\ rec \in Terminal \cup Active
  /\ recCancel \in BOOLEAN /\ note \in BOOLEAN /\ flag \in BOOLEAN
  /\ runPc \in {"pre", "checked", "hooked", "decided", "done", "gone"}
  /\ ending \in {"none", "cancelled", "succeeded", "late", "failed", "silent"}
  /\ answered \subseteq Cancelers
  /\ crashes \in 0..MaxCrash

TraceOnRecord == recCancel \/ rec = "cancelled" \/ note

\* contract: E4.  A cancel answered 202 appears on the terminal record.
CancelKept == (answered # {} /\ rec \in Terminal) => TraceOnRecord

\* contract: E4.  What the post-#1605 doc says: the request is on the record before the
\* answer.
AnsweredIsRecorded == answered # {} => recCancel

\* contract: E5.  Liveness: no record stays held by a run for ever.  It ends, or a successor
\* leaves it unresolved for settlement, which nothing here promises to finish.  Fairness: the
\* run's steps and Interrupt are weakly fair; Displace and Settle are not.  Assumed: the run's
\* terminal write is not refused by the store, and something reads the record after a run that
\* was displaced or that ended silently because the store refused its hook write (the code
\* interrupts an orphan on the next access, not by itself).
RunEnds == <> (rec \in Terminal \cup {"unresolved"})
=============================================================================

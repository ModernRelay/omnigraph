---------------------------- MODULE GraphLog ----------------------------
(*
  Model of the log protocol of the RFC "Graph writes through one log"
  (docs/rfcs/2026-11-26-graph-writes-through-one-log.md), with the claim
  and epoch semantics of the writer-epoch-fence RFC.  It describes a design:
  no code implements this protocol yet.  ../README.md gives the
  configurations and what each shows.

  Store and failures.  The store and its failures are ObjectStore.tla's: a
  create is put-if-absent, a conditional write compares the value its sender
  read, a request lands at any later time, also after its sender stopped
  waiting (Timeout) or stopped (Crash), and a read sees every landed write.
  This module keeps two stores, `log` (the entries, by key) and `ctl` (the one
  CAS object of fix 3, named CtlName), and one set of in-flight requests
  (`net`).  Every create and every conditional write of a writer is an
  ObjectStore request in `net`; the environment action Land applies it with
  Lands and Apply.  The collector's delete, or its overwrite by a tombstone,
  is a request that lands in the step the collector sends it (GcReq): a
  collector waits for it, so a delete that lands late is not a failure of
  its own, and a collector that acts on an old bound is GcStaleOn.

  What is modelled:
   - A store of entries by key.  A create is put-if-absent.  Delete is allowed.
     Listing and reads are strongly consistent (S3 list-after-write).
   - Entry = one record + a copy of the branch map (+ a floor field for fix 1).
     Record kinds: genesis, commit (with epoch, previous-commit pointer, and a
     snapshot every SnapEvery commits), claim, checkpoint (flush), floor.
   - Writers: read the newest entry, admit, build the next entry, issue a
     conditional create as an IN-FLIGHT request (a set `net`) that may land
     arbitrarily later.  The reply goes to the writer only if it still waits.
     Optional lost acknowledgement / timeout / read-back / crash.
   - Request identity: a commit carries the identity of its request.  A client
     that got no answer may send the request again to any writer (MaxResends),
     and a writer looks for the identity in the history first (RequestWindow).
   - GC: watermark W = min over branches of min(newest snapshot, covered),
     atomic read-and-delete, or a stale deleter that read the bound earlier.
   - Cold reader: newest entry map, then chases previous-commit pointers back
     to the newest snapshot, one get per entry it has not read (interleaves with
     GC, late create).  It never gets the newest entry twice.
   - Refreshing reader: lists names after the newest name seen, applies them.
     A ghost records how many commits had landed when a refresh began.
   - Ghost state (never read by the protocol): `truth` = the commits that
     landed in log order (landing at newest+1), `gEpoch` = highest epoch a
     claim has landed for, `acked` = acknowledged commits with how they landed.

  Fix flags.  All FALSE is the variant the configurations call `reuse`: the collector
  deletes an entry, so its position can be written again.  It is the RFC as first drafted.
   FixFloorLog  1: floor record in the log; GC deletes below the published
                   floor; writer re-reads newest entry after its create lands
                   and refuses to acknowledge when its position is at or below
                   the floor.
   FixTombstone 2: GC overwrites a deleted entry with a tombstone at the same name.
   How a publisher settles a create whose answer it did not get (LossyAck).  It
   reads its position back, and two independent rules decide what it concludes
   (both FALSE = one reading of the RFC as revised on 2026-12-15, before the
   digest: that revision says a tombstone is a conflict, and does not say how a
   second put answered "already present" is settled):
   TombDigest         the tombstone keeps a digest of the entry it replaced, and the
                      read-back compares what is there, entry or tombstone, with
                      the digest of the object the publisher put: equal is success,
                      different is the conflict.  FALSE: a tombstone there means
                      another writer won.
   SecondPutReadsBack a second put answered "already present" is settled by the same
                      read-back.  FALSE: it means another writer won, and the
                      request is prepared again.
   ClaimRereads    FALSE = the writer-epoch-fence RFC: a claim keeps the epoch its
                   first attempt read, and a retry that reads another epoch is
                   refused (WriterFenced).  TRUE: a retry reads the epoch again, so
                   a claim that lost a race silently becomes a second takeover.
   MaxResends      how many times a client whose write got no answer (its writer
                   crashed or gave up) sends the same request again, with the same
                   identity, to any writer (0 = never).
   RequestWindow   what a writer that prepares a commit knows of the requests
                   already applied.  When the request's identity is among them it
                   returns a receipt and writes nothing, also when it is fenced.
                   "history"    every commit of the branch (an idealization: the
                                RFC does not yet say how a writer that opens the
                                branch learns the identities below the covered
                                position);
                   "uncovered"  what the RFC's cold read fetches: the newest snapshot,
                                which carries the identities of every commit up to
                                it, and the commits above the covered position.
                                It misses a commit that is newer than the snapshot
                                and already covered;
                   "none"       nothing: no lookup.
                   The bound of the window, the request base and expiry are not
                   modelled, and the receipt is not compared with the first answer.
   EarlyExists     the store may answer a re-sent create "already present" while
                   the earlier copy is still in flight and the name still reads
                   absent (docs/dev/lance-fences.md, the conditional-request
                   policy).
   FixCas       3: floor and epochs live in one CAS object `ctl`; claims and
                   floor raises are CAS requests; writer re-reads ctl before ack.
   FixNamespace 4: entry names include the epoch of the creator; a claim
                   closes the old epoch's namespace at the claim's position.
                   (single branch only; readers get an oracle for "in force".)
   AckRecheckEpoch  an ack-time re-read of the newest map, refusing when its
                   epoch is above the writer's (used with 4, and alone as "6").
   ReaderValidate 5: after folding / applying, re-read the newest map and
                   retry when any position read is below the watermark.
*)
EXTENDS Naturals, Sequences, FiniteSets, TLC, ObjectStore

CONSTANTS Writers, ColdReaders, Refreshers, Gcs, Branches, RB, NoWriter
CONSTANTS MaxPos, MaxEp, MaxCommits, MaxFlushes, MaxRaises, MaxSeq, MaxPuts,
          SnapEvery, MaxColdReads, MaxRefreshes, MaxGcRuns, MaxRetries
CONSTANTS FixFloorLog, FixTombstone, FixCas, FixNamespace,
          AckRecheckEpoch, ReaderValidate, RefreshDense,
          LossyAck, GcAtomicOn, GcStaleOn
CONSTANTS FixAge, AgeD, MaxTick
\* Probes: keep the ghost state that only the Sanity invariants read (a collector that deleted,
\* a create below the newest entry, a create that landed out of order, a refused
\* acknowledgement, and how an acknowledged commit landed).  With FALSE it stays constant and adds
\* no state; a configuration that sets TRUE shows a Sanity invariant fail, which proves its state
\* is reachable.
CONSTANTS Probes
\* FloorCheckClaims: with FixFloorLog, also apply the post-create floor check to claim records
\* (FALSE = check commit records only; used to ask whether the claim path needs the check).
CONSTANTS FloorCheckClaims
CONSTANTS TombDigest, SecondPutReadsBack, ClaimRereads, MaxResends, RequestWindow, EarlyExists
ASSUME RequestWindow \in {"none", "uncovered", "history"}

\* ------------------------------------------------------------ helpers
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Epochs == 0..MaxEp
IsPrefix(s, t) == Len(s) <= Len(t) /\ SubSeq(t, 1, Len(s)) = s

VARIABLES log, ctl, net, clk, landTick,
          truth, gEpoch, closeAt, landInfo, acked, ackedClaims,
          deleted, holeTry, holeAfter, displaced, zombieLanded, refused, falseLost, pending,
          nCommit, nFlush, nRaise,
          wSt, wEp, wOp, wReq, wRep, wTry, wRetry, wSeq,
          crSt, crM, crCur, crAcc, crMin, crLen, crNum, returned,
          fSt, fList, fNum, fS, fHist, fMEp, fMHd, fReg,
          kS, kHist, kMEp, kMHd, kReg, kFirst, kNeed, fEnd,
          gcSt, gcBound, gcRuns

storeV  == <<log, ctl, net, clk, landTick>>
ghostV  == <<truth, gEpoch, closeAt, landInfo, acked, ackedClaims,
             deleted, holeTry, holeAfter, displaced, zombieLanded, refused, falseLost, pending>>
cntV    == <<nCommit, nFlush, nRaise>>
wV      == <<wSt, wEp, wOp, wReq, wRep, wTry, wRetry, wSeq>>
crV     == <<crSt, crM, crCur, crAcc, crMin, crLen, crNum, returned>>
fV      == <<fSt, fList, fNum, fS, fHist, fMEp, fMHd, fReg,
             kS, kHist, kMEp, kMHd, kReg, kFirst, kNeed, fEnd>>
gcV     == <<gcSt, gcBound, gcRuns>>
vars    == <<storeV, ghostV, cntV, wV, crV, fV, gcV>>

Rec(kind, br, ep, id, prev, snap, hist, new, upto) ==
  [kind |-> kind, br |-> br, ep |-> ep, id |-> id, prev |-> prev,
   snap |-> snap, hist |-> hist, new |-> new, upto |-> upto]
Entry(rec, bm, fl) == [rec |-> rec, bm |-> bm, fl |-> fl]

GenId == <<NoWriter, 0>>
GenRec == Rec("genesis", RB, 0, GenId, 0, TRUE, <<>>, 0, 0)
GenBM == [b \in Branches |-> [head |-> 1, cnt |-> 0, snap |-> 1, cov |-> 1, ep |-> 0]]
GenEntry == Entry(GenRec, GenBM, 0)
TombE == Entry(Rec("tomb", RB, 0, GenId, 0, FALSE, <<>>, 0, 0), GenBM, 0)
IsTomb(e) == e.rec.kind = "tomb"
\* The tombstone that replaces entry e.  Under "digest" it keeps the digest of e (here the
\* request id: no two entries put at one name share it).
TombOf(e) == IF TombDigest
             THEN Entry(Rec("tomb", RB, 0, e.rec.id, 0, FALSE, <<>>, 0, 0), GenBM, 0)
             ELSE TombE

\* The writer's own label of a request (ObjectStore.tla: the store never reads it).
\*   t   what the request is: "put" (an entry), "casclaim" or "casraise" (a write of `ctl`)
\*   bt  the clock when a create was prepared
\*   re  which sending of the same create this is (0 the first)
\*   cs  which sending of the request by its client this create serves (0 the first), so a
\*       request sent again is a second request, also to the same writer at the same position
\*   br, ep, fl  the branch, the new epoch and the new floor of a CAS
NoWhat == [t |-> "none", br |-> RB, ep |-> 0, fl |-> 0, bt |-> 0, re |-> 0, cs |-> 0]
NoReq == Req("none", NoWriter, NoWhat, <<0, 0>>, NoOld, NoOld)
\* A writer creates the entry e at key k.
LogCreate(w, cs, k, e) == CreateReq(w, [NoWhat EXCEPT !.t = "put", !.bt = clk, !.cs = cs], k, e)
\* A writer replaces `ctl` as it read it by `new`.
CtlName == "ctl"
CtlObj == (CtlName :> ctl)
CtlReplace(w, t, b, new, ep, fl) ==
  ReplaceReq(w, [NoWhat EXCEPT !.t = t, !.br = b, !.ep = ep, !.fl = fl], CtlName, ctl, new)
\* A writer's operation.  `base` is the epoch the first attempt of a claim read.
\* `sent` is how many times its client has sent it again.
NoOp == [kind |-> "none", br |-> RB, id |-> GenId, base |-> 0, sent |-> 0]
NoRep == [st |-> "none", late |-> FALSE, valid |-> FALSE, post |-> FALSE]


\* ------------------------------------------------------------ store views
NS(e) == IF FixNamespace THEN e ELSE 0

NameValid(k) ==
  IF ~FixNamespace THEN TRUE
  ELSE LET e == k[1]  p == k[2] IN
       /\ IF e = 0 THEN TRUE ELSE (closeAt[e-1] # 0 /\ p > closeAt[e-1])
       /\ (closeAt[e] = 0 \/ p <= closeAt[e])

ValidNames == {k \in DOMAIN log : NameValid(k)}
NewestPos  == Max({k[2] : k \in ValidNames})
NewestKey  == CHOOSE k \in ValidNames : k[2] = NewestPos
NewestE    == log[NewestKey]
PresentAt(p) == \E k \in ValidNames : k[2] = p /\ ~IsTomb(log[k])
EntryAt(p)   == log[CHOOSE k \in ValidNames : k[2] = p /\ ~IsTomb(log[k])]

BmW(bm) == Min({Min({bm[b].snap, bm[b].cov}) : b \in Branches})

AdmEp(b) == IF FixCas THEN ctl.ep[b] ELSE NewestE.bm[b].ep
GcBoundNow == IF FixCas THEN ctl.fl
              ELSE IF FixFloorLog THEN NewestE.fl
              ELSE BmW(NewestE.bm)

BadFold == [ok |-> FALSE, f |-> <<>>]
RECURSIVE Chase(_, _, _, _)
Chase(b, cur, sp, acc) ==
  IF cur = 0 \/ cur < sp \/ ~PresentAt(cur) THEN BadFold
  ELSE LET e == EntryAt(cur) IN
       IF cur = sp
       THEN IF e.rec.kind = "genesis"
               \/ (e.rec.kind = "commit" /\ e.rec.br = b /\ e.rec.snap)
            THEN [ok |-> TRUE, f |-> e.rec.hist \o acc]
            ELSE BadFold
       ELSE IF e.rec.kind = "commit" /\ e.rec.br = b
            THEN Chase(b, e.rec.prev, sp, <<e.rec.id>> \o acc)
            ELSE BadFold
StoreFold(b) == LET m == NewestE.bm[b] IN Chase(b, m.head, m.snap, <<>>)

\* ------------------------------------------------------------ init
Init ==
  /\ log = (<<0, 1>> :> GenEntry)
  /\ ctl = [ver |-> 0, fl |-> 0, ep |-> [b \in Branches |-> 0]]
  /\ net = {}
  /\ clk = 0 /\ landTick = (<<0, 1>> :> 0)
  /\ truth = [b \in Branches |-> <<>>]
  /\ gEpoch = [b \in Branches |-> 0]
  /\ closeAt = [e \in Epochs |-> 0]
  /\ landInfo = (<<0, 1>> :> NoRep)
  /\ acked = {} /\ ackedClaims = {}
  /\ deleted = FALSE /\ holeTry = FALSE /\ holeAfter = FALSE /\ displaced = FALSE /\ zombieLanded = FALSE /\ refused = 0
  /\ falseLost = FALSE /\ pending = {}
  /\ nCommit = 0 /\ nFlush = 0 /\ nRaise = 0
  /\ wSt = [w \in Writers |-> "Idle"]
  /\ wEp = [w \in Writers |-> [b \in Branches |-> 0]]
  /\ wOp = [w \in Writers |-> NoOp]
  /\ wReq = [w \in Writers |-> NoReq]
  /\ wRep = [w \in Writers |-> NoRep]
  /\ wTry = [w \in Writers |-> 0]
  /\ wRetry = [w \in Writers |-> 0]
  /\ wSeq = [w \in Writers |-> 0]
  /\ crSt = [r \in ColdReaders |-> "idle"]
  /\ crM = [r \in ColdReaders |-> GenBM[RB]]
  /\ crCur = [r \in ColdReaders |-> 0]
  /\ crAcc = [r \in ColdReaders |-> <<>>]
  /\ crMin = [r \in ColdReaders |-> 0]
  /\ crLen = [r \in ColdReaders |-> 0]
  /\ crNum = [r \in ColdReaders |-> 0]
  /\ returned = {}
  /\ fSt = [f \in Refreshers |-> "idle"]
  /\ fList = [f \in Refreshers |-> {}]
  /\ fNum = [f \in Refreshers |-> 0]
  /\ fS = [f \in Refreshers |-> 1]
  /\ fHist = [f \in Refreshers |-> <<>>]
  /\ fMEp = [f \in Refreshers |-> 0]
  /\ fMHd = [f \in Refreshers |-> 1]
  /\ fReg = [f \in Refreshers |-> FALSE]
  /\ kS = [f \in Refreshers |-> 1]
  /\ kHist = [f \in Refreshers |-> <<>>]
  /\ kMEp = [f \in Refreshers |-> 0]
  /\ kMHd = [f \in Refreshers |-> 1]
  /\ kReg = [f \in Refreshers |-> FALSE]
  /\ kFirst = [f \in Refreshers |-> 0]
  /\ kNeed = [f \in Refreshers |-> {}]
  /\ fEnd = [f \in Refreshers |-> "none"]
  /\ gcSt = [g \in Gcs |-> "idle"]
  /\ gcBound = [g \in Gcs |-> 0]
  /\ gcRuns = [g \in Gcs |-> 0]

\* ------------------------------------------------------------ writers
\* Plan: what the writer would send if it prepared op now.
\* can: send req.  fenced: refused, the writer no longer holds its epoch.  dup: the request is
\* already in the branch's history; return its first receipt and send nothing.
Mk(can, fenced, req) == [can |-> can, fenced |-> fenced, dup |-> FALSE, req |-> req]
NoPlan == Mk(FALSE, FALSE, NoReq)
DupPlan == [NoPlan EXCEPT !.dup = TRUE]
InHist(b, id) == LET f == StoreFold(b) IN f.ok /\ \E i \in 1..Len(f.f) : f.f[i] = id
AboveCov(b, id) == \E k \in ValidNames : /\ k[2] > NewestE.bm[b].cov /\ ~IsTomb(log[k])
                                           /\ log[k].rec.kind = "commit" /\ log[k].rec.br = b
                                           /\ log[k].rec.id = id
\* The identities the newest snapshot of the branch carries (the collector keeps that entry).
InSnap(b, id) == LET sp == NewestE.bm[b].snap IN
                 PresentAt(sp) /\ \E i \in 1..Len(EntryAt(sp).rec.hist) : EntryAt(sp).rec.hist[i] = id
\* The request is one the writer knows to be applied already (RequestWindow).
Applied(b, id) == CASE RequestWindow = "history"   -> InHist(b, id)
                    [] RequestWindow = "uncovered" -> InSnap(b, id) \/ AboveCov(b, id)
                    [] OTHER -> FALSE

Plan(w, op) ==
  LET E == NewestE
      n == NewestPos
      b == op.br
      bmb == E.bm[b]
      mine == wEp[w][b]
      adm == AdmEp(b)
      room == n + 1 <= MaxPos
  IN
  IF op.kind = "commit" THEN
    \* The lookup comes first: a fenced writer still answers a request it finds applied.
    IF Applied(b, op.id) THEN DupPlan
    ELSE IF mine < adm THEN Mk(FALSE, TRUE, NoReq)
    ELSE
      LET cnt == bmb.cnt + 1
          isSnap == (cnt % SnapEvery = 0)
          fold == StoreFold(b)
          rec == Rec("commit", b, mine, op.id, bmb.head, isSnap,
                     IF isSnap THEN fold.f \o <<op.id>> ELSE <<>>, 0, 0)
          nbm == [E.bm EXCEPT ![b] = [head |-> n + 1, cnt |-> cnt,
                    snap |-> IF isSnap THEN n + 1 ELSE bmb.snap,
                    cov |-> bmb.cov, ep |-> bmb.ep]]
      IN IF room /\ fold.ok
         THEN Mk(TRUE, FALSE, LogCreate(w, op.sent, <<NS(mine), n + 1>>,
                                        Entry(rec, nbm, E.fl)))
         ELSE NoPlan
  ELSE IF op.kind = "claim" THEN
    \* A retry asserts the epoch the first attempt read (writer-epoch-fence RFC).
    IF ~ClaimRereads /\ op.base # adm THEN Mk(FALSE, TRUE, NoReq)
    ELSE IF adm >= MaxEp \/ (mine = adm /\ adm > 0) THEN NoPlan
    ELSE IF FixCas
         THEN Mk(TRUE, FALSE, CtlReplace(w, "casclaim", b,
                                         [ctl EXCEPT !.ver = @ + 1, !.ep[b] = adm + 1], adm + 1, 0))
         ELSE LET rec == Rec("claim", b, adm, op.id, 0, FALSE, <<>>, adm + 1, 0)
                  nbm == [E.bm EXCEPT ![b] = [bmb EXCEPT !.ep = adm + 1]]
              IN IF room THEN Mk(TRUE, FALSE, LogCreate(w, op.sent, <<NS(adm), n + 1>>,
                                                         Entry(rec, nbm, E.fl)))
                 ELSE NoPlan
  ELSE IF op.kind = "flush" THEN
    IF bmb.head > bmb.cov /\ room
    THEN LET rec == Rec("ckpt", b, 0, op.id, 0, FALSE, <<>>, 0, bmb.head)
             nbm == [E.bm EXCEPT ![b] = [bmb EXCEPT !.cov = bmb.head]]
         IN Mk(TRUE, FALSE, LogCreate(w, op.sent, <<NS(adm), n + 1>>, Entry(rec, nbm, E.fl)))
    ELSE NoPlan
  ELSE \* raise
    IF FixCas THEN
      IF BmW(E.bm) > ctl.fl
      THEN Mk(TRUE, FALSE, CtlReplace(w, "casraise", b,
                                      [ctl EXCEPT !.ver = @ + 1, !.fl = BmW(E.bm)], 0, BmW(E.bm)))
      ELSE NoPlan
    ELSE IF FixFloorLog /\ BmW(E.bm) > E.fl /\ room
    THEN LET rec == Rec("floor", b, 0, op.id, 0, FALSE, <<>>, 0, BmW(E.bm))
         IN Mk(TRUE, FALSE, LogCreate(w, op.sent, <<NS(adm), n + 1>>,
                                      Entry(rec, E.bm, BmW(E.bm))))
    ELSE NoPlan

KindOK(kind) ==
  CASE kind = "commit" -> nCommit < MaxCommits
    [] kind = "flush"  -> nFlush < MaxFlushes
    [] kind = "raise"  -> (FixFloorLog \/ FixCas) /\ nRaise < MaxRaises
    [] OTHER -> TRUE

Bump(kind) ==
  /\ nCommit' = IF kind = "commit" THEN nCommit + 1 ELSE nCommit
  /\ nFlush'  = IF kind = "flush"  THEN nFlush + 1 ELSE nFlush
  /\ nRaise'  = IF kind = "raise"  THEN nRaise + 1 ELSE nRaise

\* The receipt of a commit that is already in the history (RequestWindow).
Receipt(b, id) == [id |-> id, br |-> b, pos |-> 0, ep |-> 0, late |-> FALSE,
                   valid |-> FALSE, post |-> FALSE]
ghostButAcked == <<truth, gEpoch, closeAt, landInfo, ackedClaims, deleted, holeTry, holeAfter, displaced,
                   zombieLanded, refused, falseLost, pending>>
ghostButPending == <<truth, gEpoch, closeAt, landInfo, acked, ackedClaims, deleted, holeTry,
                     holeAfter, displaced, zombieLanded, refused, falseLost>>

\* A writer takes the operation op: a new one (Start), or a client's request sent again
\* (Resend).  `fresh` says which.
Begin(w, op, fresh) ==
  LET pl == Plan(w, op)  b == op.br
      seq == IF fresh THEN [wSeq EXCEPT ![w] = @ + 1] ELSE wSeq
  IN \/ /\ pl.fenced
        /\ wEp' = [wEp EXCEPT ![w][b] = 0]
        /\ wSeq' = seq
        \* A new request that is refused is answered, so its client does not send it again.  A
        \* request sent again and refused counts as one sending: its client may send it again
        \* only while sendings are left.
        /\ pending' = IF fresh THEN pending
                      ELSE {x \in pending : x.id # op.id}
                             \cup (IF op.sent < MaxResends THEN {[id |-> op.id, sent |-> op.sent]} ELSE {})
        /\ UNCHANGED <<storeV, ghostButPending, cntV, crV, fV, gcV, wSt, wOp, wReq,
                       wRep, wTry, wRetry>>
     \/ /\ pl.dup
        /\ acked' = acked \cup {Receipt(b, op.id)}
        /\ pending' = {x \in pending : x.id # op.id}
        /\ wSeq' = seq
        /\ UNCHANGED <<storeV, truth, gEpoch, closeAt, landInfo, ackedClaims, deleted, holeTry,
                       holeAfter, displaced, zombieLanded, refused, falseLost, cntV, crV, fV, gcV,
                       wSt, wEp, wOp, wReq, wRep, wTry, wRetry>>
     \/ /\ pl.can
        /\ net' = net \cup {pl.req}
        /\ wSt' = [wSt EXCEPT ![w] = "Waiting"]
        /\ wOp' = [wOp EXCEPT ![w] = op]
        /\ wReq' = [wReq EXCEPT ![w] = pl.req]
        /\ wTry' = [wTry EXCEPT ![w] = 1]
        /\ wRetry' = [wRetry EXCEPT ![w] = 0]
        /\ wSeq' = seq
        /\ pending' = {x \in pending : x.id # op.id}
        /\ IF fresh THEN Bump(op.kind) ELSE UNCHANGED cntV
        /\ UNCHANGED <<log, ctl, clk, landTick, ghostButPending, crV, fV, gcV, wEp, wRep>>

Start(w, kind, b) ==
  /\ wSt[w] = "Idle" /\ wSeq[w] < MaxSeq /\ KindOK(kind)
  /\ Begin(w, [kind |-> kind, br |-> b, id |-> <<w, wSeq[w] + 1>>, base |-> AdmEp(b), sent |-> 0], TRUE)

\* The client of a commit that got no answer sends it again, to any writer.
Resend(w, x) ==
  /\ wSt[w] = "Idle" /\ x \in pending
  /\ Begin(w, [kind |-> "commit", br |-> RB, id |-> x.id, base |-> 0, sent |-> x.sent + 1], FALSE)

\* The writer drops its operation.  Lose(w): with no answer to its client, which may send a
\* commit again (MaxResends).
Lose(w) == pending' = IF wOp[w].kind = "commit" /\ wOp[w].sent < MaxResends
                      THEN pending \cup {[id |-> wOp[w].id, sent |-> wOp[w].sent]}
                      ELSE pending
Abandon(w) ==
  /\ wSt' = [wSt EXCEPT ![w] = "Idle"]
  /\ wOp' = [wOp EXCEPT ![w] = NoOp]
  /\ wReq' = [wReq EXCEPT ![w] = NoReq]
  /\ wRep' = [wRep EXCEPT ![w] = NoRep]

\* A lost create: re-read the newest entry, re-admit, try again.
Retry(w) ==
  /\ wSt[w] = "Retry"
  /\ LET op == wOp[w]  pl == Plan(w, op) IN
     \/ /\ pl.fenced
        /\ wEp' = [wEp EXCEPT ![w][op.br] = 0]
        /\ Abandon(w)
        /\ UNCHANGED <<storeV, ghostV, cntV, crV, fV, gcV, wTry, wRetry, wSeq>>
     \/ /\ pl.dup
        /\ acked' = acked \cup {Receipt(op.br, op.id)}
        /\ Abandon(w)
        /\ UNCHANGED <<storeV, ghostButAcked, cntV, crV, fV, gcV, wEp, wTry, wRetry, wSeq>>
     \/ /\ pl.can /\ wTry[w] < MaxPuts
        /\ net' = net \cup {pl.req}
        /\ wSt' = [wSt EXCEPT ![w] = "Waiting"]
        /\ wReq' = [wReq EXCEPT ![w] = pl.req]
        /\ wTry' = [wTry EXCEPT ![w] = @ + 1]
        /\ wRetry' = [wRetry EXCEPT ![w] = 0]
        /\ UNCHANGED <<log, ctl, clk, landTick, ghostV, cntV, crV, fV, gcV, wEp, wOp, wRep, wSeq>>
     \/ /\ ~pl.fenced /\ ~pl.dup /\ (~pl.can \/ wTry[w] >= MaxPuts)
        /\ Abandon(w) /\ Lose(w)
        /\ UNCHANGED <<storeV, ghostButPending, cntV, crV, fV, gcV, wEp, wTry, wRetry, wSeq>>

\* The store processes one in-flight request, whenever it likes.
LandPut(req) ==
  LET k == req.name  p == k[2]  e == req.val  r == e.rec
      nw == NewestPos
      free == Lands(log, req)
      valid == free /\ p = nw + 1 /\ NameValid(k)
      late == r.kind = "commit" /\ r.ep < gEpoch[r.br]
      post == Probes /\ gEpoch[r.br] >= 1 /\ deleted
      \* `valid` (the create landed as the next entry) is kept for a claim always, for the rest
      \* only with Probes.
      rep == IF free THEN [st |-> "ok", late |-> late,
                           valid |-> ((Probes \/ r.kind = "claim") /\ valid), post |-> post]
             ELSE [NoRep EXCEPT !.st = "exists"]
      waiting == wSt[req.from] = "Waiting" /\ wReq[req.from] = req
  IN
  /\ net' = net \ {req}
  /\ log' = Apply(log, req)
  /\ landTick' = IF free /\ FixAge THEN (k :> clk) @@ landTick ELSE landTick
  /\ landInfo' = IF free THEN (k :> rep) @@ landInfo ELSE landInfo
  /\ truth' = IF valid /\ r.kind = "commit"
              THEN [truth EXCEPT ![r.br] = Append(@, r.id)] ELSE truth
  /\ gEpoch' = IF valid /\ r.kind = "claim"
               THEN [gEpoch EXCEPT ![r.br] = Max({@, r.new})] ELSE gEpoch
  /\ closeAt' = IF valid /\ r.kind = "claim" /\ FixNamespace
                THEN [closeAt EXCEPT ![r.ep] = p] ELSE closeAt
  \* A create below the newest entry (one at the newest entry is an ordinary lost race).
  /\ holeTry' = (Probes /\ (holeTry \/ p < nw \/ ~NameValid(k)))
  \* The same, arriving after a takeover and a collection.
  /\ holeAfter' = (Probes /\ (holeAfter \/ ((p < nw \/ ~NameValid(k)) /\ post)))
  \* A claim to a second epoch lands as the next entry while a writer holds the epoch before it.
  /\ displaced' = (Probes /\ (displaced \/ (valid /\ r.kind = "claim" /\ r.new >= 2
                                              /\ \E w \in Writers : wEp[w][r.br] = r.new - 1)))
  /\ zombieLanded' = (Probes /\ (zombieLanded \/ (free /\ ~valid)))
  /\ wSt' = IF waiting THEN [wSt EXCEPT ![req.from] = "Replied"] ELSE wSt
  /\ wRep' = IF waiting THEN [wRep EXCEPT ![req.from] = rep] ELSE wRep
  /\ UNCHANGED <<ctl, clk, acked, ackedClaims, deleted, refused, falseLost, pending, cntV, crV, fV, gcV,
                 wEp, wOp, wReq, wTry, wRetry, wSeq>>

\* EarlyExists: the store answers a re-sent create "already present" while an earlier copy of the
\* same create is still in flight and the name still reads absent.  The re-sent copy has no effect.
LandEarly(req) ==
  /\ EarlyExists /\ req.op = "create" /\ req.what.re > 0 /\ req.name \notin DOMAIN log
  /\ \E first \in net : first.what.re < req.what.re /\ [first EXCEPT !.what.re = req.what.re] = req
  /\ net' = net \ {req}
  /\ LET waiting == wSt[req.from] = "Waiting" /\ wReq[req.from] = req IN
     /\ wSt' = IF waiting THEN [wSt EXCEPT ![req.from] = "Replied"] ELSE wSt
     /\ wRep' = IF waiting THEN [wRep EXCEPT ![req.from] = [NoRep EXCEPT !.st = "exists"]] ELSE wRep
  /\ UNCHANGED <<log, ctl, clk, landTick, ghostV, cntV, crV, fV, gcV, wEp, wOp, wReq, wTry, wRetry, wSeq>>

LandCas(req) ==
  LET match == Lands(CtlObj, req)
      claim == req.what.t = "casclaim"
      rep == [st |-> IF match THEN "ok" ELSE "stale", late |-> FALSE,
              valid |-> match, post |-> FALSE]
      waiting == wSt[req.from] = "Waiting" /\ wReq[req.from] = req
  IN
  /\ net' = net \ {req}
  /\ ctl' = Apply(CtlObj, req)[CtlName]
  /\ gEpoch' = IF match /\ claim THEN [gEpoch EXCEPT ![req.what.br] = req.what.ep] ELSE gEpoch
  /\ wSt' = IF waiting THEN [wSt EXCEPT ![req.from] = "Replied"] ELSE wSt
  /\ wRep' = IF waiting THEN [wRep EXCEPT ![req.from] = rep] ELSE wRep
  /\ UNCHANGED <<log, clk, landTick, truth, closeAt, landInfo, acked, ackedClaims, deleted,
                 holeTry, holeAfter, displaced, zombieLanded, refused, falseLost, pending, cntV, crV, fV, gcV,
                 wEp, wOp, wReq, wTry, wRetry, wSeq>>

Land(req) == /\ req \in net
             /\ IF req.op = "create" THEN LandPut(req) ELSE LandCas(req)

\* The checks a writer makes after its create landed and before it acknowledges.
AckOK(req) ==
  LET E == NewestE  p == req.name[2]  r == req.val.rec IN
  IF req.op # "create" THEN TRUE
  ELSE IF FixAge /\ clk - req.what.bt < AgeD THEN TRUE   \* fast path: no extra request
  ELSE /\ (~FixAge \/ p >= BmW(E.bm))
       /\ (~FixAge \/ r.kind # "commit" \/ E.bm[r.br].ep <= r.ep)
       /\ (~FixAge \/ r.kind # "claim" \/ E.bm[r.br].ep <= r.new)
       \* The collector removes the positions strictly below the floor, so the floor itself stays.
       /\ (~FixFloorLog \/ (r.kind = "claim" /\ ~FloorCheckClaims) \/ p >= E.fl)
       /\ (~FixCas \/ (p >= ctl.fl /\ (r.kind # "commit" \/ r.ep >= ctl.ep[r.br])))
       /\ (~AckRecheckEpoch \/
             /\ (r.kind # "commit" \/ E.bm[r.br].ep <= r.ep)
             /\ (r.kind # "claim" \/ E.bm[r.br].ep <= r.new))

\* "Replied": the answer of the store arrived.  "Known": the writer read its position back and
\* decided; that decision is not an answer that can be lost again (Timeout).
HandleReply(w) ==
  /\ wSt[w] \in {"Replied", "Known"}
  /\ LET rep == wRep[w]  req == wReq[w]  r == req.val.rec  op == wOp[w] IN
     IF rep.st = "exists" /\ req.op = "create" /\ req.what.re > 0 /\ SecondPutReadsBack THEN
        \* a second put answered "already present": the first may be what is there.  Read it.
        /\ wSt' = [wSt EXCEPT ![w] = "Unknown"]
        /\ wRep' = [wRep EXCEPT ![w] = NoRep]
        /\ UNCHANGED <<storeV, ghostV, cntV, crV, fV, gcV, wEp, wOp, wReq, wTry,
                       wRetry, wSeq>>
     ELSE IF rep.st # "ok" THEN
        \* lost create (or stale CAS): re-prepare, bounded.
        \* Ghost: falseLost records a writer that concludes "another writer won" for a commit
        \* that is already in the landed history.
        /\ wSt' = [wSt EXCEPT ![w] = "Retry"]
        /\ wRep' = [wRep EXCEPT ![w] = NoRep]
        /\ falseLost' = (falseLost \/ (op.kind = "commit"
                                        /\ \E i \in 1..Len(truth[op.br]) : truth[op.br][i] = op.id))
        /\ UNCHANGED <<storeV, truth, gEpoch, closeAt, landInfo, acked, ackedClaims,
                       deleted, holeTry, holeAfter, displaced, zombieLanded, refused, pending, cntV, crV, fV, gcV,
                       wEp, wOp, wReq, wTry, wRetry, wSeq>>
     ELSE IF AckOK(req) THEN
        /\ acked' = IF op.kind = "commit"
                    THEN acked \cup {[id |-> r.id, br |-> r.br,
                                      pos |-> IF Probes THEN req.name[2] ELSE 0,
                                      ep |-> IF Probes THEN r.ep ELSE 0, late |-> rep.late,
                                      valid |-> rep.valid, post |-> rep.post]}
                    ELSE acked
        /\ ackedClaims' = IF op.kind = "claim"
                          THEN ackedClaims \cup {[br |-> op.br, new |->
                                  IF req.op = "create" THEN r.new ELSE req.what.ep, w |-> w,
                                  base |-> op.base, valid |-> rep.valid]}
                          ELSE ackedClaims
        /\ wEp' = IF op.kind = "claim"
                  THEN [wEp EXCEPT ![w][op.br] = IF req.op = "create" THEN r.new ELSE req.what.ep]
                  ELSE wEp
        /\ Abandon(w)
        /\ UNCHANGED <<log, ctl, net, clk, landTick, truth, gEpoch, closeAt, landInfo, deleted,
                       holeTry, holeAfter, displaced, zombieLanded, refused, falseLost, pending, cntV, crV, fV, gcV,
                       wTry, wRetry, wSeq>>
     ELSE
        \* Refused: the writer does not acknowledge, and its client does not send the request again.
        \* Only the rejected variants refuse (floor, CAS, age).  Whether their refusal is sound is
        \* not examined: the floor variant also refuses a commit that landed in order below a floor
        \* published later.
        /\ refused' = IF Probes THEN refused + 1 ELSE 0
        /\ Abandon(w)
        /\ UNCHANGED <<storeV, truth, gEpoch, closeAt, landInfo, acked, ackedClaims,
                       deleted, holeTry, holeAfter, displaced, zombieLanded, falseLost, pending, cntV, crV, fV, gcV,
                       wEp, wTry, wRetry, wSeq>>

\* Lost acknowledgement / client timeout: the writer stops waiting.
Timeout(w) ==
  /\ LossyAck
  /\ wSt[w] \in {"Waiting", "Replied"} /\ wReq[w].op = "create"
  /\ wSt' = [wSt EXCEPT ![w] = "Unknown"]
  /\ wRep' = [wRep EXCEPT ![w] = NoRep]
  /\ UNCHANGED <<storeV, ghostV, cntV, crV, fV, gcV, wEp, wOp, wReq, wTry,
                 wRetry, wSeq>>

\* Read the entry at the position back (RFC failure posture).
\*  - what is there is mine (the entry, or under "digest" its tombstone): take the answer the
\*    create got;
\*  - something else is there: a conflict, prepare again;
\*  - nothing is there: send the same create again, a bounded number of times.
ReadBack(w) ==
  /\ wSt[w] = "Unknown"
  /\ LET req == wReq[w]  k == req.name
         there == k \in DOMAIN log
         mine == there /\ (log[k] = req.val
                           \/ (TombDigest /\ IsTomb(log[k]) /\ log[k].rec.id = req.val.rec.id))
     IN
     IF mine THEN
        /\ wSt' = [wSt EXCEPT ![w] = "Known"]
        /\ wRep' = [wRep EXCEPT ![w] = landInfo[k]]
        /\ UNCHANGED <<storeV, ghostV, cntV, crV, fV, gcV, wEp, wOp, wReq, wTry,
                       wRetry, wSeq>>
     ELSE IF there THEN
        /\ wSt' = [wSt EXCEPT ![w] = "Known"]
        /\ wRep' = [wRep EXCEPT ![w] = [NoRep EXCEPT !.st = "conflict"]]
        /\ UNCHANGED <<storeV, ghostV, cntV, crV, fV, gcV, wEp, wOp, wReq, wTry,
                       wRetry, wSeq>>
     ELSE IF wRetry[w] < MaxRetries THEN
        /\ LET again == [req EXCEPT !.what.re = wRetry[w] + 1] IN
           /\ net' = net \cup {again}
           /\ wReq' = [wReq EXCEPT ![w] = again]
        /\ wSt' = [wSt EXCEPT ![w] = "Waiting"]
        /\ wRetry' = [wRetry EXCEPT ![w] = @ + 1]
        /\ UNCHANGED <<log, ctl, clk, landTick, ghostV, cntV, crV, fV, gcV, wEp, wOp, wRep,
                       wTry, wSeq>>
     ELSE
        /\ Abandon(w) /\ Lose(w)
        /\ UNCHANGED <<storeV, ghostButPending, cntV, crV, fV, gcV, wEp, wTry, wRetry, wSeq>>

Crash(w) ==
  /\ LossyAck
  /\ wSt[w] \in {"Waiting", "Replied", "Known", "Unknown", "Retry"}
  /\ wEp' = [wEp EXCEPT ![w] = [b \in Branches |-> 0]]
  /\ Abandon(w) /\ Lose(w)
  /\ UNCHANGED <<storeV, ghostButPending, cntV, crV, fV, gcV, wTry, wRetry, wSeq>>

\* ------------------------------------------------------------ GC
DelSet(B) == {k \in ValidNames : k[2] < B /\ ~IsTomb(log[k])
                   /\ (~FixAge \/ clk - landTick[k] >= AgeD)}
\* The collector's request for the entry at k: an overwrite by its tombstone if the entry is
\* still the one it read (FixTombstone), else a delete.
GcReq(g, k) ==
  LET what == [NoWhat EXCEPT !.t = "gc"] IN
  IF FixTombstone THEN ReplaceReq(g, what, k, log[k], TombOf(log[k]))
                  ELSE DeleteReq(g, what, k)
\* Requests for distinct names land in any order to the same store.
RECURSIVE ApplyEach(_, _)
ApplyEach(s, R) == IF R = {} THEN s
                   ELSE LET r == CHOOSE x \in R : TRUE IN ApplyEach(Apply(s, r), R \ {r})
ApplyDel(g, D) == ApplyEach(log, {GcReq(g, k) : k \in D})

GcAtomic(g) ==
  /\ GcAtomicOn /\ gcSt[g] = "idle" /\ gcRuns[g] < MaxGcRuns
  /\ DelSet(GcBoundNow) # {}
  /\ log' = ApplyDel(g, DelSet(GcBoundNow))
  /\ deleted' = Probes
  /\ gcRuns' = [gcRuns EXCEPT ![g] = @ + 1]
  /\ UNCHANGED <<ctl, net, clk, landTick, truth, gEpoch, closeAt, landInfo, acked, ackedClaims,
                 holeTry, holeAfter, displaced, zombieLanded, falseLost, refused, pending, cntV, wV, crV, fV, gcSt, gcBound>>

GcRead(g) ==
  /\ GcStaleOn /\ gcSt[g] = "idle" /\ gcRuns[g] < MaxGcRuns
  /\ gcSt' = [gcSt EXCEPT ![g] = "hold"]
  /\ gcBound' = [gcBound EXCEPT ![g] = GcBoundNow]
  /\ gcRuns' = [gcRuns EXCEPT ![g] = @ + 1]
  /\ UNCHANGED <<storeV, ghostV, cntV, wV, crV, fV>>

GcDelOne(g, k) ==
  /\ gcSt[g] = "hold"
  /\ k \in DelSet(gcBound[g])
  /\ log' = ApplyDel(g, {k})
  /\ deleted' = Probes
  /\ UNCHANGED <<ctl, net, clk, landTick, truth, gEpoch, closeAt, landInfo, acked, ackedClaims,
                 holeTry, holeAfter, displaced, zombieLanded, falseLost, refused, pending, cntV, wV, crV, fV, gcV>>

GcDone(g) ==
  /\ gcSt[g] = "hold"
  /\ gcSt' = [gcSt EXCEPT ![g] = "idle"]
  /\ UNCHANGED <<storeV, ghostV, cntV, wV, crV, fV, gcBound, gcRuns>>

\* ------------------------------------------------------------ clock (fix 6 only)
Tick ==
  /\ FixAge /\ clk < MaxTick
  /\ clk' = clk + 1
  /\ UNCHANGED <<log, ctl, net, landTick, ghostV, cntV, wV, crV, fV, gcV>>

\* ------------------------------------------------------------ cold reader
\* The reader gets the newest entry and keeps its map.  When that entry is the branch's head
\* commit the reader has already read it: it takes the commit (or, at a snapshot, the whole
\* history) from the copy it holds and never gets that name again ("one get for each entry not
\* already read").
CrStart(r) ==
  /\ crSt[r] = "idle" /\ crNum[r] < MaxColdReads
  /\ LET e == NewestE  m == e.bm[RB]
         isHead == NewestPos = m.head
         whole == isHead /\ m.head = m.snap      \* the newest entry is the snapshot (or genesis)
     IN
     /\ crM' = [crM EXCEPT ![r] = m]
     /\ crCur' = [crCur EXCEPT ![r] = IF isHead /\ ~whole THEN e.rec.prev ELSE m.head]
     /\ crAcc' = [crAcc EXCEPT ![r] = IF whole THEN e.rec.hist
                                      ELSE IF isHead THEN <<e.rec.id>> ELSE <<>>]
     /\ crMin' = [crMin EXCEPT ![r] = NewestPos]
     /\ crLen' = [crLen EXCEPT ![r] = Len(truth[RB])]
     /\ crNum' = [crNum EXCEPT ![r] = @ + 1]
     /\ IF whole /\ ~ReaderValidate
        THEN /\ returned' = returned \cup {<<Len(truth[RB]), e.rec.hist>>}
             /\ UNCHANGED crSt
        ELSE /\ crSt' = [crSt EXCEPT ![r] = IF whole THEN "validate" ELSE "chase"]
             /\ UNCHANGED returned
  /\ UNCHANGED <<storeV, ghostV, cntV, wV, fV, gcV>>

CrFail(r) ==
  /\ crSt' = [crSt EXCEPT ![r] = "idle"]
  /\ UNCHANGED <<storeV, ghostV, cntV, wV, fV, gcV, crM, crCur, crAcc, crMin,
                 crLen, crNum, returned>>

CrReturn(r, fold) ==
  /\ returned' = returned \cup {<<crLen[r], fold>>}
  /\ crSt' = [crSt EXCEPT ![r] = "idle"]
  /\ UNCHANGED <<storeV, ghostV, cntV, wV, fV, gcV, crM, crCur, crAcc, crMin,
                 crLen, crNum>>

CrStep(r) ==
  /\ crSt[r] = "chase"
  /\ LET cur == crCur[r]  m == crM[r] IN
     IF cur = 0 \/ cur < m.snap \/ ~PresentAt(cur) THEN CrFail(r)
     ELSE LET e == EntryAt(cur) IN
       IF cur = m.snap THEN
          IF e.rec.kind = "genesis"
             \/ (e.rec.kind = "commit" /\ e.rec.br = RB /\ e.rec.snap)
          THEN IF ReaderValidate
               THEN /\ crSt' = [crSt EXCEPT ![r] = "validate"]
                    /\ crAcc' = [crAcc EXCEPT ![r] = e.rec.hist \o crAcc[r]]
                    /\ crMin' = [crMin EXCEPT ![r] = Min({@, cur})]
                    /\ UNCHANGED <<storeV, ghostV, cntV, wV, fV, gcV, crM, crCur,
                                   crLen, crNum, returned>>
               ELSE CrReturn(r, e.rec.hist \o crAcc[r])
          ELSE CrFail(r)
       ELSE IF e.rec.kind = "commit" /\ e.rec.br = RB THEN
          /\ crAcc' = [crAcc EXCEPT ![r] = <<e.rec.id>> \o @]
          /\ crCur' = [crCur EXCEPT ![r] = e.rec.prev]
          /\ crMin' = [crMin EXCEPT ![r] = Min({@, cur})]
          /\ UNCHANGED <<storeV, ghostV, cntV, wV, fV, gcV, crSt, crM, crLen,
                         crNum, returned>>
       ELSE CrFail(r)

CrValidate(r) ==
  /\ crSt[r] = "validate"
  /\ IF crMin[r] >= BmW(NewestE.bm) THEN CrReturn(r, crAcc[r]) ELSE CrFail(r)

\* ------------------------------------------------------------ refreshing reader
FrList(f) ==
  /\ fSt[f] = "idle" /\ fNum[f] < MaxRefreshes
  /\ LET names == {k[2] : k \in {x \in ValidNames : x[2] > fS[f]}}
         need == {a.id : a \in {x \in acked : x.br = RB}}
         held == \A id \in need : \E i \in 1..Len(fHist[f]) : fHist[f][i] = id IN
     /\ fNum' = [fNum EXCEPT ![f] = @ + 1]
     /\ IF names = {}
        \* Nothing is newer: the refresh completes with what the reader holds.
        THEN /\ fEnd' = [fEnd EXCEPT ![f] = IF ~held THEN "stale"
                                            ELSE IF @ = "none" /\ need # {} THEN "fresh" ELSE @]
             /\ UNCHANGED <<fSt, fList, kS, kHist, kMEp, kMHd, kReg, kFirst, kNeed>>
        ELSE IF RefreshDense /\ names # (fS[f] + 1)..Max(names)
        THEN UNCHANGED <<fSt, fList, kS, kHist, kMEp, kMHd, kReg, kFirst, kNeed, fEnd>>
        ELSE /\ fSt' = [fSt EXCEPT ![f] = "apply"]
             /\ fList' = [fList EXCEPT ![f] = names]
             /\ kS' = [kS EXCEPT ![f] = fS[f]]
             /\ kHist' = [kHist EXCEPT ![f] = fHist[f]]
             /\ kMEp' = [kMEp EXCEPT ![f] = fMEp[f]]
             /\ kMHd' = [kMHd EXCEPT ![f] = fMHd[f]]
             /\ kReg' = [kReg EXCEPT ![f] = fReg[f]]
             /\ kFirst' = [kFirst EXCEPT ![f] = 0]
             \* Ghost: the commits acknowledged when the refresh began.
             /\ kNeed' = [kNeed EXCEPT ![f] = need]
             /\ UNCHANGED fEnd
  /\ UNCHANGED <<storeV, ghostV, cntV, wV, crV, gcV, fS, fHist, fMEp, fMHd, fReg>>

FrReset(f) ==
  /\ fSt' = [fSt EXCEPT ![f] = "idle"]
  /\ fList' = [fList EXCEPT ![f] = {}]

FrApply(f) ==
  /\ fSt[f] = "apply" /\ fList[f] # {}
  /\ LET p == Min(fList[f]) IN
     IF ~PresentAt(p) THEN
        /\ FrReset(f)
        /\ UNCHANGED <<storeV, ghostV, cntV, wV, crV, gcV, fNum, fS, fHist, fMEp,
                       fMHd, fReg, kS, kHist, kMEp, kMHd, kReg, kFirst, kNeed, fEnd>>
     ELSE LET e == EntryAt(p)  r == e.rec
              nH == IF r.kind = "commit" /\ r.br = RB
                    THEN Append(kHist[f], r.id) ELSE kHist[f]
              nReg == kReg[f] \/ e.bm[RB].ep < kMEp[f] \/ e.bm[RB].head < kMHd[f]
          IN /\ kS' = [kS EXCEPT ![f] = p]
             /\ kHist' = [kHist EXCEPT ![f] = nH]
             /\ kMEp' = [kMEp EXCEPT ![f] = e.bm[RB].ep]
             /\ kMHd' = [kMHd EXCEPT ![f] = e.bm[RB].head]
             /\ kReg' = [kReg EXCEPT ![f] = nReg]
             /\ kFirst' = [kFirst EXCEPT ![f] = IF @ = 0 THEN p ELSE @]
             /\ fList' = [fList EXCEPT ![f] = @ \ {p}]
             /\ IF ReaderValidate
                THEN UNCHANGED <<fS, fHist, fMEp, fMHd, fReg>>
                ELSE /\ fS' = [fS EXCEPT ![f] = p]
                     /\ fHist' = [fHist EXCEPT ![f] = nH]
                     /\ fMEp' = [fMEp EXCEPT ![f] = e.bm[RB].ep]
                     /\ fMHd' = [fMHd EXCEPT ![f] = e.bm[RB].head]
                     /\ fReg' = [fReg EXCEPT ![f] = nReg]
             /\ UNCHANGED <<storeV, ghostV, cntV, wV, crV, gcV, fSt, fNum, kNeed, fEnd>>

FrFinish(f) ==
  /\ fSt[f] = "apply" /\ fList[f] = {}
  /\ fSt' = [fSt EXCEPT ![f] = "idle"]
  /\ IF ReaderValidate /\ kFirst[f] # 0 /\ kFirst[f] >= BmW(NewestE.bm)
     THEN /\ fS' = [fS EXCEPT ![f] = kS[f]]
          /\ fHist' = [fHist EXCEPT ![f] = kHist[f]]
          /\ fMEp' = [fMEp EXCEPT ![f] = kMEp[f]]
          /\ fMHd' = [fMHd EXCEPT ![f] = kMHd[f]]
          /\ fReg' = [fReg EXCEPT ![f] = kReg[f]]
     ELSE UNCHANGED <<fS, fHist, fMEp, fMHd, fReg>>
  \* Ghost: "stale" once a refresh completed without a commit acknowledged before it began;
  \* "fresh" once one completed that had such commits to hold and held them all.
  /\ LET held == \A id \in kNeed[f] : \E i \in 1..Len(fHist'[f]) : fHist'[f][i] = id IN
     fEnd' = [fEnd EXCEPT ![f] = IF ~held THEN "stale"
                                 ELSE IF @ = "none" /\ kNeed[f] # {} THEN "fresh" ELSE @]
  /\ UNCHANGED <<storeV, ghostV, cntV, wV, crV, gcV, fList, fNum,
                 kS, kHist, kMEp, kMHd, kReg, kFirst, kNeed>>

\* ------------------------------------------------------------ Next
Next ==
  \/ \E w \in Writers :
       \/ \E kind \in {"commit", "claim", "flush", "raise"}, b \in Branches :
            Start(w, kind, b)
       \/ Retry(w) \/ HandleReply(w) \/ Timeout(w) \/ ReadBack(w) \/ Crash(w)
       \/ \E x \in pending : Resend(w, x)
  \/ \E req \in net : Land(req) \/ LandEarly(req)
  \/ Tick
  \/ \E r \in ColdReaders : CrStart(r) \/ CrStep(r) \/ CrValidate(r)
  \/ \E f \in Refreshers : FrList(f) \/ FrApply(f) \/ FrFinish(f)
  \/ \E g \in Gcs : GcAtomic(g) \/ GcRead(g) \/ GcDone(g)
                     \/ \E k \in DOMAIN log : GcDelOne(g, k)

Spec == Init /\ [][Next]_vars

Perms == Permutations(Writers)

\* The state without the requests that can no longer do anything.  A request is inert when its
\* sender does not wait for it and landing it would only remove it from `net`: a create at a name
\* that exists, when no name is ever free again (FixTombstone: the collector overwrites an entry
\* and never deletes its name), or a replacement of `ctl` that expects a value `ctl` has left
\* (its version only grows).  Two states that differ only in inert requests have the same
\* futures (landing one changes nothing but `net`; a writer that sends it again adds it again),
\* so the checker may treat them as one: `VIEW View` in a configuration.  Every property of the
\* model reads the state, not `net`, except the bound on the size of `net` in TypeOK, which holds
\* for the reason it states.  Not with Probes: landing a create below the newest entry sets a
\* probe.  Not together with `SYMMETRY`: everystate and TLC count different numbers of distinct
\* states then (README.md), so `check.py` refuses the pair.
Waited(r) == wSt[r.from] = "Waiting" /\ wReq[r.from] = r
Inert(r) ==
  /\ ~Probes /\ ~Waited(r)
  /\ IF r.op = "create" THEN FixTombstone /\ r.name \in DOMAIN log
     ELSE r.op = "replace" /\ r.old # ctl
LiveNet == {r \in net : ~Inert(r)}
View == <<log, ctl, LiveNet, clk, landTick, ghostV, cntV, wV, crV, fV, gcV>>

\* ------------------------------------------------------------ properties
\* contract: none.  The variables' ranges: a check of the model, not a promise.
TypeOK ==
  /\ DOMAIN log \subseteq (Epochs \X (1..MaxPos))
  /\ \A k \in DOMAIN log : log[k].rec.kind \in
        {"genesis", "commit", "claim", "ckpt", "floor", "tomb"}
  /\ \A b \in Branches : gEpoch[b] \in Epochs /\ ctl.ep[b] \in Epochs
  /\ \A w \in Writers : wSt[w] \in {"Idle", "Waiting", "Replied", "Known", "Unknown", "Retry"}
  /\ \A w \in Writers : \A b \in Branches : wEp[w][b] \in Epochs
  /\ \A x \in net : x.what.t \in {"put", "casclaim", "casraise"}
  /\ \A x \in pending : x.id \in (Writers \X (1..MaxSeq)) /\ x.sent < MaxResends
  \* a client sends each of its requests at most MaxResends + 1 times; the writer that takes one
  \* sending sends at most MaxPuts creates for it, each at most MaxRetries + 1 times
  /\ Cardinality(net) <= Cardinality(Writers) * MaxSeq * (MaxResends + 1) * MaxPuts
                          * (MaxRetries + 1)

\* contract: none.  Model self-check: the store always folds.
StoreFoldWellFormed == \A b \in Branches : StoreFold(b).ok
\* contract: none.  Model self-check: the fold of the store is the landed history.
StoreFoldIsTruth == \A b \in Branches : StoreFold(b).f = truth[b]

\* contract: E4.  An acknowledged commit is stored for good and every later read sees it: it is
\* in the fold a cold reader would compute from the current store.  (A commit below a retained
\* snapshot counts as contained: the snapshot record carries the whole history.)  A receipt
\* returned for a request sent again (RequestWindow) is an acknowledgement like any other.
NoLostAck ==
  \A a \in acked :
    LET f == StoreFold(a.br) IN
      f.ok /\ \E i \in 1..Len(f.f) : f.f[i] = a.id

\* contract: E1, read:2.  A cold reader's returned fold is exactly the landed history as it was
\* when the reader got the newest entry: one commit, and every commit that had landed (so every
\* acknowledged one) before the read began.
ColdFoldExact ==
  \A x \in returned : x[1] <= Len(truth[RB]) /\ x[2] = SubSeq(truth[RB], 1, x[1])
\* contract: E1, read:2.  Folds computed later (by newest entry) extend folds computed earlier.
ColdMonotone ==
  \A x, y \in returned : x[1] <= y[1] => IsPrefix(x[2], y[2])
\* contract: E1, read:2.  A refreshing reader's incremental state is a prefix of the landed
\* history, hence of any later cold fold.
RefreshPrefix == \A f \in Refreshers : IsPrefix(fHist[f], truth[RB])
\* contract: E1, read:2.  A refreshing reader never applies an entry whose map is older than the
\* map it already holds (epoch or head going backward).
RefreshNoRegress == \A f \in Refreshers : ~fReg[f]
\* contract: read:2.  A refresh that completes holds every commit acknowledged before it began,
\* by identity, also when it found nothing newer.  A refresh that stops (at a tombstone, at a
\* gap) does not complete, and what the reader does then is not modelled.
RefreshFresh == \A f \in Refreshers : fEnd[f] # "stale"

\* contract: E4, Boundary, Processes (G2).  No acknowledged commit landed after a claim to a
\* higher epoch had landed (the writer was fenced when its create landed).
FencedNoAck == \A a \in acked : ~a.late

\* contract: Boundary, Processes (G2).  At most one writer is told it holds a given epoch.
UniqueEpochOwner ==
  \A x, y \in ackedClaims : (x.br = y.br /\ x.new = y.new) => x.w = y.w

\* contract: Boundary, Processes (G2).  An acknowledged claim took effect: its own create landed
\* as the next entry, so it is the claim that raised the epoch to its number.  A later claim
\* may since have displaced it.  (A claim that landed where no
\* reader or writer looks, and was acknowledged, fences nothing, also when another writer's
\* claim has raised the epoch to the same number.)
AckedClaimFences == \A x \in ackedClaims : x.valid

\* contract: Boundary, Processes (G2).  A claim takes the epoch after the one its first attempt
\* read: a retry never turns a lost race into a takeover of the winner.  It can fail only
\* where a second epoch can be claimed (MaxEp >= 2).
ClaimFromFirstRead == \A x \in ackedClaims : x.new = x.base + 1

\* contract: E2, E4 (G7).  A request identity is in the landed history at most once.  Without
\* MaxResends the only repeats are a writer's own: it prepares one operation again after a
\* conflict.  With MaxResends a client sends its request again, to any writer, after its
\* writer crashed or gave up without an answer (a request its writer refused is not sent
\* again).  Then it holds only if a writer finds every applied request (RequestWindow =
\* "history"), and fails with the lookup the RFC's cold read supports ("uncovered"): the model
\* shows what the lookup must cover, not that G7 is closed.
AppliedOnce ==
  \A b \in Branches : \A i, j \in 1..Len(truth[b]) : truth[b][i] = truth[b][j] => i = j

\* contract: E4.  A writer never concludes "another writer won" for a commit of its own that
\* landed.  This is the step before a duplicate.  Not checked with MaxResends: there another
\* writer may have landed the same request, the conclusion is then true, and the window settles
\* the retry (RequestWindow).
NoFalseConflict == ~falseLost

\* contract: none.  Probes: each is expected to be violated, which shows its state is reachable.
\* A takeover; a second one whose claim lands while a writer holds the first epoch; a
\* collection; a create below the newest entry; a create that landed
\* where it is not the next entry; a refused acknowledgement; a create below the newest entry that
\* arrives after a takeover and a collection; a commit that landed as the next entry after a
\* takeover and a collection, and was acknowledged.
SanityNoTakeover      == \A b \in Branches : gEpoch[b] < 1
SanityNoSecondEpoch   == ~displaced
SanityNoDelete        == ~deleted
SanityNoHoleAttempt   == ~holeTry
SanityNoZombieLanded  == ~zombieLanded
SanityNoRefusedAck    == refused = 0
SanityNoHoleAfterTakeoverGc == ~holeAfter
SanityNoAckAfterTakeoverAndGc == \A a \in acked : ~(a.post /\ a.valid)
\* contract: none.  Probes, each expected to be violated: the reader paths that a passing
\* configuration under FixTombstone relies on.  Without them a pass could mean only that the
\* reader never got anywhere.  A cold reader returned two folds, the later one longer; a cold
\* reader is about to read a tombstone; a refreshing reader holds two
\* commits after a refresh that completed with acknowledged commits to hold; a refreshing
\* reader is about to apply a tombstone.
AtTomb(p) == \E k \in DOMAIN log : k[2] = p /\ IsTomb(log[k])
SanityNoColdReturn == ~\E x, y \in returned : x[2] # <<>> /\ Len(x[2]) < Len(y[2])
SanityNoColdAtTomb == \A r \in ColdReaders : ~(crSt[r] = "chase" /\ AtTomb(crCur[r]))
SanityNoRefreshApplied == \A f \in Refreshers : ~(fEnd[f] = "fresh" /\ Len(fHist[f]) >= 2)
SanityNoRefreshAtTomb == \A f \in Refreshers : ~(fSt[f] = "apply" /\ fList[f] # {} /\ AtTomb(Min(fList[f])))
\* contract: none.  A probe, expected to be violated: with lost replies, a writer that got no
\* answer for a commit is about to read its position back and the tombstone of that commit is
\* there, after a takeover.  It
\* reads no probe variable, so it runs with the VIEW.
SanityNoReadBackAtTombAfterTakeover ==
  ~(gEpoch[RB] >= 1 /\ \E w \in Writers : /\ wSt[w] = "Unknown" /\ wOp[w].kind = "commit"
                                            /\ wReq[w].name \in DOMAIN log
                                            /\ IsTomb(log[wReq[w].name])
                                            /\ log[wReq[w].name].rec.id = wOp[w].id)

\* ----- Compact view used by TLC when printing counterexamples (ALIAS in the cfg).
EStr(e) == <<e.rec.kind, e.rec.id, e.rec.ep, e.rec.prev, e.rec.new, e.rec.upto,
             e.rec.snap, e.bm[RB].head, e.bm[RB].snap, e.bm[RB].cov, e.bm[RB].ep, e.fl>>
TraceView ==
  [ log |-> [k \in DOMAIN log |-> EStr(log[k])],
    net |-> {<<r.from, r.what.t, r.name, IF r.op = "create" THEN EStr(r.val) ELSE r.val,
               r.what.ep, r.what.fl>> : r \in net},
    ctl |-> ctl, clk |-> clk,
    writer |-> [w \in Writers |-> <<wSt[w], wEp[w][RB], wOp[w].kind, wOp[w].id>>],
    acked |-> {<<a.id, a.pos, a.ep, a.late, a.valid>> : a \in acked},
    ackedClaims |-> ackedClaims,
    gEpoch |-> gEpoch, truth |-> truth, deleted |-> deleted, refused |-> refused,
    returned |-> returned, cold |-> <<crSt, crCur, crAcc>>,
    refresh |-> <<fSt, fS, fHist, fReg>>, gc |-> <<gcSt, gcBound>> ]

=======================================================================

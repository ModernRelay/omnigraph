"""The event mapping of WriterFence: a recording of the code -> observations of WriterFenceTrace.

The driver (verification/tla/trace.py) calls `observations(lines)` with the parsed lines of one
recording and checks what it returns with `everystate conform`.

A recording line is one of (crates/omnigraph-dst/tests/integration/writer_fence_trace.rs):

  {"write": {"method", "key", "applied", "body"}}   a write the bucket answered
  {"note": {"event", "who", ...}}                   a step of a process
  {"rows": {"version", "epoch", "admission", "native"}}
                                                    the writer row of a `__manifest` version, as stored

This file is the one place that says what an event of the code is in the model:

  object                      observation (a variable of WriterFenceTrace after the step)
  --------------------------  -----------------------------------------------------------
  __cluster/lock.json         oLock   {holder: <<p, 0>>, ver: n}    n counts the writes that applied
  __cluster/state.json        oLedger {gen, by}                      when its admission stamp changed
  __manifest/_versions/<n>    oHead   {ver, ep, ad, w}               ep and ad: the rows read at that version
  each of those writes        oOp     how the request was conditioned (METHODS), and
                              oWrites how many requests took effect so far
  a publish that landed       oPubs   how many publishes of each process landed
  a request held in flight    oFlight how many requests of each process are sent and not landed
  lease_held, bound, claim_end, sender_stopped_waiting, crash
                              adm and pc, pc, held and pc, late, alive and crashes

A process that begins a call is alive. Two refusals of a claim stop its process in the model,
as they end the startup of a serving process, and are observed as `alive` false: a claim whose
answer is lost (`sender_stopped_waiting` during a claim; the claim ends `in_doubt`), and a
claim that lost its version and whose next load read another epoch than its first (`claim_end`
with the refusal `fenced_read`). The recorder stops driving such a process. A claim refused
because the manifest records a later admission (`superseded`) leaves its process bound.

A claim whose create the store holds back while it waits (`claim_paused` to `claim_resumed`)
has a request in flight, and other processes' calls run in between; the paused create reaches
the bucket after the resume, applied or refused, and the claim's later writes are its retry.

Every observation names the whole store (oLock, oLedger, oHead, oOp, oWrites, oPubs, oFlight),
also one whose event wrote nothing. So the unrecorded steps between two observations cannot hold
a write the bucket did not answer, nor a request the code did not send: a call that reports
success is explained by the write the bucket logged, or it is rejected. A publish call names the
landed publishes of its process when it ends: one more than before it when it reports success,
as many as before it when it reports a failure (the model has no publish that lands and tells
its waiting sender otherwise). A request in flight is the model's own sender's: the process
that stopped waiting has one, and no other process has any.

Every applied write of a modelled object is an observation, also one the model has no step for:
a write of a `__manifest` version that exists, or a ledger write that keeps the generation and
changes the stamp's lock id. Those count as an effect with the store as it was, which no run of
the model has, so they are rejected.

A write the store answered and did not apply changes no state, so it is not an observation: it is
one of the unrecorded steps. The model has no ledger write but the stamp, no lock write but the
create and the takeover, no `__manifest` version but a claim and a publish: an event outside that
raises `Unmodelled`, which the driver reports as a finding, and never skips. Two facts of one
recording that disagree (a process that reports another lock id than the one it wrote, a held
request that arrives under another key than the one its sender stopped waiting for) raise
`Contradiction`, which the driver reports as rejected: no run of the model has both.

Numbers are relative to the recording's start, because the model starts at its own Init: a ledger
generation g is `g - G0` and a `__manifest` version v is `v - V0 + 1`, where G0 and V0 are the
generation and the head version when serving begins. The lock record in place when serving begins
(the operator's, released) is the model's process p0, which created the lock at version 1 and is
gone.
"""

import json

MODULE = "WriterFenceTrace"
SPEC = "TSpec"
# Most unrecorded steps between two observations: the reads and the send before a landing.
HIDDEN = 3
# How the bucket names a write's condition -> the `op` of the model's request (ObjectStore.tla).
# A completed multipart upload, a copy and a delete of a modelled object have no request there.
METHODS = {"create": "create", "cas": "replace", "put": "put"}


class Unmodelled(Exception):
    """An event of the recording that the model has no step for."""


class Contradiction(Exception):
    """Two facts of one recording that disagree: no run of the model has both."""


def _version(key):
    """The `__manifest` version a key names (Lance numbers the files down from u64::MAX)."""
    head, sep, file = key.rpartition("/_versions/")
    if not sep or not head.endswith("/__manifest") or not file.endswith(".manifest"):
        return None
    number = file[: -len(".manifest")]
    if not number.isdigit() or int(number) <= 2**63:
        return None
    return 2**64 - 1 - int(number)


def _names_a_manifest_version(key):
    """Whether a key is in a `_versions` directory of the catalog: main's, or a native ref's under
    `__manifest/tree/`. Every such key is a version of the catalog to Lance."""
    _, sep, rest = key.partition("/__manifest/")
    return bool(sep) and (rest.startswith("_versions/") or "/_versions/" in rest)


def _proc(who):
    return "p" + str("ABCDEFGH".index(who) + 1)


def observations(lines):
    """-> (observations, constants of the configuration)."""
    events = [line.get("note", {}).get("event") for line in lines]
    if events.count("serving_begins") != 1 or events.count("serving_ends") != 1:
        raise Contradiction("a recording has one `serving_begins` and one `serving_ends`: it is cut short")
    cut, end = events.index("serving_begins"), events.index("serving_ends")
    if any("rows" not in line for line in lines[end + 1:]):
        raise Contradiction("a step is recorded after `serving_ends`")
    before, window = lines[:cut], lines[cut + 1:end]
    # What a fresh run of the recorder asserts of itself, asked of a recording from anywhere: a
    # process took the lease. One that only starts does nothing the model would have to allow.
    if "lease_held" not in events[cut + 1:end]:
        raise Contradiction("no process holds the lease between `serving_begins` and `serving_ends`: "
                            "nothing was recorded")
    # A write under a name of the catalog's versions that is no version of main as this mapping
    # reads one (a V1 name such as `1.manifest`, a native ref's): Lance reads it, so the model's
    # head is not what a reader of the graph sees. It fails the recording wherever it is.
    for line in lines:
        key = line.get("write", {}).get("key", "")
        if _names_a_manifest_version(key) and _version(key) is None:
            raise Unmodelled(f"a `{line['write']['method']}` of {key}, which names no version of main's "
                             "`__manifest` the mapping reads")
    # The writer row main reads at a version: a row written on another native ref than main's
    # (`native` not null) gives main epoch 0 and no admission (WriterEpochRow::resolved).
    rows = {line["rows"]["version"]: line["rows"] if line["rows"].get("native") is None
            else dict(line["rows"], epoch=0, admission=None)
            for line in lines if "rows" in line}
    writes = [line["write"] for line in before if "write" in line and line["write"]["applied"]]

    def row_of(version):
        if version not in rows:
            raise Contradiction(f"`__manifest` version {version} landed and the recording has no writer row of it")
        return rows[version]

    # What serving begins from.
    stamps = [json.loads(w["body"])["admission_stamp"] for w in writes if w["key"].endswith("/__cluster/state.json")]
    ledger0 = max((stamp["generation"] for stamp in stamps), default=0)
    # The lock id of the stamp serving begins from: a write that changes it and keeps the
    # generation is a change of the stamp.
    stamp0 = next((stamp["lock_id"] for stamp in reversed(stamps) if stamp["generation"] == ledger0), None)
    head0 = max((v for v in (_version(w["key"]) for w in writes) if v), default=1)
    if (row_of(head0)["epoch"], row_of(head0)["admission"]) != (0, None):
        raise Unmodelled(f"serving begins at a head with writer rows {row_of(head0)}: "
                         "the model starts at epoch 0 with no admission")

    names = [_proc(line["note"]["who"]) for line in window if line.get("note", {}).get("event") == "start"]
    started, calling, dead, claimed, out = set(), set(), set(), set(), []
    known = {}  # what a process between calls holds: its pc and the epoch it holds
    # What a reader of the store sees, and what the last request that took effect was: named by
    # every observation. The model's Init: no lock, the ledger and version 1 written by nobody.
    nobody = ["none", 0]
    store = {
        "oLock": {"holder": nobody, "ver": 0},
        "oLedger": {"gen": 0, "by": nobody},
        "oHead": {"ver": 1, "ep": 0, "ad": 0, "w": nobody},
        "oOp": "none",
        "oWrites": 0,
        "oPubs": {name: 0 for name in ["p0"] + sorted(set(names))},
        "oFlight": {name: 0 for name in ["p0"] + sorted(set(names))},
    }

    def emit(state):
        # What a process is not doing. The code starts its processes one after another and runs
        # one call of one process at a time, and the model lets any process take any step at any
        # time; without this, every unrecorded step of every other process stays possible and the
        # checker keeps all of them. A process that has not started has done nothing; one that is
        # between calls waits for no request and runs no publish.
        for name in names:
            if name not in started:
                for variable, idle in (("pc", "idle"), ("wait", []), ("alive", True)):
                    state.setdefault(variable, {"...": 0}).setdefault(name, idle)
            elif name not in calling and name not in dead:
                for variable, idle in (("wait", []), ("ppc", "idle"), *known.get(name, {}).items()):
                    state.setdefault(variable, {"...": 0}).setdefault(name, idle)
        for variable, value in store.items():
            state.setdefault(variable, json.loads(json.dumps(value)))
        out.append({"state": state})

    def of(name, value):
        return {name: value, "...": 0}

    def took_effect(method, key):
        """A request on a modelled object took effect: how it was conditioned."""
        if method not in METHODS:
            raise Unmodelled(f"a `{method}` of {key}: the model writes it with a create, a replace or a put")
        store["oOp"] = METHODS[method]
        store["oWrites"] += 1

    emit({"crashes": 0, "late": 0})  # the first observation is the initial state
    store["oLock"] = {"holder": ["p0", 0], "ver": 1}  # p0 created the lock
    store["oOp"], store["oWrites"] = "create", 1
    emit({})
    emit({"alive": of("p0", False), "crashes": 1})

    process = {}  # lock id -> process
    busy, starting = None, None
    call = None       # the call running: "claim", "publish" or "held" (a held request arriving)
    before_call = 0   # the landed publishes of the caller when its publish call began
    waiting = None    # (who, key) of the request whose sender stopped waiting
    waiting_claim = False  # whether that request is a claim's (it lands as no publish)
    paused = {}       # who -> key of a claim's create the store holds back while the claim waits
    suspended = []    # the calls a paused claim interrupts: (busy, call, before_call)
    released = set()  # the processes whose paused create the store has let through
    arrived = None    # the held request that is arriving: None until the bucket logs it, then whether it applied
    landed = set()    # the `__manifest` versions (relative) written since serving began
    adm = {}          # process -> the admission generation it holds (relative)
    first_read = {}   # who -> the epoch at the head when its claim began: what its first load reads
    lost = set()      # the processes whose running claim had a create the bucket refused
    lock_version, generation, stamped_by = 1, ledger0, stamp0
    late, crashes, top = 0, 1, 1  # p0 is gone

    for line in window:
        if "note" in line:
            note = line["note"]
            event, who = note["event"], note.get("who")
            if event == "start":
                starting = _proc(who)
                started.add(starting)
                calling.add(starting)
            elif event in ("start_refused", "bind_refused"):
                calling.discard(_proc(who))
            elif event == "lease_held":
                # The lock id and the generation the process reports are the ones the bucket
                # holds under its name.
                if process.get(note["lock_id"]) != _proc(who):
                    raise Contradiction(f"{who} reports the lock id {note['lock_id']}, which it did not write to lock.json")
                if (stamped_by, generation) != (note["lock_id"], note["generation"]):
                    raise Contradiction(f"{who} reports admission generation {note['generation']} under its lock id; "
                                        f"the ledger's stamp is generation {generation} by {stamped_by}")
                known[_proc(who)] = {"pc": "stamped", "held": 0}
                adm[_proc(who)] = note["generation"] - ledger0
                emit({"adm": of(_proc(who), note["generation"] - ledger0), "pc": of(_proc(who), "stamped")})
            elif event == "bound":
                calling.discard(_proc(who))
                known[_proc(who)]["pc"] = "bound"
                emit({"pc": of(_proc(who), "bound")})
            elif event in ("publish_begin", "claim_begin"):
                # The call reads the head first (ClaimRead, PubRead): none of that has happened yet.
                busy, call = who, event[: -len("_begin")]
                before_call = store["oPubs"][_proc(who)]
                calling.add(_proc(who))
                if call == "claim":
                    first_read[who] = store["oHead"]["ep"]
                    lost.discard(who)
                # A process that begins a call is alive.
                if event == "publish_begin":
                    emit({"pc": of(_proc(who), "claimed"), "ppc": of(_proc(who), "idle"),
                          "alive": of(_proc(who), True)})
                elif _proc(who) not in claimed:
                    emit({"pc": of(_proc(who), "bound"), "alive": of(_proc(who), True)})
                else:
                    emit({"alive": of(_proc(who), True)})
            elif event == "claim_paused":
                # ClaimPut: the claim's create is sent and the store holds it back. Other
                # processes' calls run until the resume. The model's claim request names the
                # version after the head its call read, and no other process ran since the call
                # began: a create aimed at any other version is not the request the model sends,
                # whatever becomes of it.
                target = _version(note["key"])
                if target != head0 + top:
                    raise Contradiction(f"{who}'s claim is paused on a create of {note['key']} (version {target}); "
                                        f"the head its call read is version {head0 + top - 1}")
                paused[who] = note["key"]
                store["oFlight"][_proc(who)] = 1
                emit({})
                suspended.append((busy, call, before_call))
                busy, call = None, None
            elif event == "claim_resumed":
                busy, call, before_call = suspended.pop()
                released.add(who)  # the paused create reaches the bucket next
            elif event in ("publish_end", "claim_end"):
                busy, call = None, None
                calling.discard(_proc(who))
                refusal = None if note["ok"] else note.get("refusal")
                detail = note.get("detail") or {}
                head = store["oHead"]
                if event == "claim_end" and (who in paused or who in released):
                    raise Contradiction(f"{who}'s claim ends and its paused create never reached the bucket")
                if event == "claim_end" and note["ok"]:
                    claimed.add(_proc(who))
                    known[_proc(who)] = {"pc": "claimed", "held": note["epoch"]}
                    emit({"held": of(_proc(who), note["epoch"]), "pc": of(_proc(who), "claimed")})
                elif event == "publish_end" and note["ok"]:
                    # The call says its publish landed: one more of this process than before it.
                    # The observation names the store as the bucket left it, so a call that wrote
                    # nothing (or twice) has no run of the model.
                    emit({"oPubs": dict(store["oPubs"], **{_proc(who): before_call + 1})})
                elif event == "publish_end":
                    # The call says nothing was published. The model has no publish that lands and
                    # tells its waiting sender otherwise, so the landed publishes of this process are
                    # as many as before the call: one that landed all the same has no run.
                    state = {"oPubs": dict(store["oPubs"], **{_proc(who): before_call})}
                    if refusal in ("fenced", "superseded"):
                        # PubCheck fences the publish and releases the holder. The two refusals
                        # are its two conditions, in the code's order: the manifest records a
                        # later admission than the publisher's; else the publisher does not hold
                        # the epoch there.
                        later = head["ad"] > adm[_proc(who)]
                        if refusal == "superseded" and not later:
                            raise Contradiction(f"{who}'s publish is refused as superseded; the head records "
                                                f"admission {head['ad']}, not above its own {adm[_proc(who)]}")
                        if refusal == "fenced" and (later or known[_proc(who)]["held"] == head["ep"]):
                            raise Contradiction(f"{who}'s publish is refused as fenced; the head is at epoch {head['ep']} "
                                                f"and admission {head['ad']}, and it holds epoch {known[_proc(who)]['held']} "
                                                f"under admission {adm[_proc(who)]}")
                        known[_proc(who)]["held"] = 0
                        state["held"] = of(_proc(who), 0)
                    elif refusal == "fenced_read":
                        raise Unmodelled(f"{who}'s publish is refused with a claim's refusal (`fenced_read`)")
                    emit(state)
                elif refusal == "fenced_read":
                    # The claim lost its version and its next load read another epoch than its
                    # first: ClaimRead stops the process, with the epoch it first read kept. The
                    # code says which epochs; the bucket says a create of this claim was refused.
                    # Without both, a process that lost the lease could be said to have stopped
                    # for that reason (the model's Fenced) and the refusal would be unchecked.
                    if who not in lost:
                        raise Contradiction(f"{who}'s claim is refused as a retry that read another epoch; "
                                            "the bucket refused no create of that claim")
                    if (detail.get("read"), detail.get("current")) != (first_read[who], head["ep"]) \
                            or first_read[who] == head["ep"]:
                        raise Contradiction(f"{who}'s claim is refused for reading epoch {detail.get('current')} after "
                                            f"{detail.get('read')}; its first load read {first_read[who]} and the head "
                                            f"is at {head['ep']}")
                    dead.add(_proc(who))
                    emit({"alive": of(_proc(who), False), "first": of(_proc(who), [first_read[who]])})
                elif refusal == "superseded":
                    # The manifest records a later admission than the claimer's: ClaimRead is not
                    # enabled and the process stays bound. A claim that sent nothing has read
                    # nothing.
                    if not head["ad"] > adm[_proc(who)]:
                        raise Contradiction(f"{who}'s claim is refused as superseded; the head records admission "
                                            f"{head['ad']}, not above its own {adm[_proc(who)]}")
                    emit({} if who in lost else {"first": of(_proc(who), [])})
                elif refusal == "fenced":
                    raise Unmodelled(f"{who}'s claim is refused as fenced with no epoch read: a claim's fence names one")
                else:
                    # `in_doubt` (the process stopped when its sender stopped waiting) or a refusal
                    # the model has no step for: the process is between calls, the store as it was.
                    emit({})
            elif event == "held_request_arrives":
                if waiting != (who, note["key"]):
                    raise Contradiction(f"the held request of {who} on {note['key']} arrives; "
                                        f"the request a sender stopped waiting for is {waiting}")
                busy, call, arrived = who, "held", None  # the write that follows is the held request landing
            elif event == "held_request_answered":
                # The answer is the bucket's: the bucket logged this request, on this key, with
                # this outcome. A refusal that never reached the bucket is not one.
                if arrived is None:
                    raise Contradiction(f"the held request of {who} on {note['key']} is answered; "
                                        "the bucket logged no request on that key")
                if note["applied"] != arrived or waiting != (who, note["key"]):
                    raise Contradiction(f"the held request of {who} is answered applied={note['applied']}; "
                                        f"the bucket logged applied={arrived}")
                if not arrived and note.get("refusal") != "already_exists":
                    raise Contradiction(f"the held request of {who} is refused with `{note.get('refusal')}`; "
                                        "the bucket refuses a create of a version that exists as already existing")
                busy, call, waiting = None, None, None
                if not arrived:
                    # The request landed without effect: it is no longer in flight.
                    store["oFlight"][_proc(who)] = 0
                    emit({})
            elif event == "sender_stopped_waiting":
                # The model's publish request names the version after the head its call read, and
                # no other process ran since the call began.
                target = _version(note["key"])
                if target != head0 + top:
                    raise Contradiction(f"{who} stopped waiting for a request on {note['key']} (version {target}); "
                                        f"the head its call read is version {head0 + top - 1}")
                waiting, waiting_claim = (who, note["key"]), call == "claim"
                late, busy, call = late + 1, None, None
                calling.discard(_proc(who))
                # The request in flight is this process's: the model's sender is the recorded one.
                store["oFlight"][_proc(who)] = 1
                if waiting_claim:
                    # A claim in doubt ends the startup (GiveUp on a claim).
                    dead.add(_proc(who))
                    emit({"late": late, "alive": of(_proc(who), False)})
                else:
                    emit({"late": late})
            elif event == "crash":
                crashes += 1
                dead.add(_proc(who))
                calling.discard(_proc(who))
                emit({"alive": of(_proc(who), False), "crashes": crashes})
            else:
                if event != "lease_dropped":
                    raise Unmodelled(f"a note `{event}` the mapping does not know")
            continue
        if "write" not in line:
            continue
        write = line["write"]
        key = write["key"]
        if call == "held" and _version(key) is not None:
            # The held request reaching the bucket: this key, a create, once.
            if key != waiting[1] or write["method"] != "create" or arrived is not None:
                raise Contradiction(f"a `{write['method']}` of {key} is logged while the held request "
                                    f"(a create of {waiting[1]}) arrives")
            arrived = write["applied"]
        if busy in released and paused.get(busy) == key and write["method"] == "create":
            # The paused create reaches the bucket: it is no longer in flight. (Another
            # process's publication may have taken the same key while it was held back.)
            sender = busy
            released.discard(sender)
            del paused[sender]
            store["oFlight"][_proc(sender)] = 0
            if not write["applied"]:
                lost.add(sender)
                emit({})  # it lost its version: the claim loads again
        if (not write["applied"] and key.endswith("/__cluster/lock.json") and write["method"] == "create"
                and starting is not None):
            # A start first tries to create the lock, which exists: the create loses, and the
            # process is idle again and takes the lock over (Acquire, then Answer on a lost
            # create). Nothing the store shows tells a lost create from none, so this observation
            # does not force the model to take the step; it marks where the step fits.
            emit({"pc": of(starting, "idle"), "alive": of(starting, True)})
        if not write["applied"]:
            continue  # a request the store answered and did not apply changes no state
        if key.endswith("/__cluster/lock.json"):
            lock_id = json.loads(write["body"])["lock_id"]
            if lock_id not in process:
                if starting is None:
                    raise Unmodelled(f"a lock write by {lock_id}, which no process started")
                process[lock_id], starting = starting, None
            lock_version += 1
            took_effect(write["method"], key)
            store["oLock"] = {"holder": [process[lock_id], 0], "ver": lock_version}
            emit({})
        elif key.endswith("/__cluster/state.json"):
            stamp = json.loads(write["body"])["admission_stamp"]
            if stamp["generation"] != generation:
                if stamp["lock_id"] not in process:
                    raise Contradiction(f"the ledger is stamped by {stamp['lock_id']}, which wrote no lock.json")
                generation, stamped_by = stamp["generation"], stamp["lock_id"]
                took_effect(write["method"], key)
                store["oLedger"] = {"gen": generation - ledger0, "by": [process[stamped_by], 0]}
                emit({})
            elif stamp["lock_id"] != stamped_by:
                # The stamp changed and its generation did not: an effect the model has no step
                # for, observed with the ledger as the model has it.
                stamped_by = stamp["lock_id"]
                took_effect(write["method"], key)
                emit({})
        elif (version := _version(key)) is not None and (version <= head0 or version in landed):
            # A write of a version that exists (the head serving began from, or one written
            # since): an effect the model has no step for, observed with the head as it was.
            took_effect(write["method"], key)
            emit({})
        elif version is not None:
            landed.add(version)
            row = row_of(version)
            writer = busy
            if writer is None:
                raise Unmodelled(f"__manifest version {version} landed with no call running")
            if call == "held":
                store["oFlight"][_proc(writer)] = 0
            admission = row["admission"]
            if admission is not None and admission <= ledger0:
                raise Unmodelled(f"version {version} carries admission {admission}, not above {ledger0} at the start")
            top = version - head0 + 1
            took_effect(write["method"], key)
            if call == "publish" or (call == "held" and not waiting_claim):
                store["oPubs"][_proc(writer)] += 1
            store["oHead"] = {"ver": top, "ep": row["epoch"],
                              "ad": 0 if admission is None else admission - ledger0, "w": [_proc(writer), 0]}
            emit({})
    constants = {
        "Procs": "{" + ", ".join(["p0"] + sorted(set(names))) + "}",
        "Variant": '"main"', "SilenceOnly": "FALSE",
        "MaxVer": max(top, lock_version) + 1, "MaxGen": max(generation - ledger0, 1) + 1, "MaxPub": top + 1,
        "MaxLate": late, "MaxCrash": crashes, "MaxRestart": 0,
    }
    return out, constants


# Hand-mutated recordings: (name, change, the model variant that allows the result if one does,
# and optionally the verdict expected instead of `rejected`).
# Each takes the lines of a recording that conforms and returns a changed copy, or None when the
# recording has nothing to change. `main` must reject every result.

def _calls(lines, who, after):
    """The indexes of the begin and end notes of the first plain publish call of `who` after line `after`."""
    begin = None
    for i, line in enumerate(lines[after:], after):
        note = line.get("note", {})
        if note.get("who") != who:
            continue
        if note["event"] == "publish_begin":
            begin = i
        elif note["event"] == "sender_stopped_waiting":
            begin = None
        elif note["event"] == "publish_end" and begin is not None and note["ok"]:
            return begin, i
    return None


def _stale_publish_lands(lines):
    """The owner a successor replaced publishes after the successor's claim: the writer of the
    successor's first publish is the predecessor, which never crashed."""
    claims = [(i, line["note"]) for i, line in enumerate(lines)
              if line.get("note", {}).get("event") == "claim_end" and line["note"]["ok"]]
    first = next((n for _, n in claims if n["epoch"] == 1), None)
    second = next(((i, n) for i, n in claims if n["epoch"] == 2), None)
    if not first or not second or first["who"] == second[1]["who"]:
        return None
    call = _calls(lines, second[1]["who"], second[0])
    if call is None:
        return None
    lines = json.loads(json.dumps(lines))
    for i in call:
        lines[i]["note"]["who"] = first["who"]
    return [line for line in lines
            if not (line.get("note", {}).get("event") == "crash" and line["note"]["who"] == first["who"])]


def _row(lines, test):
    rows = [line["rows"] for line in lines if "rows" in line]
    return next((i for i, line in enumerate(lines) if "rows" in line and test(line["rows"])), None)


def _epoch_regresses(lines):
    """A claim lands with the epoch of the one before it."""
    at = _row(lines, lambda rows: rows["epoch"] >= 2)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    lines[at]["rows"]["epoch"] -= 1
    return lines


def _admission_lowers(lines):
    """A claim lands with a lower admission than its owner holds."""
    at = _row(lines, lambda rows: (rows["admission"] or 0) >= 4)  # the second owner's claim
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    lines[at]["rows"]["admission"] -= 1
    return lines


def _ends_after(lines, at):
    """The recording cut after line `at`: what happened up to there, and the rows of the versions
    that had landed by then."""
    kept = lines[: at + 1]
    landed = {_version(line["write"]["key"]) for line in kept if "write" in line and line["write"]["applied"]}
    return (kept + [{"note": {"event": "serving_ends"}}]
            + [line for line in lines if "rows" in line and line["rows"]["version"] in landed])


def _answered_unwritten(kind):
    """A call that reports success and wrote no `__manifest` version: the recording ends at the
    first successful `kind` call, without the write the bucket logged for it."""
    def change(lines):
        begin = None
        for i, line in enumerate(lines):
            note = line.get("note", {})
            if note.get("event") == f"{kind}_begin":
                begin = i
            elif note.get("event") == f"{kind}_end" and note["ok"] and begin is not None:
                written = [j for j in range(begin, i) if "write" in lines[j] and lines[j]["write"]["applied"]
                           and _version(lines[j]["write"]["key"]) is not None]
                if len(written) != 1:
                    return None
                return _ends_after(lines[: written[0]] + lines[written[0] + 1:], i - 1)
        return None
    return change


def _manifest_write(lines):
    """The index of the last applied `__manifest` write after serving began."""
    cut = next(i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "serving_begins")
    found = [i for i, line in enumerate(lines) if i > cut and "write" in line and line["write"]["applied"]
             and _version(line["write"]["key"]) is not None]
    return found[-1] if found else None


def _blind_put(lines):
    """A `__manifest` version is written whatever is there, not created if absent."""
    at = _manifest_write(lines)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    lines[at]["write"]["method"] = "put"
    return lines


def _lands_twice(lines):
    """One `__manifest` version is written twice with effect."""
    at = _manifest_write(lines)
    if at is None:
        return None
    return lines[: at + 1] + [json.loads(json.dumps(lines[at]))] + lines[at + 1:]


def _other_lock_id(lines):
    """A process reports another lock id than the one it wrote to lock.json."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "lease_held"), None)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    lines[at]["note"]["lock_id"] += "-other"
    return lines


def _held_request_elsewhere(lines):
    """A sender stops waiting for a request on another version than the one after the head."""
    at = next((i for i, line in enumerate(lines)
               if line.get("note", {}).get("event") == "sender_stopped_waiting"), None)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    key = lines[at]["note"]["key"]
    head, _, file = key.rpartition("/")
    other = f"{head}/{int(file[: -len('.manifest')]) - 1}.manifest"  # one version later
    for line in lines:
        note = line.get("note", {})
        if note.get("key") == key:
            note["key"] = other
    return lines


def _serving(lines):
    return next(i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "serving_begins")


def _refusal_unlogged(lines):
    """A held request is answered as refused and the bucket logged no request for it."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "held_request_answered"
               and not line["note"]["applied"]), None)
    if at is None or "write" not in lines[at - 1]:
        return None
    return lines[: at - 1] + lines[at:]


def _refusal_not_a_conflict(lines):
    """A held request is refused for another reason than the version existing."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "held_request_answered"
               and not line["note"]["applied"]), None)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    lines[at]["note"]["refusal"] = "other"
    return lines


def _stale_sender_stops_waiting(lines):
    """A fenced publish is said to have sent its request and stopped waiting for it. The model's
    fenced process sends nothing; before requests in flight were observed, another process's
    unrecorded send explained it."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "publish_end"
               and not line["note"]["ok"] and line["note"].get("refusal") in ("fenced", "superseded")), None)
    head = _manifest_write(lines[: at or 0]) if at else None
    if head is None:
        return None
    lines = json.loads(json.dumps(lines))
    folder, _, file = lines[head]["write"]["key"].rpartition("/")
    key = f"{folder}/{int(file[: -len('.manifest')]) - 1}.manifest"  # the version after the head
    lines[at]["note"] = {"event": "sender_stopped_waiting", "who": lines[at]["note"]["who"], "key": key}
    return lines


def _publish_fails_and_lands(lines):
    """A publish lands and its call reports that nothing was published."""
    for i, line in enumerate(lines):
        note = line.get("note", {})
        if note.get("event") == "publish_end" and note["ok"]:
            lines = json.loads(json.dumps(lines))
            lines[i]["note"] = {"event": "publish_end", "who": note["who"], "ok": False, "error": "storage error"}
            return lines
    return None


def _head_overwritten(lines):
    """The `__manifest` version serving begins from is written again, blind."""
    cut = _serving(lines)
    heads = [line for line in lines[:cut] if "write" in line and line["write"]["applied"]
             and _version(line["write"]["key"]) is not None]
    if not heads:
        return None
    again = json.loads(json.dumps(max(heads, key=lambda line: _version(line["write"]["key"]))))
    again["write"]["method"] = "put"
    return lines[: cut + 1] + [again] + lines[cut + 1:]


def _stamp_changes_hands(lines):
    """A ledger write keeps the stamp's generation and changes its lock id."""
    cut = _serving(lines)
    ledgers = [line for line in lines[:cut] if "write" in line and line["write"]["applied"]
               and line["write"]["key"].endswith("/__cluster/state.json")]
    if not ledgers:
        return None
    again = json.loads(json.dumps(ledgers[-1]))
    body = json.loads(again["write"]["body"])
    body["admission_stamp"]["lock_id"] += "-other"
    again["write"]["body"] = json.dumps(body)
    return lines[: cut + 1] + [again] + lines[cut + 1:]


def _nothing_served(lines):
    """A recording with a serving interval and nothing in it."""
    cut = _serving(lines)
    end = next(i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "serving_ends")
    head = max(_version(line["write"]["key"]) or 0 for line in lines[:cut] if "write" in line)
    return (lines[: cut + 1] + [lines[end]]
            + [line for line in lines if "rows" in line and line["rows"]["version"] <= head])


def _row_of_another_ref(lines):
    """A version's writer row is written on another native ref than main's: main reads it as
    epoch 0 with no admission, so the fence is gone."""
    at = _row(lines, lambda rows: rows["epoch"] >= 1)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    lines[at]["rows"]["native"] = "other"
    return lines


def _retried_claim_claims_above(lines):
    """A claim that lost its version, and whose next load read another epoch than its first,
    claims above the epoch it did not read first. The recording ends there, so nothing after the
    claim can be what the model rejects."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "claim_end"
               and line["note"].get("refusal") == "fenced_read"), None)
    head = _manifest_write(lines[: at or 0]) if at else None
    if head is None:
        return None
    lines = json.loads(json.dumps(lines))
    who = lines[at]["note"]["who"]
    generation = next(line["note"]["generation"] for line in lines
                      if line.get("note", {}).get("event") == "lease_held" and line["note"]["who"] == who)
    version = _version(lines[head]["write"]["key"])
    epoch = next(line["rows"]["epoch"] for line in lines if "rows" in line and line["rows"]["version"] == version)
    folder, _, file = lines[head]["write"]["key"].rpartition("/")
    write = json.loads(json.dumps(lines[head]))
    write["write"]["key"] = f"{folder}/{int(file[: -len('.manifest')]) - 1}.manifest"
    lines[at]["note"] = {"event": "claim_end", "who": who, "ok": True, "epoch": epoch + 1}
    row = {"rows": {"version": version + 1, "epoch": epoch + 1, "admission": generation, "native": None}}
    return _ends_after(lines[:at] + [write] + lines[at:] + [row], at + 1)


def _paused_claim_elsewhere(lines):
    """A claim's create that the store holds back, and later refuses, is aimed at the head its
    call read and not at the version after it: the claim never contested the version it is said
    to have lost."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "claim_paused"), None)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    key = lines[at]["note"]["key"]
    folder, _, file = key.rpartition("/")
    occupied = f"{folder}/{int(file[: -len('.manifest')]) + 1}.manifest"  # one version earlier: the head
    lines[at]["note"]["key"] = occupied
    for line in lines[at:]:
        write = line.get("write", {})
        if write.get("key") == key and not write["applied"]:
            write["key"] = occupied
    return lines


def _superseded_reported_as_retry(lines):
    """A claim refused because the manifest records a later admission is reported as a retry that
    read another epoch, which stops the process: the claim sent nothing, so it retried nothing."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "claim_end"
               and line["note"].get("refusal") == "superseded"), None)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    detail = lines[at]["note"]["detail"]
    lines[at]["note"].update(refusal="fenced_read", detail={"held": None, "read": 0, "current": detail["current"]})
    return lines


def _retry_reported_as_superseded(lines):
    """A claim refused on its retry is reported as refused for a later admission, which the head
    does not record."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "claim_end"
               and line["note"].get("refusal") == "fenced_read"), None)
    if at is None:
        return None
    lines = json.loads(json.dumps(lines))
    lines[at]["note"]["refusal"] = "superseded"
    return lines


def _first_generation_manifest_name(lines):
    """A `__manifest` version is written under a name of Lance's first naming scheme, which sorts
    before every other: a reader of the latest version then refuses the graph."""
    at = _manifest_write(lines)
    if at is None:
        return None
    write = json.loads(json.dumps(lines[at]))
    folder, _, _ = write["write"]["key"].rpartition("/")
    write["write"].update(key=f"{folder}/1.manifest", method="put")
    end = next(i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "serving_ends")
    return lines[:end] + [write] + lines[end:]


def _row_unreadable(lines):
    """The recorder could not read a landed version's writer row as the catalog does, and
    recorded none."""
    at = _row(lines, lambda rows: rows["epoch"] >= 1)
    if at is None:
        return None
    return lines[:at] + lines[at + 1:]


def _only_starts(lines):
    """A process starts, and the recording holds nothing else of the serving interval."""
    cut = _serving(lines)
    end = next(i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "serving_ends")
    start = next(line for line in lines[cut:end] if line.get("note", {}).get("event") == "start")
    head = max(_version(line["write"]["key"]) or 0 for line in lines[:cut] if "write" in line)
    return (lines[: cut + 1] + [start, lines[end]]
            + [line for line in lines if "rows" in line and line["rows"]["version"] <= head])


def _acts_after_claim_in_doubt(lines):
    """A process whose claim ended in doubt begins another call."""
    at = next((i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "claim_end"
               and line["note"].get("refusal") == "in_doubt"), None)
    if at is None:
        return None
    who = lines[at]["note"]["who"]
    again = [{"note": {"event": "claim_begin", "who": who}},
             {"note": {"event": "claim_end", "who": who, "ok": False, "error": "refused", "refusal": "other"}}]
    return lines[: at + 1] + again + lines[at + 1:]


MUTATIONS = [
    ("stale-publish-lands", _stale_publish_lands, "noEpoch"),
    ("epoch-regresses", _epoch_regresses, None),
    ("admission-lowers", _admission_lowers, None),
    ("claim-answered-unwritten", _answered_unwritten("claim"), None),
    ("publish-answered-unwritten", _answered_unwritten("publish"), None),
    ("blind-put", _blind_put, None),
    ("lands-twice", _lands_twice, None),
    ("other-lock-id", _other_lock_id, None),
    ("held-request-elsewhere", _held_request_elsewhere, None),
    ("refusal-unlogged", _refusal_unlogged, None),
    ("refusal-not-a-conflict", _refusal_not_a_conflict, None),
    ("stale-sender-stops-waiting", _stale_sender_stops_waiting, None),
    ("publish-fails-and-lands", _publish_fails_and_lands, None),
    ("head-overwritten", _head_overwritten, None),
    ("stamp-changes-hands", _stamp_changes_hands, None),
    ("nothing-served", _nothing_served, None),
    ("row-of-another-ref", _row_of_another_ref, None),
    ("retried-claim-claims-above", _retried_claim_claims_above, None),
    ("paused-claim-elsewhere", _paused_claim_elsewhere, None),
    ("superseded-reported-as-retry", _superseded_reported_as_retry, None),
    ("retry-reported-as-superseded", _retry_reported_as_superseded, None),
    ("first-generation-manifest-name", _first_generation_manifest_name, None, "unmodelled"),
    ("row-unreadable", _row_unreadable, None),
    ("only-starts", _only_starts, None),
    ("acts-after-claim-in-doubt", _acts_after_claim_in_doubt, None),
]


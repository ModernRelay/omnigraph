"""The event mapping of WriterFence: a recording of the code -> observations of WriterFenceTrace.

The driver (verification/tla/trace.py) calls `observations(lines)` with the parsed lines of one
recording and checks what it returns with `everystate conform`.

A recording line is one of (crates/omnigraph-dst/tests/integration/writer_fence_trace.rs):

  {"write": {"method", "key", "applied", "body"}}   a write the bucket answered
  {"note": {"event", "who", ...}}                   a step of a process
  {"rows": {"version", "epoch", "admission"}}       the writer rows of a `__manifest` version

This file is the one place that says what an event of the code is in the model:

  object                      observation (a variable of WriterFenceTrace after the step)
  --------------------------  -----------------------------------------------------------
  __cluster/lock.json         oLock   {holder: <<p, 0>>, ver: n}    n counts the writes that applied
  __cluster/state.json        oLedger {gen, by}                      when its admission stamp changed
  __manifest/_versions/<n>    oHead   {ver, ep, ad, w}               ep and ad: the rows read at that version
  each of those writes        oOp     how the request was conditioned (METHODS), and
                              oWrites how many requests took effect so far
  a publish that landed       oPubs   how many publishes of each process landed
  lease_held, bound, claim_end, sender_stopped_waiting, crash
                              adm and pc, pc, held and pc, late, alive and crashes

Every observation names the whole store (oLock, oLedger, oHead, oOp, oWrites, oPubs), also one
whose event wrote nothing. So the unrecorded steps between two observations cannot hold a write
the bucket did not answer: a call that reports success is explained by the write the bucket
logged, or it is rejected. A publish call that reports success names one more landed publish of
its process than before the call.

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


def _proc(who):
    return "p" + str("ABCDEFGH".index(who) + 1)


def _modelled(key):
    return (key.endswith("/__cluster/lock.json") or key.endswith("/__cluster/state.json")
            or _version(key) is not None)


def observations(lines):
    """-> (observations, constants of the configuration)."""
    events = [line.get("note", {}).get("event") for line in lines]
    if events.count("serving_begins") != 1 or events.count("serving_ends") != 1:
        raise Contradiction("a recording has one `serving_begins` and one `serving_ends`: it is cut short")
    cut, end = events.index("serving_begins"), events.index("serving_ends")
    if any("rows" not in line for line in lines[end + 1:]):
        raise Contradiction("a step is recorded after `serving_ends`")
    before, window = lines[:cut], lines[cut + 1:end]
    rows = {line["rows"]["version"]: line["rows"] for line in lines if "rows" in line}
    writes = [line["write"] for line in before if "write" in line and line["write"]["applied"]]

    # What serving begins from.
    ledger0 = max((json.loads(w["body"])["admission_stamp"]["generation"]
                   for w in writes if w["key"].endswith("/__cluster/state.json")), default=0)
    head0 = max((v for v in (_version(w["key"]) for w in writes) if v), default=1)
    if (rows[head0]["epoch"], rows[head0]["admission"]) != (0, None):
        raise Unmodelled(f"serving begins at a head with writer rows {rows[head0]}: "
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
    arrived = False   # whether the held request that is arriving took effect
    lock_version, generation, stamped_by = 1, ledger0, None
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
                if event == "publish_begin":
                    emit({"pc": of(_proc(who), "claimed"), "ppc": of(_proc(who), "idle")})
                elif _proc(who) not in claimed:
                    emit({"pc": of(_proc(who), "bound")})
            elif event in ("publish_end", "claim_end"):
                busy, call = None, None
                calling.discard(_proc(who))
                if event == "claim_end" and note["ok"]:
                    claimed.add(_proc(who))
                    known[_proc(who)] = {"pc": "claimed", "held": note["epoch"]}
                    emit({"held": of(_proc(who), note["epoch"]), "pc": of(_proc(who), "claimed")})
                elif event == "publish_end" and note["ok"]:
                    # The call says its publish landed: one more of this process than before it.
                    # The observation names the store as the bucket left it, so a call that wrote
                    # nothing (or twice) has no run of the model.
                    emit({"oPubs": dict(store["oPubs"], **{_proc(who): before_call + 1})})
                elif event == "publish_end" and note["error"].startswith("writer fenced"):
                    # PubCheck fences the publish and releases the holder.
                    known[_proc(who)]["held"] = 0
                    emit({"held": of(_proc(who), 0)})
                else:
                    emit({})  # a refused call: the process is between calls again, the store as it was
            elif event == "held_request_arrives":
                if waiting != (who, note["key"]):
                    raise Contradiction(f"the held request of {who} on {note['key']} arrives; "
                                        f"the request a sender stopped waiting for is {waiting}")
                busy, call, arrived = who, "held", False  # the write that follows is the held request landing
            elif event == "held_request_answered":
                if note["applied"] != arrived or waiting != (who, note["key"]):
                    raise Contradiction(f"the held request of {who} is answered applied={note['applied']}; "
                                        f"the bucket logged applied={arrived}")
                busy, call, waiting = None, None, None
            elif event == "sender_stopped_waiting":
                # The model's publish request names the version after the head its call read, and
                # no other process ran since the call began.
                target = _version(note["key"])
                if target != head0 + top:
                    raise Contradiction(f"{who} stopped waiting for a request on {note['key']} (version {target}); "
                                        f"the head its call read is version {head0 + top - 1}")
                waiting = (who, note["key"])
                late, busy, call = late + 1, None, None
                calling.discard(_proc(who))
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
            elif stamped_by is not None and stamp["lock_id"] != stamped_by:
                raise Unmodelled("a ledger write kept the stamp's generation and changed its lock id")
        elif (version := _version(key)) is not None and version > head0:
            row = rows[version]
            writer = busy
            if writer is None:
                raise Unmodelled(f"__manifest version {version} landed with no call running")
            if call == "held":
                if key != waiting[1]:
                    raise Contradiction(f"a write of {key} lands while the held request on {waiting[1]} arrives")
                arrived = True
            admission = row["admission"]
            if admission is not None and admission <= ledger0:
                raise Unmodelled(f"version {version} carries admission {admission}, not above {ledger0} at the start")
            top = version - head0 + 1
            took_effect(write["method"], key)
            if call != "claim":
                store["oPubs"][_proc(writer)] += 1
            store["oHead"] = {"ver": top, "ep": row["epoch"],
                              "ad": 0 if admission is None else admission - ledger0, "w": [_proc(writer), 0]}
            emit({})
        elif _modelled(key) and _version(key) is None:
            raise Unmodelled(f"a write of {key} the mapping has no case for")
    constants = {
        "Procs": "{" + ", ".join(["p0"] + sorted(set(names))) + "}",
        "Variant": '"main"', "SilenceOnly": "FALSE",
        "MaxVer": max(top, lock_version) + 1, "MaxGen": max(generation - ledger0, 1) + 1, "MaxPub": top + 1,
        "MaxLate": late, "MaxCrash": crashes, "MaxRestart": 0,
    }
    return out, constants


# Hand-mutated recordings: (name, change, the model variant that allows the result, if one does).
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
]


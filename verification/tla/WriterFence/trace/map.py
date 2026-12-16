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
  lease_held, bound, claim_end, sender_stopped_waiting, crash
                              adm and pc, pc, held and pc, late, alive and crashes

A write the store answered and did not apply changes no state, so it is not an observation: it is
one of the unrecorded steps. The model has no ledger write but the stamp, no lock write but the
create and the takeover, no `__manifest` version but a claim and a publish: an event outside that
raises `Unmodelled`, which the driver reports as a finding, and never skips.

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


class Unmodelled(Exception):
    """An event of the recording that the model has no step for."""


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


def observations(lines):
    """-> (observations, constants of the configuration)."""
    cut = next(i for i, line in enumerate(lines) if line.get("note", {}).get("event") == "serving_begins")
    before, window = lines[:cut], lines[cut + 1:]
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
        out.append({"state": state})

    def of(name, value):
        return {name: value, "...": 0}

    emit({"crashes": 0, "late": 0})  # the first observation is the initial state
    emit({"oLock": {"holder": ["p0", 0], "ver": 1}})
    emit({"alive": of("p0", False), "crashes": 1})

    process = {}  # lock id -> process
    busy, starting = None, None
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
                known[_proc(who)] = {"pc": "stamped", "held": 0}
                emit({"adm": of(_proc(who), note["generation"] - ledger0), "pc": of(_proc(who), "stamped")})
            elif event == "bound":
                calling.discard(_proc(who))
                known[_proc(who)]["pc"] = "bound"
                emit({"pc": of(_proc(who), "bound")})
            elif event in ("publish_begin", "claim_begin"):
                # The call reads the head first (ClaimRead, PubRead): none of that has happened yet.
                busy = who
                calling.add(_proc(who))
                if event == "publish_begin":
                    emit({"pc": of(_proc(who), "claimed"), "ppc": of(_proc(who), "idle")})
                elif _proc(who) not in claimed:
                    emit({"pc": of(_proc(who), "bound")})
            elif event in ("publish_end", "claim_end"):
                busy = None
                calling.discard(_proc(who))
                if event == "claim_end" and note["ok"]:
                    claimed.add(_proc(who))
                    known[_proc(who)] = {"pc": "claimed", "held": note["epoch"]}
                    emit({"held": of(_proc(who), note["epoch"]), "pc": of(_proc(who), "claimed")})
                elif event == "publish_end" and not note["ok"] and note["error"].startswith("writer fenced"):
                    # PubCheck fences the publish and releases the holder.
                    known[_proc(who)]["held"] = 0
                    emit({"held": of(_proc(who), 0)})
            elif event == "held_request_arrives":
                busy = who  # the write that follows is the held request landing
            elif event == "held_request_answered":
                busy = None
            elif event == "sender_stopped_waiting":
                late, busy = late + 1, None
                calling.discard(_proc(who))
                emit({"late": late})
            elif event == "crash":
                crashes += 1
                dead.add(_proc(who))
                calling.discard(_proc(who))
                emit({"alive": of(_proc(who), False), "crashes": crashes})
            continue
        if "write" not in line or not line["write"]["applied"]:
            continue  # a request the store answered and did not apply changes no state
        write = line["write"]
        key = write["key"]
        if key.endswith("/__cluster/lock.json"):
            lock_id = json.loads(write["body"])["lock_id"]
            if lock_id not in process:
                if starting is None:
                    raise Unmodelled(f"a lock write by {lock_id}, which no process started")
                process[lock_id], starting = starting, None
            lock_version += 1
            emit({"oLock": {"holder": [process[lock_id], 0], "ver": lock_version}})
        elif key.endswith("/__cluster/state.json"):
            stamp = json.loads(write["body"])["admission_stamp"]
            if stamp["generation"] != generation:
                generation, stamped_by = stamp["generation"], stamp["lock_id"]
                emit({"oLedger": {"gen": generation - ledger0, "by": [process[stamped_by], 0]}})
            elif stamped_by is not None and stamp["lock_id"] != stamped_by:
                raise Unmodelled("a ledger write kept the stamp's generation and changed its lock id")
        elif (version := _version(key)) is not None and version > head0:
            row = rows[version]
            writer = busy
            if writer is None:
                raise Unmodelled(f"__manifest version {version} landed with no call running")
            admission = row["admission"]
            if admission is not None and admission <= ledger0:
                raise Unmodelled(f"version {version} carries admission {admission}, not above {ledger0} at the start")
            top = version - head0 + 1
            emit({"oHead": {"ver": top, "ep": row["epoch"],
                            "ad": 0 if admission is None else admission - ledger0, "w": [_proc(writer), 0]}})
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


MUTATIONS = [
    ("stale-publish-lands", _stale_publish_lands, "noEpoch"),
    ("epoch-regresses", _epoch_regresses, None),
    ("admission-lowers", _admission_lowers, None),
]


# Findings: (name, what the recording does, text). A recording that has the shape and is rejected is
# the finding reproduced; one that has the shape and conforms means the model or the code changed and
# the finding is gone; one that is rejected and has no shape is new. The shape is checked on the
# recording's notes, not on the checker's verdict. A recording with the shape of a finding is not
# checked for other mismatches, because the checker reports the first.

def _late_claim(lines):
    """F1: an owner that never claimed claims after a later owner took the lease and stamped the
    ledger, before that owner claims."""
    stamped, claimed = [], set()
    for line in lines:
        note = line.get("note", {})
        if note.get("event") == "lease_held":
            stamped.append(note["who"])
        elif note.get("event") == "claim_end" and note["ok"] and note["who"] not in claimed:
            if any(later not in claimed for later in stamped[stamped.index(note["who"]) + 1:]):
                return True
            claimed.add(note["who"])
    return False


FINDINGS = [("F1", _late_claim)]

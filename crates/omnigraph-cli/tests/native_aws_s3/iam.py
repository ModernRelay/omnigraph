"""Real S3 permission trials on fresh cluster prefixes and provisioned roles."""

import re


def response(gate, method, key, *, condition=None, denied=False):
    event = gate.wait_for(lambda e: e.method == method and e.key == key and e.status is not None
                          and (condition is None or e.condition == condition))
    event.report()
    assert event.request_id, key
    if condition:
        assert event.precondition and (condition != "if-none-match" or event.precondition == "*"), key
    if denied:
        assert (event.status, event.error_code) == (403, "AccessDenied"), (key, event.status, event.error_code)
    else:
        assert 200 <= event.status < 300, (key, event.status, event.error_code)
    return event


def control(j, name):
    return f"{j.prefix}/__cluster/{name}"


def boot(j, owner, role="serve"):
    previous = j.read_control("state.json")["admission_stamp"]
    existing = j.read_control("operations.json")
    server = j.start(owner, role=role, recorded=False)
    server.ready()
    lock = j.read_control("lock.json")
    assert lock["version"] == 3 and "release_id" not in lock, lock
    assert lock["lock_id"] != previous["lock_id"]
    stamp = {"lock_id": lock["lock_id"], "generation": previous["generation"] + 1}
    assert j.read_control("state.json")["admission_stamp"] == stamp
    assert j.read_control("operations.json")["admission_stamp"] == stamp
    gate = j.gate(owner)
    response(gate, "PUT", control(j, "state.json"), condition="if-match")
    condition = "if-none-match" if existing is None else "if-match"
    response(gate, "PUT", control(j, "operations.json"), condition=condition)
    return server, lock["lock_id"]


def beat(directory, seq):
    return f"{directory}/beat-{seq:020}.json"


def check_shutdown(aws, j, owner, server, lock_id, *, denied=False):
    gate = j.gate(owner)
    directory = control(j, f"lease/{lock_id}")
    # Wait for the successor beat after a failed prune, and independently read
    # the affected key. An acknowledged beat alone cannot prove a delete.
    response(gate, "PUT", beat(directory, 2), condition="if-none-match")
    oldest = beat(directory, 0)
    prune = gate.wait_for(lambda e: e.status is not None and oldest in e.delete_keys)
    prune.report()
    assert prune.request_id, oldest
    # DeleteObjects can acknowledge the batch with 200 and refuse this key
    # in its XML. A transport-level 200 alone cannot establish permission.
    per_key = dict(prune.delete_errors).get(oldest)
    if denied:
        assert ((prune.status, prune.error_code) == (403, "AccessDenied")
                or (prune.status, per_key) == (200, "AccessDenied")), oldest
    else:
        assert 200 <= prune.status < 300 and not per_key, oldest
    if denied:
        response(gate, "PUT", beat(directory, 3), condition="if-none-match")
    assert aws.get_json(beat(directory, 0)) == ({"seq": 0} if denied else None)
    offset = len(gate.events())
    server.stop()
    lock = j.read_control("lock.json")
    assert lock["version"] == 2 and lock["lock_id"] == lock_id and lock["release_id"], lock
    release = [e for e in gate.events()[offset:] if e.key == control(j, "lock.json") and e.method == "PUT"]
    assert any(e.condition == "if-match" and e.precondition and e.status == 200 for e in release), lock_id
    for event in release:
        event.report()
    remaining = aws.keys(directory)
    if denied:
        assert beat(directory, 0) in remaining and beat(directory, 3) in remaining, remaining
        assert "could not remove a released lease's heartbeats" in server.logs()
    else:
        assert not remaining, remaining


def clean_boot(aws, j):
    assert j.read_control("operations.json") is None, "trial must start before the first serving admission"
    a, first = boot(j, "A")
    check_shutdown(aws, j, "A", a, first)
    assert j.read_control("operations.json")["admission_stamp"]["lock_id"] == first
    b, second = boot(j, "B")
    check_shutdown(aws, j, "B", b, second)


def deny_lease_delete(aws, j):
    server, lock_id = boot(j, "A", role="deny_lease_delete")
    check_shutdown(aws, j, "A", server, lock_id, denied=True)


def permission_failure(server, code):
    logs = server.refused(code)
    assert re.search(r"403|forbidden|access.?denied|permission", logs, re.IGNORECASE), code


def deny_supersede(j):
    a, lock_id = boot(j, "A")
    a.kill()
    before = {key: j.read_control(key) for key in ("lock.json", "state.json", "operations.json")}
    b = j.start("B", role="deny_supersede", recorded=False)
    permission_failure(b, "state_lock_error")
    response(j.gate("B"), "PUT", control(j, f"lease/{lock_id}/superseded.json"),
             condition="if-none-match", denied=True)
    assert before == {key: j.read_control(key) for key in before}


def deny_operation_stamp(j):
    a, _ = boot(j, "A")
    a.stop()
    previous = j.read_control("state.json")
    operations = j.read_control("operations.json")
    b = j.start("B", role="deny_operation_stamp", recorded=False)
    permission_failure(b, "cluster_stamp_refused")
    gate = j.gate("B")
    response(gate, "PUT", control(j, "state.json"), condition="if-match")
    response(gate, "PUT", control(j, "operations.json"), condition="if-match", denied=True)
    lock = j.read_control("lock.json")
    stamp = {"lock_id": lock["lock_id"], "generation": previous["admission_stamp"]["generation"] + 1}
    assert "release_id" not in lock and stamp["lock_id"] != previous["admission_stamp"]["lock_id"]
    assert j.read_control("state.json") == dict(previous, admission_stamp=stamp)
    assert j.read_control("operations.json") == operations


def run(aws, journey_factory):
    completed = []
    for name, trial in (
        ("iam-boot", lambda j: clean_boot(aws, j)),
        ("iam-deny-lease-delete", lambda j: deny_lease_delete(aws, j)),
        ("iam-deny-supersede", deny_supersede),
        ("iam-deny-operation-stamp", deny_operation_stamp),
    ):
        with journey_factory(name) as journey:
            trial(journey)
        completed.append(name)
        print(f"PASS {name}", flush=True)
    return completed

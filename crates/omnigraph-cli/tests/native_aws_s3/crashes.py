"""AWS takeover trials. Each case starts with a freshly deployed, stopped cluster."""

from concurrent.futures import ThreadPoolExecutor
import http.client

from journey import ulid


GRAPH = "/graphs/knowledge"


def aws_result(event, *, loses=False):
    """An HTTP outcome counts only when S3 answered the conditional PUT."""
    assert event.method == "PUT" and event.condition in ("if-match", "if-none-match")
    assert event.precondition and event.request_id, (event.key, event.status)
    event.report()
    if loses:
        assert (event.status, event.error_code) == (412, "PreconditionFailed"), event.key
    else:
        assert 200 <= event.status < 300, (event.key, event.status, event.error_code)


def control_key(j, name):
    return f"{j.prefix}/__cluster/{name}"


def control_writes(j, owner, name):
    key = control_key(j, name)
    return [event for event in j.gate(owner).events()
            if event.method == "PUT" and event.key == key]


def initial_owner(j):
    server = j.start("A")
    server.ready()
    state = j.read_control("state.json")
    stamp = state["admission_stamp"]
    assert stamp["generation"] == j.seed_stamp["generation"] + 1
    assert stamp["lock_id"] != j.seed_stamp["lock_id"]
    assert j.read_control("lock.json")["lock_id"] == stamp["lock_id"]
    assert j.read_control("operations.json")["admission_stamp"] == stamp
    return server, state


def kill_with_request_held(server, hold, invoke):
    # Keep the client task alive until the process has died, so dropping the
    # client's connection cannot be the event that interrupts the submission.
    with ThreadPoolExecutor(max_workers=1) as pool:
        reply = pool.submit(invoke)
        try:
            captured = hold.wait()
            assert not reply.done(), "server answered before publishing its held PUT"
        finally:
            server.kill()
        try:
            reply.result(timeout=30)
        except (ConnectionError, http.client.IncompleteRead):
            # The held request below, its AWS result and the durable readback
            # supply the evidence. The severed HTTP connection supplies none.
            pass
        else:
            raise AssertionError("killed server acknowledged a held publication")
    return captured


def insert(server, name, branch="main"):
    return server.request("POST", GRAPH + "/mutate", {
        "query": "query add($name: String) { insert Person { name: $name } }",
        "name": "add", "params": {"name": name}, "branch": branch,
    })


def names(server, branch="main", *, snapshot=None):
    target = {"snapshot": snapshot} if snapshot is not None else {"branch": branch}
    result = server.request("POST", GRAPH + "/query", {
        "query": "query names() { match { $p: Person } return { $p.name } }",
        "name": "names", **target,
    })
    assert result["row_count"] == len(result["rows"])
    return sorted(row["p.name"] for row in result["rows"])


def history(server, branch="main"):
    result = server.request("GET", f"{GRAPH}/commits?branch={branch}&limit=100")
    commits = result["commits"]
    assert not result.get("next_page_token"), "the fixture's whole history must fit in one page"
    assert result["head_commit_id"] == commits[0]["graph_commit_id"]
    return commits


def branch_publication(j, late_wins):
    a, state = initial_owner(j)
    insert(a, "main-acknowledged")
    a.request("POST", GRAPH + "/branches", {"name": "peer", "from": "main"})
    insert(a, "peer-acknowledged", "peer")
    original_main = history(a)
    original_peer = history(a, "peer")
    assert names(a) == ["main-acknowledged"]
    assert names(a, "peer") == ["main-acknowledged", "peer-acknowledged"]

    root = state["applied_revision"]["graph_roots"]["knowledge"]
    manifest_dir = f"{j.prefix}/graphs/{root}/__manifest/_versions/"
    pending = j.gate("A").hold("PUT", manifest_dir, manifest=True, condition="if-none-match")
    captured = kill_with_request_held(a, pending, lambda: insert(a, "delayed"))
    assert captured.precondition == "*"
    if late_wins:
        # The successor has acquired the normal lease and stamped both controls,
        # but cannot open the graph until this reply reaches the server.
        stamped = j.gate("B").hold("PUT", control_key(j, "operations.json"),
                                   after=True, condition="if-match")
    b = j.start("B")
    if late_wins:
        aws_result(stamped.wait())
        aws_result(pending.release())
        stamped.release()
    b.ready()
    if not late_wins:
        # Readiness follows B's claim; it must have won the exact manifest key.
        claims = [e for e in j.gate("B").events() if e.method == "PUT" and e.key == captured.key]
        assert len(claims) == 1, "successor did not take the pending manifest version"
        aws_result(claims[0])
        aws_result(pending.release(), loses=True)

    rows = names(b)  # B's first authenticated graph read
    observed = history(b)
    if late_wins:
        assert rows == ["delayed", "main-acknowledged"]
        head = observed[0]
        assert observed[1:] == original_main
        assert head["parent_commit_id"] == original_main[0]["graph_commit_id"]
        assert sum(c["graph_commit_id"] == head["graph_commit_id"] for c in observed) == 1
        assert names(b, snapshot=head["graph_commit_id"]) == rows
    else:
        assert rows == ["main-acknowledged"]
        assert observed == original_main
    assert history(b, "peer") == original_peer
    assert names(b, "peer") == ["main-acknowledged", "peer-acknowledged"]
    successor = insert(b, "successor")["commit"]
    assert successor["parent_commit_id"] == observed[0]["graph_commit_id"]
    assert history(b)[1:] == observed
    assert names(b) == sorted(rows + ["successor"])


def deployment_acceptance(j, late_wins):
    a, original = initial_owner(j)
    candidate = j.deploy_body(a)
    did = candidate["deployment_id"]
    key = control_key(j, "state.json")
    pending = j.gate("A").hold("PUT", key, condition="if-match")
    captured = kill_with_request_held(
        a, pending, lambda: a.request("POST", "/cluster/deployments", candidate),
    )
    intent = captured.request_json["outstanding"]
    assert intent["id"] == did
    digest = intent["input_digest"]
    input_key = f"{j.prefix}/__cluster/resources/deployment/{digest}.json"
    assert j.aws.get_json(input_key) == candidate["deployment"]

    if late_wins:
        stamp = j.gate("B").hold("PUT", key, condition="if-match")
    b = j.start("B")
    if late_wins:
        attempt = stamp.wait()
        assert attempt.precondition == captured.precondition
        # A's client and server have been reaped. Once this delivery has
        # completed no A-side writer can race the exact-ID reconciliation.
        aws_result(pending.release())
        aws_result(stamp.release(), loses=True)
        b.refused("cluster_deployment_outstanding")
        state = j.read_control("state.json")
        assert state["outstanding"] == intent
        assert state["admission_stamp"] == original["admission_stamp"]
        lock = j.read_control("lock.json")
        assert lock["lock_id"] != original["admission_stamp"]["lock_id"]
        receipt = j.reconcile(did, None if lock.get("release_id") else lock["lock_id"])
        assert receipt["status"] == "complete" and receipt["result"]["id"] == did
        assert receipt["result"]["input_digest"] == digest
        assert not receipt["result"]["converged"]
        assert receipt["result"]["graphs"] == {"knowledge": {"outcome": "not_attempted"}}
        # The reconciler has exited, deliberately retaining its own unleased
        # admission. Check the exact terminal result and its owner's identity
        # before retiring that lock and starting the next server.
        settled = j.read_control("state.json")
        assert not settled.get("outstanding")
        assert [r for r in settled["deployment_results"] if r["id"] == did] == [receipt["result"]]
        recovery_lock = settled["admission_stamp"]["lock_id"]
        assert recovery_lock != lock["lock_id"]
        j.unlock_quiescent(recovery_lock)
        successor = j.start("C")
        successor.ready()
        assert j.aws.get_json(input_key) == candidate["deployment"]
        lookup = successor.request("GET", f"/cluster/deployments/{did}")
        assert lookup["deployment"] == receipt
        assert not lookup["in_progress"]
    else:
        b.ready()
        aws_result(pending.release(), loses=True)
        state = j.read_control("state.json")
        assert not state.get("outstanding")
        assert state["deployment_results"] == original["deployment_results"]
        assert state["state_revision"] == original["state_revision"]
        lookup = b.request("GET", f"/cluster/deployments/{did}")
        assert lookup["deployment"]["status"] == "not_recorded", lookup
        successor = b
    insert(successor, "after-deployment")
    assert names(successor) == ["after-deployment"]


def operation_ids(record):
    # The same ID can survive a later transition to unresolved or terminal;
    # count across all three persisted collections before invoking any lookup.
    return [op["operation_id"] for op in (
        *record.get("active", {}).values(), *record.get("unresolved", []),
        *record.get("terminal", []),
    )]


def between_stamps(j, late_wins):
    a, original = initial_owner(j)
    a_stamp = original["admission_stamp"]
    op_id = ulid()
    key = control_key(j, "operations.json")
    pending = j.gate("A").hold("PUT", key, condition="if-match")
    captured = kill_with_request_held(a, pending, lambda: a.request(
        "POST", GRAPH + "/operations/optimize", {"operation_id": op_id},
    ))
    assert operation_ids(captured.request_json).count(op_id) == 1
    assert captured.request_json["admission_stamp"] == a_stamp

    ledger = j.gate("B").hold("PUT", control_key(j, "state.json"), after=True, condition="if-match")
    b = j.start("B")
    aws_result(ledger.wait())
    b.kill()
    ledger.release()
    intermediate = j.read_control("state.json")
    b_stamp = intermediate["admission_stamp"]
    assert b_stamp["generation"] == a_stamp["generation"] + 1
    assert b_stamp["lock_id"] != a_stamp["lock_id"]
    assert j.read_control("lock.json")["lock_id"] == b_stamp["lock_id"]
    assert not control_writes(j, "B", "operations.json"), "B submitted an operation PUT"
    old_record = j.read_control("operations.json")
    assert old_record["admission_stamp"] == a_stamp and op_id not in operation_ids(old_record)

    if late_wins:
        stamping = j.gate("C").hold("PUT", key, condition="if-match")
    c = j.start("C")
    if late_wins:
        stale = stamping.wait()
        assert stale.precondition == captured.precondition
        assert stale.request_json["admission_stamp"] == j.read_control("state.json")["admission_stamp"]
        assert op_id not in operation_ids(stale.request_json)
        aws_result(pending.release())
        aws_result(stamping.release(), loses=True)
    c.ready()
    if not late_wins:
        aws_result(pending.release(), loses=True)
    final = j.read_control("state.json")
    record = j.read_control("operations.json")
    c_stamp = final["admission_stamp"]
    assert c_stamp["generation"] == a_stamp["generation"] + 2
    assert len({s["lock_id"] for s in [a_stamp, b_stamp, c_stamp]}) == 3
    assert j.read_control("lock.json")["lock_id"] == c_stamp["lock_id"]
    assert record["admission_stamp"] == c_stamp
    assert operation_ids(record).count(op_id) == int(late_wins)
    for state in (intermediate, final):
        assert state["deployment_results"] == original["deployment_results"]
        assert state["state_revision"] == original["state_revision"]
    attempts = control_writes(j, "C", "operations.json")
    assert [e.status for e in attempts] == ([412, 200] if late_wins else [200])
    if late_wins:
        assert attempts[0].precondition != attempts[1].precondition
    aws_result(attempts[-1])
    winning_record = captured.request_json if late_wins else old_record
    assert attempts[-1].request_json == {**winning_record, "admission_stamp": c_stamp}
    insert(c, "after-crash")
    assert names(c) == ["after-crash"]


CRASH_CASES = {
    "between-stamps": between_stamps,
    "branch-publication": branch_publication,
    "deployment-acceptance": deployment_acceptance,
}

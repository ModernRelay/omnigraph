#!/usr/bin/env python3
"""Measure what one omnigraph-server does while an index build runs beside
point reads: the checked-in instrument for the compute classes
(docs/user/operations/compute-admission.md). It is evidence, never a CI gate:
wall time and CPU depend on the host.

  scripts/measure-compute-classes.py prepare --dir DIR [--rows N] [--dim D]
  scripts/measure-compute-classes.py run --dir DIR --label L [--clients C]
        [--baseline-seconds S] [--env NAME=VALUE ...]

`prepare` builds a one-graph cluster of N rows that declare a scalar, a
full-text and a vector index and have none built (needs the `omnigraph`
binary), so the first `optimize` builds all three. `run` starts
`omnigraph-server` with the operation routes on and the given environment,
drives C closed-loop clients that each read one row by key, and prints three
windows: reads alone; reads while an `optimize` builds the indexes; and, when
`--export` is given, reads while one export streams.
Each window reports reads answered and refused, p50 and p99 read latency, and
the process's average cores (process CPU seconds over wall seconds, from
/proc). The optimize's own record gives its queue and compute time.

The binaries default to target/release; set OMNIGRAPH_BIN_DIR for another
build (the "before" run uses the binaries of the commit without the classes).
"""
import argparse
import json
import os
import random
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

BIN = os.environ.get("OMNIGRAPH_BIN_DIR", "target/release")
HTTP_CONTRACT = "0.14"
TOKEN = "op-secret"
POOL_VARIABLES = (
    "OMNIGRAPH_CPU_CORES",
    "OMNIGRAPH_CPU_CLAIM_CORES",
    "OMNIGRAPH_BATCH_CPU_CLAIM_CORES",
    "TOKIO_WORKER_THREADS",
    "LANCE_CPU_THREADS",
    "LANCE_IO_THREADS",
    "LANCE_IO_CORE_RESERVATION",
    "RAYON_NUM_THREADS",
    "OMNIGRAPH_MAINTENANCE_CONCURRENCY",
    "OMNIGRAPH_LOAD_CONCURRENCY",
)
POLICY = """version: 1
groups:
  operators: [operator]
rules:
  - id: all
    allow:
      actors: { group: operators }
      actions: [maintain, read, export, change]
      branch_scope: any
"""
READ = "query one($s: String) { match { $d: Doc $d.slug = $s } return { $d.score } }"


def schema(dim):
    return (
        "node Doc {\n  slug: String @key\n  body: String @index\n"
        f"  score: I64 @index\n  emb: Vector({dim}) @index\n}}\n"
    )


def env_for(directory):
    env = dict(os.environ, OMNIGRAPH_HOME=os.path.join(directory, "home"))
    for name in POOL_VARIABLES:
        env.pop(name, None)
    return env


def prepare(args):
    directory = os.path.abspath(args.dir)
    config = os.path.join(directory, "config")
    os.makedirs(config, exist_ok=True)
    with open(os.path.join(config, "docs.pg"), "w") as f:
        f.write(schema(args.dim))
    with open(os.path.join(config, "policy.yaml"), "w") as f:
        f.write(POLICY)
    with open(os.path.join(config, "cluster.yaml"), "w") as f:
        f.write(
            "version: 1\nmetadata:\n  name: bench\ngraphs:\n  docs:\n    schema: docs.pg\n"
            "policies:\n  access:\n    file: policy.yaml\n    applies_to: [docs]\n"
        )
    data = os.path.join(directory, "data")
    os.makedirs(data, exist_ok=True)
    env = env_for(directory)
    cli = os.path.join(BIN, "omnigraph")
    subprocess.run([cli, "cluster", "apply", "--target", data, "--config", config, "--as", "act-bench"],
                   env=env, check=True, stdout=subprocess.DEVNULL)
    graph = next(os.path.join(data, "graphs", g) for g in os.listdir(os.path.join(data, "graphs")))
    rows = os.path.join(directory, "rows.jsonl")
    rng = random.Random(1)
    words = [f"w{i}" for i in range(2000)]
    with open(rows, "w") as f:
        for i in range(args.rows):
            f.write(json.dumps({"type": "Doc", "data": {
                "slug": f"d{i}", "score": rng.randint(0, 1000),
                "body": " ".join(rng.choice(words) for _ in range(12)),
                "emb": [round(rng.random(), 4) for _ in range(args.dim)]}}) + "\n")
    load_env = dict(env, OMNIGRAPH_WRITE_MAX_BYTES="4294967296", OMNIGRAPH_QUERY_MEMORY_BYTES="2147483648",
                    OMNIGRAPH_LOAD_SOURCE_MAX_BYTES="4294967296")
    done = subprocess.run([cli, "load", "--data", rows, "--mode", "overwrite", "--target", graph, "--as", "operator"],
                          env=load_env, check=True, capture_output=True, text=True)
    lock = [w for w in done.stdout.split() + done.stderr.split() if w.startswith("lock_id=")]
    if lock:  # the direct load retains the cluster admission; the server needs it free
        subprocess.run([cli, "cluster", "force-unlock", "--target", data, lock[0].split("=")[1].rstrip(".")],
                       env=env, check=True, stdout=subprocess.DEVNULL)
    print(f"prepared {args.rows} rows of dimension {args.dim} in {graph}")


def call(method, url, body=None, timeout=300):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        url, data, {"content-type": "application/json", "omnigraph-http-api": HTTP_CONTRACT,
                    "authorization": f"Bearer {TOKEN}"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def proc_cpu(pid):
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    ticks = os.sysconf("SC_CLK_TCK")
    return (int(fields[11]) + int(fields[12])) / ticks, int(fields[17])


def percentile(values, q):
    if not values:
        return float("nan")
    values = sorted(values)
    return values[min(len(values) - 1, int(q * len(values)))]


class Readers:
    """Closed-loop clients that each read one row by key."""

    def __init__(self, url, clients, rows):
        self.url, self.rows = url, rows
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.samples = []  # (latency seconds, status)
        self.threads = [threading.Thread(target=self.loop, args=(i,)) for i in range(clients)]
        for t in self.threads:
            t.start()

    def loop(self, seed):
        rng = random.Random(seed)
        while not self.stop.is_set():
            body = {"query": READ, "name": "one", "params": {"s": f"d{rng.randrange(self.rows)}"}}
            t0 = time.time()
            status, _ = call("POST", self.url, body, timeout=60)
            latency = time.time() - t0
            with self.lock:
                self.samples.append((latency, status))
            if status in (429, 503):
                time.sleep(0.05)  # a refused client backs off before it retries

    def take(self):
        with self.lock:
            samples, self.samples = self.samples, []
        return samples

    def finish(self):
        self.stop.set()
        for t in self.threads:
            t.join()


def report(label, samples, cpu0, cpu1, wall, extra=""):
    ok = [lat for lat, status in samples if status == 200]
    refused = sum(1 for _, status in samples if status in (429, 503))
    other = len(samples) - len(ok) - refused
    print(f"  {label:34s} reads ok={len(ok):6d} refused={refused:5d} other={other} "
          f"p50={percentile(ok, .5) * 1000:7.1f}ms p99={percentile(ok, .99) * 1000:8.1f}ms "
          f"avg_cores={(cpu1 - cpu0) / wall:5.2f} wall={wall:5.1f}s{extra}")
    sys.stdout.flush()


def window(server, readers, action):
    """Run `action` (None: sleep) while the readers run; return samples and cores."""
    readers.take()
    cpu0, _ = proc_cpu(server.pid)
    t0 = time.time()
    result = action()
    wall = time.time() - t0
    cpu1, _ = proc_cpu(server.pid)
    return readers.take(), cpu0, cpu1, wall, result


def optimize_and_wait(base, op_id, export_thread=None):
    status, accepted = call("POST", f"{base}/graphs/docs/operations/optimize", {"operation_id": op_id})
    if status not in (200, 202):
        return {"state": f"submit {status}", "error": accepted[:200].decode(errors="replace")}
    while True:
        status, found = call("GET", f"{base}/graphs/docs/operations/{op_id}")
        record = json.loads(found)["operation"]
        if record["state"] not in ("accepted", "running", "publishing"):
            return record
        time.sleep(0.2)


def run(args):
    directory = os.path.abspath(args.dir)
    env = env_for(directory)
    env["OMNIGRAPH_OPERATION_ROUTES"] = "true"
    env["OMNIGRAPH_SERVER_BEARER_TOKENS_JSON"] = json.dumps({"operator": TOKEN})
    for assignment in args.env:
        name, value = assignment.split("=", 1)
        env[name] = value
    # An index build is a once-only change to the data: work on a copy.
    work = os.path.join(directory, f"work-{os.getpid()}")
    subprocess.run(["cp", "-a", os.path.join(directory, "data"), work], check=True)
    port = 18000 + os.getpid() % 1000
    server = subprocess.Popen(
        [os.path.join(BIN, "omnigraph-server"), "--cluster", work, "--bind", f"127.0.0.1:{port}"],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    base = f"http://127.0.0.1:{port}"
    ready = None
    for _ in range(300):
        if server.poll() is not None:
            sys.exit(f"server exited: {server.stderr.read()[-800:]}")
        try:
            with urllib.request.urlopen(base + "/readyz", timeout=2) as response:
                ready = json.load(response)
            if ready.get("ready"):
                break
        except (urllib.error.URLError, OSError):
            pass
        time.sleep(0.1)
    else:
        server.kill()
        sys.exit("server never became ready")
    resources = (ready or {}).get("resources") or {}
    budget = resources.get("cpu_cores") or {}
    configured = budget.get("capacity") if budget.get("source") == "configured" else None
    print(f"{args.label}: cpu_claim_cores={(resources.get('cpu_claim_cores') or {}).get('capacity')} "
          f"batch_cpu_claim_cores={(resources.get('batch_cpu_claim_cores') or {}).get('capacity')} "
          f"cpu_cores={configured} clients={args.clients}")
    url = base + "/graphs/docs/query"
    call("POST", url, {"query": READ, "name": "one", "params": {"s": "d1"}})  # warm
    # Build the declared indexes once, then append rows that no index covers, so
    # the measured optimize rebuilds them whole: the build that costs the most.
    first = optimize_and_wait(base, "01JC0000000000000000000A00")
    assert first.get("state") == "succeeded", first
    extra = max(1, min(args.rows // 5, 8_000))
    rng = random.Random(7)
    lines = [json.dumps({"type": "Doc", "data": {
        "slug": f"d{args.rows + i}", "score": rng.randint(0, 1000), "body": "fresh " * 6,
        "emb": [round(rng.random(), 4) for _ in range(args.dim)]}}) for i in range(extra)]
    status, body = call("POST", f"{base}/graphs/docs/load",
                        {"branch": "main", "mode": "merge", "data": "\n".join(lines)})
    assert status == 200, (status, body[:300])
    readers = Readers(url, args.clients, args.rows)
    try:
        samples, c0, c1, wall, _ = window(server, readers, lambda: time.sleep(args.baseline_seconds))
        report("reads alone", samples, c0, c1, wall)

        record = {}

        def build():
            record.update(optimize_and_wait(base, "01JC0000000000000000000A01"))

        samples, c0, c1, wall, _ = window(server, readers, lambda: (build(), None)[1])
        timings = record.get("timings") or {}
        report("reads while optimize builds indexes", samples, c0, c1, wall,
               f" optimize={record.get('state')} queued_ms={timings.get('queued_ms')} "
               f"compute_ms={timings.get('compute_ms')}")
        tables = [(t.get("type_key"), t.get("outcome"), t.get("reason"), t.get("duration_ms"))
                  for t in (record.get("outcome") or {}).get("datasets", [])]
        print(f"  optimize tables: {tables}")
        if record.get("state") != "succeeded":
            print(f"  optimize record: {json.dumps(record)[:400]}")

        if args.export:
            outcomes = []

            def export():
                status, body = call("POST", f"{base}/graphs/docs/export", {"branch": "main"})
                outcomes.append((status, len(body)))

            samples, c0, c1, wall, _ = window(server, readers, export)
            report("reads while one export streams", samples, c0, c1, wall,
                   f" export={outcomes}")
    finally:
        readers.finish()
        server.terminate()
        server.wait(timeout=120)
        subprocess.run(["rm", "-rf", work])


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--dir", required=True)
    p.add_argument("--rows", type=int, default=300_000)
    p.add_argument("--dim", type=int, default=64)
    p.set_defaults(handler=prepare)
    r = sub.add_parser("run")
    r.add_argument("--dir", required=True)
    r.add_argument("--label", default="run")
    r.add_argument("--clients", type=int, default=8)
    r.add_argument("--rows", type=int, default=300_000)
    r.add_argument("--dim", type=int, default=64)
    r.add_argument("--baseline-seconds", type=float, default=8)
    r.add_argument("--export", action="store_true", help="also run one export beside the readers")
    r.add_argument("--env", action="append", default=[], metavar="NAME=VALUE")
    r.set_defaults(handler=run)
    args = parser.parse_args()
    args.handler(args)


if __name__ == "__main__":
    main()

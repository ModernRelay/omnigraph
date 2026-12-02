#!/usr/bin/env python3
"""Measure the threads and cores one omnigraph-server process uses under
concurrent full-scan clients: the checked-in instrument for the process CPU
budget (docs/user/operations/cpu-budget.md, issue 1608).

It is evidence, never a CI gate: wall time and CPU depend on the host.

  scripts/measure-cpu-budget.py prepare --dir DIR [--rows N]
  scripts/measure-cpu-budget.py run --dir DIR --label L [--clients C]
        [--seconds S] [--env NAME=VALUE ...]

`prepare` builds a one-graph cluster of N unindexed rows under DIR (needs the
`omnigraph` binary). `run` starts `omnigraph-server` on it with the given
environment, drives C clients that each loop on a full-scan query for S
seconds, and prints one line: queries completed and refused, average cores
(process CPU seconds over wall seconds, from /proc), peak threads, and the
budget the server reported on /readyz. The binaries default to
target/debug; set OMNIGRAPH_BIN_DIR for another build.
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

BIN = os.environ.get("OMNIGRAPH_BIN_DIR", "target/debug")


def http_contract():
    """The `Omnigraph-Http-Api` value the built CLI sends: its one source."""
    out = subprocess.run([os.path.join(BIN, "omnigraph"), "version", "--json"],
                         check=True, capture_output=True, text=True).stdout
    return json.loads(out)["http_contract"]


HTTP_CONTRACT = http_contract()
POOL_VARIABLES = (
    "OMNIGRAPH_CPU_THREADS",
    "TOKIO_WORKER_THREADS",
    "LANCE_CPU_THREADS",
    "LANCE_IO_THREADS",
    "LANCE_IO_CORE_RESERVATION",
    "RAYON_NUM_THREADS",
    "OMNIGRAPH_MAINTENANCE_CONCURRENCY",
    "OMNIGRAPH_LOAD_CONCURRENCY",
)
SCHEMA = "node Doc {\n  slug: String @key\n  title: String\n  body: String\n  score: I64\n}\n"
QUERY = (
    "query scan($t: String) { match { $d: Doc $d.body contains $t } "
    "return { count($d) as n } }"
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
        f.write(SCHEMA)
    with open(os.path.join(config, "cluster.yaml"), "w") as f:
        f.write("version: 1\nmetadata:\n  name: bench\ngraphs:\n  docs:\n    schema: docs.pg\n")
    data = os.path.join(directory, "data")
    os.makedirs(data, exist_ok=True)
    env = env_for(directory)
    cli = os.path.join(BIN, "omnigraph")
    subprocess.run([cli, "cluster", "apply", "--target", data, "--config", config, "--as", "act-bench"],
                   env=env, check=True, stdout=subprocess.DEVNULL)
    graph = next(os.path.join(data, "graphs", g) for g in os.listdir(os.path.join(data, "graphs")))
    rows = os.path.join(directory, "rows.jsonl")
    random.seed(1)
    with open(rows, "w") as f:
        for i in range(args.rows):
            f.write(json.dumps({"type": "Doc", "data": {
                "slug": f"d{i}", "title": f"title {i % 977}",
                "body": "x" * 60 + str(i), "score": random.randint(0, 1000)}}) + "\n")
    load_env = dict(env, OMNIGRAPH_WRITE_MAX_BYTES="2147483648", OMNIGRAPH_QUERY_MEMORY_BYTES="2147483648")
    done = subprocess.run([cli, "load", "--data", rows, "--mode", "overwrite", "--target", graph],
                          env=load_env, check=True, capture_output=True, text=True)
    lock = [w for w in done.stdout.split() + done.stderr.split() if w.startswith("lock_id=")]
    if lock:  # the direct load retains the cluster admission; the server needs it free
        subprocess.run([cli, "cluster", "force-unlock", "--target", data, lock[0].split("=")[1].rstrip(".")],
                       env=env, check=True, stdout=subprocess.DEVNULL)
    print(f"prepared {args.rows} rows in {graph}")


def post(url, body):
    request = urllib.request.Request(
        url, json.dumps(body).encode(),
        {"content-type": "application/json", "omnigraph-http-api": HTTP_CONTRACT})
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            response.read()
            return response.status
    except urllib.error.HTTPError as error:
        return error.code


def proc_cpu(pid):
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    ticks = os.sysconf("SC_CLK_TCK")
    return (int(fields[11]) + int(fields[12])) / ticks, int(fields[17])


def thread_cpu(pid):
    """CPU seconds and live thread count by thread name, from /proc/PID/task."""
    ticks = os.sysconf("SC_CLK_TCK")
    cpu, count = {}, {}
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            with open(f"/proc/{pid}/task/{tid}/stat") as f:
                text = f.read()
        except OSError:
            continue
        name = text[text.index("(") + 1:text.rindex(")")]
        name = name.rstrip("0123456789-_ ") or name
        fields = text.rsplit(")", 1)[1].split()
        cpu[name] = cpu.get(name, 0.0) + (int(fields[11]) + int(fields[12])) / ticks
        count[name] = count.get(name, 0) + 1
    return cpu, count


def run(args):
    directory = os.path.abspath(args.dir)
    env = env_for(directory)
    env["OMNIGRAPH_ALLOW_READS_WITHOUT_POLICY"] = "1"
    for assignment in args.env:
        name, value = assignment.split("=", 1)
        env[name] = value
    port = 18000 + os.getpid() % 1000
    server = subprocess.Popen(
        [os.path.join(BIN, "omnigraph-server"), "--cluster", os.path.join(directory, "data"),
         "--bind", f"127.0.0.1:{port}", "--unauthenticated"],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    base = f"http://127.0.0.1:{port}"
    ready = None
    for _ in range(200):
        if server.poll() is not None:
            sys.exit(f"server exited: {server.stderr.read()[-600:]}")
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
    body = {"query": QUERY, "name": "scan", "params": {"t": "xx9"}}
    url = base + "/graphs/docs/query"
    post(url, body)  # warm: open the dataset, fill caches
    deadline = time.time() + args.seconds
    counts = {"ok": 0, "refused": 0, "error": 0}
    lock = threading.Lock()

    def client():
        while time.time() < deadline:
            status = post(url, body)
            with lock:
                key = "ok" if status == 200 else "refused" if status in (413, 429, 503) else "error"
                counts[key] += 1
            if key == "refused":
                time.sleep(0.05)  # a refused client backs off before it retries

    cpu0, _ = proc_cpu(server.pid)
    by_name0, _ = thread_cpu(server.pid)
    t0 = time.time()
    clients = [threading.Thread(target=client) for _ in range(args.clients)]
    for c in clients:
        c.start()
    peak = 0
    peak_by_name = {}
    while any(c.is_alive() for c in clients):
        peak = max(peak, proc_cpu(server.pid)[1])
        if args.breakdown:
            for name, n in thread_cpu(server.pid)[1].items():
                peak_by_name[name] = max(peak_by_name.get(name, 0), n)
        time.sleep(0.05)
    wall = time.time() - t0
    cpu1, _ = proc_cpu(server.pid)
    by_name1, _ = thread_cpu(server.pid)
    with urllib.request.urlopen(base + "/readyz", timeout=5) as response:
        budget = json.load(response).get("cpu_budget")
    server.terminate()
    server.wait(timeout=60)
    cores = (cpu1 - cpu0) / wall
    pools = {p["pool"]: p.get("threads") for p in (budget or {}).get("pools", [])}
    print(f"{args.label:34s} clients={args.clients:2d} ok={counts['ok']:4d} refused={counts['refused']:4d} "
          f"error={counts['error']} qps={counts['ok'] / wall:6.1f} avg_cores={cores:5.2f} "
          f"peak_threads={peak:3d} budget={(budget or {}).get('cpu_threads')} pools={pools}")
    if args.breakdown:
        report_breakdown(by_name0, by_name1, wall, peak_by_name)


def report_breakdown(by_name0, by_name1, wall, peak_by_name):
    rows = sorted(((by_name1.get(n, 0) - by_name0.get(n, 0)) / wall, n) for n in by_name1)
    for cores, name in reversed(rows):
        if cores >= 0.05:
            print(f"    {cores:6.2f} cores  {name:28s} peak {peak_by_name.get(name, 0)} threads")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--dir", required=True)
    p.add_argument("--rows", type=int, default=1_500_000)
    p.set_defaults(handler=prepare)
    r = sub.add_parser("run")
    r.add_argument("--dir", required=True)
    r.add_argument("--label", default="run")
    r.add_argument("--clients", type=int, default=12)
    r.add_argument("--seconds", type=float, default=10)
    r.add_argument("--breakdown", action="store_true", help="CPU cores by thread name")
    r.add_argument("--env", action="append", default=[], metavar="NAME=VALUE")
    r.set_defaults(handler=run)
    args = parser.parse_args()
    args.handler(args)


if __name__ == "__main__":
    main()

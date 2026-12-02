#!/usr/bin/env python3
"""Cold-agent evaluation of the omnigraph skill.

Each task in tasks/*.toml gives an agent that has never seen Omnigraph a job on a
small graph (or none), then checks the graph and the agent's files with the real
CLI. Agents get the skill the way they do in the field, from
`omnigraph skill show [<path>]`; nothing is installed. Two setups ("arms"):

  bare  `omnigraph skill` is refused: only --help and error messages (the control)
  cli   `omnigraph skill show|export` answers

`--skill-dir` makes `omnigraph skill` serve that directory instead of the
binary's built-in copy, so a rewritten skill is tested without rebuilding the
CLI. The report counts which skill files agents fetched and how they read them
(whole, `head -N`, `grep`), which is what progressive disclosure has to serve.

Every run gets an empty HOME and an empty Claude config directory, and on macOS
runs inside sandbox-exec with the user's home unreadable, so no user memory,
skills, plugins, Omnigraph operator config or local checkouts reach the agent.

  python3 run.py validate                 # reference solutions must pass every check
  python3 run.py run --repeat 2 --parallel 6 [--skill-dir ../../skills/omnigraph]
  python3 run.py report runs/<stamp>      # summary table of a finished run

`run` needs CLAUDE_CODE_OAUTH_TOKEN (from `claude setup-token`) or
ANTHROPIC_API_KEY in the environment, and `omnigraph` and `claude` on PATH.
"""

import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

HERE = Path(__file__).resolve().parent
TASKS = HERE / "tasks"
FIXTURE = HERE / "fixture"
FILES = HERE / "files"
# Whether `omnigraph skill` answers in each arm.
ARMS = {"bare": False, "cli": True}

PREAMBLE_GRAPH = (
    "You are in a project directory that holds an Omnigraph graph at `./graph.omni`. "
    "Omnigraph is a graph database; its `omnigraph` command-line tool is on PATH.\n\n"
)
PREAMBLE_NONE = (
    "You are in a project directory. Omnigraph is a graph database; its `omnigraph` "
    "command-line tool is on PATH.\n\n"
)
EPILOGUE = (
    "\n\nWork only inside this directory. Do not ask questions: make reasonable "
    "choices and finish the task."
)


def load_tasks(names=None):
    tasks = []
    for path in sorted(TASKS.glob("*.toml")):
        task = tomllib.loads(path.read_text())
        task["id"] = path.stem
        task.setdefault("graph", "fixture")
        task.setdefault("target", "./graph.omni")
        task.setdefault("files", [])
        if names is None or task["id"] in names:
            tasks.append(task)
    if names:
        missing = set(names) - {t["id"] for t in tasks}
        if missing:
            sys.exit(f"unknown task(s): {', '.join(sorted(missing))}")
    return tasks


def base_env(home):
    env = {
        "HOME": str(home),
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "LANG": "en_US.UTF-8",
        "TERM": "dumb",
        "NO_COLOR": "1",
    }
    return env


def omnigraph_bin():
    path = shutil.which("omnigraph")
    if not path:
        sys.exit("omnigraph is not on PATH")
    return path


AGENT_OMNIGRAPH = None  # the copy agents run; set by cmd_run outside the user's home


def stage_omnigraph():
    """Copy the CLI outside the user's home, so a sandbox that hides home still runs it."""
    global AGENT_OMNIGRAPH
    dest = Path(tempfile.mkdtemp(prefix="og-eval-bin-")) / "omnigraph"
    if subprocess.run(["cp", "-c", omnigraph_bin(), str(dest)], capture_output=True).returncode:
        shutil.copy2(omnigraph_bin(), dest)  # no clonefile: a full copy
    AGENT_OMNIGRAPH = str(dest)
    return dest.parent


SANDBOX = """(version 1)
(allow default)
(deny file-read* file-write* (subpath "{home}"))
(allow file-read-metadata (literal "/Users") (literal "{home}"))
"""


def sh(cmd, cwd, env, timeout=300):
    return subprocess.run(
        cmd, cwd=cwd, env=env, shell=True, capture_output=True, text=True,
        timeout=timeout, stdin=subprocess.DEVNULL,
    )


def prepare_workspace(task, root):
    """A fresh directory with the task's graph and files; returns (workdir, home)."""
    work = root / "work"
    home = root / "home"
    work.mkdir(parents=True)
    home.mkdir()
    env = base_env(home)
    if task["graph"] == "fixture":
        for step in (
            f"omnigraph init --schema {FIXTURE / 'schema.pg'} ./graph.omni",
            f"omnigraph load --data {FIXTURE / 'seed.jsonl'} --mode overwrite --target ./graph.omni",
        ):
            r = sh(step, work, env)
            if r.returncode:
                raise RuntimeError(f"fixture setup failed: {step}\n{r.stderr}")
    for name in task["files"]:
        shutil.copy(FILES / task["id"] / name, work / name)
    if task.get("setup"):
        r = sh(task["setup"], work, env)
        if r.returncode:
            raise RuntimeError(f"task setup failed:\n{r.stderr}")
    return work, home


def norm(value):
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, list):
        return [norm(v) for v in value]
    return value


def row_key(values):
    return tuple(sorted(json.dumps(norm(v), sort_keys=True) for v in values))


def contains(row, values):
    """Whether a result row holds every expected value; extra columns are allowed."""
    pool = [json.dumps(norm(v), sort_keys=True) for v in row]
    for v in values:
        key = json.dumps(norm(v), sort_keys=True)
        if key not in pool:
            return False
        pool.remove(key)
    return True


def compare(expected, result, ordered):
    columns = result.get("columns", [])
    actual = [[row.get(c) for c in columns if c in row] for row in result.get("rows", [])]
    if len(actual) != len(expected):
        return False, actual
    if ordered:
        return all(contains(a, e) for a, e in zip(actual, expected)), actual
    unused = list(actual)
    for e in expected:
        match = next((a for a in unused if contains(a, e)), None)
        if match is None:
            return False, actual
        unused.remove(match)
    return True, actual


def run_check(check, task, work, env):
    kind = check["run"]
    target = check.get("target", task["target"])
    branch = f" --branch {check['branch']}" if "branch" in check else ""
    if kind == "sh":
        r = sh(check["cmd"], work, env)
        return {"ok": r.returncode == 0, "detail": (r.stdout + r.stderr)[-400:]}
    if kind == "query":
        f = work / check["file"]
        if not f.exists():
            return {"ok": False, "detail": f"{check['file']} was not written"}
        params = json.dumps(check.get("params", {}))
        cmd = (f"omnigraph query {check['query']} --query {check['file']} "
               f"--params '{params}' --target {target}{branch} --format json")
    elif kind == "gq":
        gq_file = work.parent / f"check-{abs(hash(check['gq']))}.gq"
        gq_file.write_text(check["gq"])
        cmd = f"omnigraph query check --query {gq_file} --target {target}{branch} --format json"
    else:
        raise ValueError(f"unknown check kind {kind}")
    r = sh(cmd, work, env)
    if r.returncode:
        return {"ok": False, "detail": r.stderr.strip()[-400:]}
    try:
        result = json.loads(r.stdout)
    except json.JSONDecodeError:
        return {"ok": False, "detail": f"unparseable output: {r.stdout[:200]}"}
    ok, actual = compare(check["rows"], result, check.get("ordered", False))
    return {"ok": ok, "detail": None if ok else f"rows {actual}"}


def run_checks(task, work, home):
    env = base_env(home)
    return [run_check(c, task, work, env) for c in task["checks"]]


# ---------------------------------------------------------------- validate

def cmd_validate(args):
    tasks = load_tasks(args.tasks)
    failed = 0
    for task in tasks:
        with tempfile.TemporaryDirectory(prefix="og-eval-") as tmp:
            work, home = prepare_workspace(task, Path(tmp))
            # A check that an untouched workspace already passes proves nothing.
            untouched = run_checks(task, work, home)
            r = sh(task["solution"], work, base_env(home))
            results = run_checks(task, work, home)
            vacuous = all(c["ok"] for c in untouched)
            ok = r.returncode == 0 and all(c["ok"] for c in results) and not vacuous
            failed += not ok
            print(f"{'ok  ' if ok else 'FAIL'} {task['id']}")
            if vacuous:
                print("     every check already passes before the solution runs")
            if r.returncode:
                print(f"     solution exited {r.returncode}: {r.stderr.strip()[-600:]}")
            for i, c in enumerate(results):
                if not c["ok"]:
                    print(f"     check {i + 1}: {c['detail']}")
    print(f"{len(tasks) - failed}/{len(tasks)} reference solutions pass")
    return 1 if failed else 0


# ---------------------------------------------------------------- run

def stage_skill(args, staged):
    """Copy --skill-dir beside the staged CLI (outside home, so the sandbox can read it)."""
    if not args.skill_dir:
        return None
    src = Path(args.skill_dir).resolve()
    if not (src / "SKILL.md").is_file():
        sys.exit(f"{src} has no SKILL.md")
    dest = staged / "skill"
    shutil.copytree(src, dest, ignore=shutil.ignore_patterns("evals", ".*"))
    return dest


# `omnigraph skill show|export` answered from a directory, as the binary answers
# from its built-in copy: same default path, same error listing the files.
SERVE_SKILL = r"""if [ "$1" = skill ] && { [ "$2" = show ] || [ "$2" = export ]; }; then
  verb=$2; shift 2; arg=
  for a in "$@"; do case "$a" in -*) ;; *) arg=$a ;; esac; done
  if [ "$verb" = show ]; then
    f="$SKILL/${arg:-SKILL.md}"
    if [ -f "$f" ]; then exec cat "$f"; fi
    echo "Error: the skill has no ${arg}; its files: $(cd "$SKILL" && find . -type f | sed 's|^\./||' | sort | paste -sd, - | sed 's/,/, /g')" >&2
    exit 1
  fi
  [ -n "$arg" ] || { echo "error: export needs a directory" >&2; exit 2; }
  mkdir -p "$arg" && cp -R "$SKILL"/. "$arg"/ && echo "exported the omnigraph skill to $arg"
  exit
fi
"""

REFUSE_SKILL = """if [ "$1" = skill ]; then echo "error: unrecognized subcommand 'skill'" >&2; exit 2; fi
"""


def prepare_arm(arm, root, skill):
    """An empty Claude config dir, and a PATH whose `omnigraph` fits the arm."""
    cfg = root / "claude-config"
    bindir = root / "bin"
    cfg.mkdir()
    bindir.mkdir()
    real = AGENT_OMNIGRAPH or omnigraph_bin()
    if ARMS[arm] and skill is None:
        (bindir / "omnigraph").symlink_to(real)
        return cfg, bindir
    body = f'SKILL="{skill}"\n' + SERVE_SKILL if ARMS[arm] else REFUSE_SKILL
    wrapper = bindir / "omnigraph"
    wrapper.write_text("#!/bin/sh\n" + body + f'exec "{real}" "$@"\n')
    wrapper.chmod(0o755)
    return cfg, bindir


def agent_env(home, cfg, bindir):
    env = base_env(home)
    env["PATH"] = f"{bindir}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
    env["CLAUDE_CONFIG_DIR"] = str(cfg)
    for key in ("CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY"):
        if os.environ.get(key):
            env[key] = os.environ[key]
    return env


SEGMENT = re.compile(r"\s*(?:;|&&|\|\||\n)\s*")


def skill_fetches(cmd):
    """Each `omnigraph skill show` in a shell command: (file, how it was read)."""
    out = []
    for seg in SEGMENT.split(cmd):
        if "omnigraph skill show" not in seg:
            continue
        stages = [x.strip() for x in seg.split("|")]
        words = stages[0].split("omnigraph skill show", 1)[1].split()
        path = next((w for w in words if not w.startswith(("-", "2>", ">", "&"))), "SKILL.md")
        how = "whole"
        for stage in stages[1:]:
            tool = stage.split()[0] if stage.split() else ""
            if tool == "head":
                n = re.search(r"-n?\s*(\d+)", stage)
                how = f"head {n.group(1) if n else 10}"
            elif tool in ("grep", "rg", "sed", "awk", "tail", "wc"):
                how = tool
            if how != "whole":
                break
        out.append((path.strip("'\""), how))
    return out


def analyse(transcript, root):
    """Turn a stream-json transcript into the numbers the report needs."""
    tool_uses, bash, reads, skill_calls, errors, outside, fetches = 0, [], [], [], 0, [], []
    pending = {}
    result = {}
    for line in transcript.splitlines():
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(msg, dict):
            continue
        if msg.get("type") == "result":
            result = msg
        message = msg.get("message")
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, list):
            continue
        for block in content:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "tool_use":
                tool_uses += 1
                name, inp = block.get("name"), block.get("input") or {}
                if name == "Bash":
                    cmd = inp.get("command", "")
                    bash.append(cmd)
                    pending[block["id"]] = cmd
                    if "omnigraph skill" in cmd:
                        skill_calls.append(cmd)
                        fetches.extend(skill_fetches(cmd))
                    for word in cmd.split():
                        if word.startswith("/Users") or (word.startswith("/") and "/T/og-eval-" in word
                                                         and str(root) not in word):
                            outside.append(word)
                elif name == "Read":
                    path = inp.get("file_path", "")
                    reads.append(path)
                    if not path.startswith((str(root), str(root.resolve()), "~")):
                        outside.append(path)
                elif name == "Skill":
                    skill_calls.append(f"Skill:{inp.get('skill')}")
            elif block.get("type") == "tool_result" and block.get("is_error"):
                if "omnigraph" in pending.get(block.get("tool_use_id"), ""):
                    errors += 1
    # files of an exported copy that the agent opened with Read
    skill_reads = sorted({p[p.index("references/"):] if "references/" in p else "SKILL.md"
                          for p in reads if p.endswith("SKILL.md") or ("references/" in p and p.endswith(".md"))})
    return {
        "turns": result.get("num_turns"),
        "cost_usd": result.get("total_cost_usd"),
        "duration_s": round((result.get("duration_ms") or 0) / 1000, 1),
        "agent_error": result.get("is_error"),
        "tool_uses": tool_uses,
        "omnigraph_errors": errors,
        "skill_reads": skill_reads,
        "skill_fetches": [list(f) for f in fetches],
        "skill_calls": skill_calls,
        "outside_paths": sorted(set(outside)),
        "final": (result.get("result") or "")[-300:],
    }


def run_one(task, arm, rep, out, skill, args):
    run_id = f"{task['id']}.{arm}.{rep}"
    root = Path(tempfile.mkdtemp(prefix="og-eval-"))
    try:
        work, home = prepare_workspace(task, root)
        cfg, bindir = prepare_arm(arm, root, skill)
        preamble = PREAMBLE_GRAPH if task["graph"] == "fixture" else PREAMBLE_NONE
        prompt = preamble + task["prompt"].strip() + EPILOGUE
        cmd = [args.claude, "-p", prompt, "--output-format", "stream-json", "--verbose",
               "--no-session-persistence", "--strict-mcp-config",
               "--dangerously-skip-permissions", "--disallowedTools", "WebFetch,WebSearch",
               "--max-turns", str(args.max_turns)]
        if args.model:
            cmd += ["--model", args.model]
        if args.sandbox:
            profile = root / "sandbox.sb"
            profile.write_text(SANDBOX.format(home=Path.home().resolve()))
            cmd = ["sandbox-exec", "-f", str(profile)] + cmd
        started = time.time()
        try:
            p = subprocess.run(cmd, cwd=work, env=agent_env(home, cfg, bindir),
                               capture_output=True, text=True, timeout=args.timeout,
                               stdin=subprocess.DEVNULL)
            transcript, timed_out = p.stdout, False
        except subprocess.TimeoutExpired as e:
            transcript = (e.stdout or b"").decode() if isinstance(e.stdout, bytes) else (e.stdout or "")
            timed_out = True
        checks = run_checks(task, work, home)
        record = {
            "run": run_id, "task": task["id"], "area": task["area"], "arm": arm, "rep": rep,
            "model": args.model, "pass": all(c["ok"] for c in checks) and not timed_out,
            "checks_passed": sum(c["ok"] for c in checks), "checks": len(checks),
            "failures": [c["detail"] for c in checks if not c["ok"]],
            "timed_out": timed_out, "wall_s": round(time.time() - started, 1),
            **analyse(transcript, root),
        }
        dest = out / "runs" / run_id
        dest.mkdir(parents=True)
        (dest / "transcript.jsonl").write_text(transcript)
        for f in work.iterdir():
            if f.is_file() and f.stat().st_size < 200_000:
                shutil.copy(f, dest / f.name)
        return record
    finally:
        shutil.rmtree(root, ignore_errors=True)


def cmd_run(args):
    if not (os.environ.get("CLAUDE_CODE_OAUTH_TOKEN") or os.environ.get("ANTHROPIC_API_KEY")):
        sys.exit("set CLAUDE_CODE_OAUTH_TOKEN or ANTHROPIC_API_KEY")
    arms = args.arms.split(",")
    for arm in arms:
        if arm not in ARMS:
            sys.exit(f"unknown arm {arm}; choose from {', '.join(ARMS)}")
    tasks = load_tasks(args.tasks)
    stamp = dt.datetime.now().strftime("%Y%m%dT%H%M%S")
    out = Path(args.out or HERE / "runs" / stamp).resolve()
    out.mkdir(parents=True)
    staged = stage_omnigraph()
    skill = stage_skill(args, staged)
    version = subprocess.run([omnigraph_bin(), "--version"], capture_output=True, text=True).stdout.strip()
    (out / "meta.json").write_text(json.dumps({
        "omnigraph": version, "skill_dir": args.skill_dir and str(Path(args.skill_dir).resolve()), "model": args.model, "arms": arms,
        "tasks": [t["id"] for t in tasks], "repeat": args.repeat, "sandbox": args.sandbox}, indent=2))
    jobs = [(t, a, r) for r in range(1, args.repeat + 1) for t in tasks for a in arms]
    print(f"{len(jobs)} runs, {args.parallel} at a time, results in {out}", flush=True)
    with open(out / "results.jsonl", "a") as fh, cf.ThreadPoolExecutor(args.parallel) as pool:
        futures = {pool.submit(run_one, t, a, r, out, skill, args): (t, a, r) for t, a, r in jobs}
        for fut in cf.as_completed(futures):
            t, a, r = futures[fut]
            try:
                rec = fut.result()
            except Exception as e:  # a harness failure, not an agent failure
                import traceback
                rec = {"run": f"{t['id']}.{a}.{r}", "task": t["id"], "arm": a, "rep": r,
                       "pass": False, "harness_error": repr(e),
                       "traceback": traceback.format_exc()[-1500:]}
            fh.write(json.dumps(rec) + "\n")
            fh.flush()
            print(f"{'pass' if rec['pass'] else 'FAIL'} {rec['run']}", flush=True)
    shutil.rmtree(staged, ignore_errors=True)
    report(out)


# ---------------------------------------------------------------- report

def report(out):
    recs = [json.loads(l) for l in open(Path(out) / "results.jsonl")]
    arms = [a for a in ARMS if any(r["arm"] == a for r in recs)]
    tasks = sorted({r["task"] for r in recs})

    def cell(rs):
        return f"{sum(r['pass'] for r in rs)}/{len(rs)}" if rs else "-"

    lines = ["| task | " + " | ".join(arms) + " |", "|---|" + "---|" * len(arms)]
    for t in tasks:
        lines.append(f"| {t} | " + " | ".join(
            cell([r for r in recs if r["task"] == t and r["arm"] == a]) for a in arms) + " |")
    lines.append("| **all** | " + " | ".join(
        f"**{cell([r for r in recs if r['arm'] == a])}**" for a in arms) + " |")

    def mean(key, a):
        vals = [r.get(key) for r in recs if r["arm"] == a and r.get(key) is not None]
        return round(sum(vals) / len(vals), 2) if vals else "-"

    lines += ["", "| per run (mean) | " + " | ".join(arms) + " |", "|---|" + "---|" * len(arms)]
    for key in ("turns", "tool_uses", "omnigraph_errors", "duration_s", "cost_usd"):
        lines.append(f"| {key} | " + " | ".join(str(mean(key, a)) for a in arms) + " |")
    lines += ["", "How agents read the skill (`omnigraph skill show`, and Read of an exported copy):"]
    for a in arms:
        rs = [r for r in recs if r["arm"] == a]
        fetched = [r for r in rs if r.get("skill_fetches") or r.get("skill_reads")]
        verb = "read" if ARMS[a] else "tried to read (refused)"
        lines.append(f"- {a}: {len(fetched)}/{len(rs)} runs {verb} the skill; "
                     f"{sum(any('omnigraph skill' in c for c in r.get('skill_calls', [])) for r in rs)}"
                     f"/{len(rs)} ran `omnigraph skill`")
        files, hows = {}, {}
        for r in rs:
            for path, how in r.get("skill_fetches", []):
                files[path] = files.get(path, 0) + 1
                if path == "SKILL.md":
                    key = how if not how.startswith("head") else "head"
                    hows[key] = hows.get(key, 0) + 1
            for path in r.get("skill_reads", []):
                files[path + " (Read)"] = files.get(path + " (Read)", 0) + 1
        if files:
            lines.append("  - files: " + ", ".join(f"{f} {n}" for f, n in sorted(files.items(), key=lambda x: -x[1])))
        heads = sorted(int(h.split()[1]) for r in rs for p, h in r.get("skill_fetches", [])
                       if p == "SKILL.md" and h.startswith("head"))
        if hows:
            lines.append("  - SKILL.md read as: " + ", ".join(f"{k} {n}" for k, n in sorted(hows.items(), key=lambda x: -x[1]))
                         + (f" (head lengths: median {heads[len(heads) // 2]}, range {heads[0]}-{heads[-1]})" if heads else ""))
    leaks = [r["run"] for r in recs if r.get("outside_paths")]
    if leaks:
        lines += ["", "Runs that touched paths outside their workspace: " + ", ".join(leaks)]
    text = "\n".join(lines)
    (Path(out) / "report.md").write_text(text + "\n")
    print(text)


def cmd_report(args):
    report(args.out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    v = sub.add_parser("validate")
    v.add_argument("tasks", nargs="*")
    r = sub.add_parser("run")
    r.add_argument("tasks", nargs="*")
    r.add_argument("--arms", default=",".join(ARMS))
    r.add_argument("--repeat", type=int, default=1)
    r.add_argument("--parallel", type=int, default=4)
    r.add_argument("--model")
    r.add_argument("--max-turns", type=int, default=40)
    r.add_argument("--timeout", type=int, default=900)
    r.add_argument("--skill-dir", help="serve `omnigraph skill` from this directory instead of the binary's copy")
    r.add_argument("--claude", default=os.path.realpath(shutil.which("claude") or "claude"))
    r.add_argument("--out")
    r.add_argument("--no-sandbox", dest="sandbox", action="store_false",
                   help="do not wrap agents in sandbox-exec (macOS), which hides the user's home")
    r.set_defaults(sandbox=sys.platform == "darwin")
    p = sub.add_parser("report")
    p.add_argument("out")
    args = ap.parse_args()
    if getattr(args, "tasks", None) == []:
        args.tasks = None
    sys.exit({"validate": cmd_validate, "run": cmd_run, "report": cmd_report}[args.cmd](args) or 0)


if __name__ == "__main__":
    main()

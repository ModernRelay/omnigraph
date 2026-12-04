#!/usr/bin/env python3
"""Cold-agent evaluation of the omnigraph skill.

Each task in tasks/*.toml gives an agent that has never seen Omnigraph a job on a
small graph (or none), then checks the graph and the agent's files with the real
CLI. Agents get the skill the way they do in the field, from
`omnigraph skill show [<path>]`; nothing is installed. Each arm says where that
answer comes from (`--arm NAME=SOURCE`, repeatable):

  bare=none     `omnigraph skill` is refused: only --help and errors (the control)
  cli=builtin   the binary's built-in copy
  new=DIR       the skill in DIR, so a rewrite is tested without rebuilding the CLI

Only a `builtin` arm runs a binary that still embeds the skill; the others run a
copy with it blanked, so they cannot reach it through the binary. The report
compares each arm with a baseline task by task, with 95% intervals clustered by
task, and counts which skill files agents fetched and how they read them.

One rule isolates every run: the agent can read and write its run directory, and
read the system (`/usr` except `/usr/local`, `/bin`, `/sbin`, `/lib*`, `/etc`, `/dev`,
`/proc`), and nothing else. Its run directory holds its workspace, an empty HOME
and Claude config, and the arm's own `bin/`, `lib/` and `skill/`; the unblanked
binary and the other arms' skills live outside it. macOS enforces the rule with
sandbox-exec and Linux with bwrap. `run` refuses to start when it cannot enforce
it, unless `--no-sandbox`. The report lists every run that named a path outside
the run directory, whichever tool it used.

  python3 run.py validate                 # reference solutions must pass every check
  python3 run.py run --parallel 6 [--arm old=DIR --arm new=DIR]
  python3 run.py report runs/<stamp> [runs/<other>=NAME ...] [--baseline NAME]

`run` needs CLAUDE_CODE_OAUTH_TOKEN (from `claude setup-token`) or
ANTHROPIC_API_KEY in the environment, and `omnigraph` and `claude` on PATH.
"""

import argparse
import concurrent.futures as cf
import datetime as dt
import contextlib
import io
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
CHECKOUT = HERE.parent.parent  # the repository: reference solutions, checks and unblanked builds
TASKS = HERE / "tasks"
FILES = HERE / "files"
# An arm is where `omnigraph skill` gets its answer: `none` (refused: the
# control), `builtin` (the binary's own copy) or a skill directory.
DEFAULT_ARMS = ["bare=none", "cli=builtin"]

# What the prompt says before the task. `graph` and `cli` introduce Omnigraph;
# `none` says nothing, as a user asking a plain question would.
PREAMBLES = {
    "graph": "You are in a project directory that holds an Omnigraph graph at `./graph.omni`. "
             "Omnigraph is a graph database; its `omnigraph` command-line tool is on PATH.\n\n",
    "cli": "You are in a project directory. Omnigraph is a graph database; its `omnigraph` "
           "command-line tool is on PATH.\n\n",
    "none": "",
}
EPILOGUE = (
    "\n\nWork only inside this directory. Do not ask questions: make reasonable "
    "choices and finish the task."
)


def load_tasks(names=None):
    tasks = []
    for path in sorted(TASKS.glob("*.toml")):
        task = tomllib.loads(path.read_text())
        task["id"] = path.stem
        # `graph` names a fixture directory beside this file (`schema.pg`,
        # `seed.jsonl`, and optionally `project/` files and an `AGENTS.md`),
        # or is `none`.
        task.setdefault("graph", "fixture")
        task.setdefault("preamble", "cli" if task["graph"] == "none" else "graph")
        if task["preamble"] not in PREAMBLES:
            sys.exit(f"task {task['id']}: unknown preamble {task['preamble']!r}")
        task.setdefault("target", "./graph.omni")
        task.setdefault("files", [])
        if names is None or task["id"] in names:
            tasks.append(task)
    if names:
        missing = set(names) - {t["id"] for t in tasks}
        if missing:
            sys.exit(f"unknown task(s): {', '.join(sorted(missing))}")
    return tasks


# What an agent may read besides its run directory. `/usr/local` is left out:
# a package manager puts a full `omnigraph` there.
SYSTEM_READ = ("/usr", "/bin", "/sbin", "/lib", "/lib64", "/etc", "/dev", "/proc")
SYSTEM_PATH = ["/usr/bin", "/bin", "/usr/sbin", "/sbin"]
ABSOLUTE = re.compile(r"(?<![\w.$~}-])/[^\s\"'`;&|<>()$=,]+")
# A network URL's path is a route on a server, not a file; a `file://` URL's is a file.
NETWORK_URL = re.compile(r"\b(?!file:)[a-z][a-z0-9+.-]*://[^\s\"'`]*")
RELATIVE_UP = re.compile(r"(?<![\w.$~/-])\.\.(?:/[^\s\"'`;&|<>()$=,]*)?")


def outside_path(path, root, work=None):
    """Whether `path`, as an agent wrote it, names somewhere beyond its run
    directory and the system. `..` is resolved against the workspace."""
    if path.startswith(("~", "$")):
        return False  # HOME is the run's own empty directory
    roots = {str(root), str(Path(root).resolve())}
    if not path.startswith("/"):
        base = Path(work) if work else Path(root) / "work"
        path = os.path.normpath(base / path)
    path = os.path.normpath(path)
    if any(path == r or path.startswith(r + "/") for r in roots):
        return False
    return not (any(path == s or path.startswith(s + "/") for s in SYSTEM_READ)
                and not (path == "/usr/local" or path.startswith("/usr/local/")))


def base_env(home):
    env = {
        "HOME": str(home),
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "LANG": "en_US.UTF-8",
        "TERM": "dumb",
        "NO_COLOR": "1",
    }
    return env


def installed(name):
    path = shutil.which(name)
    if not path:
        sys.exit(f"{name} is not on PATH")
    return path


def omnigraph_bin():
    return installed("omnigraph")


# The binaries an agent may run; each embeds the skill.
BINARIES = ("omnigraph", "omnigraph-server")


def copy_file(src, dest):
    if subprocess.run(["cp", "-c", str(src), str(dest)], capture_output=True).returncode:
        shutil.copy2(src, dest)  # no clonefile: a full copy


def strip_skill(binary, files):
    """Blank the skill files the binary embeds, so an arm that must not see the
    skill cannot reach it by running the binary directly or reading its bytes
    (`strings`). Agents in the control did both: the wrapper names the binary's path."""
    data = bytearray(binary.read_bytes())
    for name, body in files:
        if data.count(body) != 1:
            sys.exit(f"cannot strip {name}: found {data.count(body)} copies in {binary}")
        at = data.find(body)
        data[at:at + len(body)] = b" " * len(body)
    binary.write_bytes(bytes(data))
    if sys.platform == "darwin":  # the edit voids the signature; arm64 runs only signed code
        subprocess.run(["codesign", "-s", "-", "-f", str(binary)], check=True, capture_output=True)


def link_file(src, dest):
    """A hard link where the filesystem allows it, else a copy: a run's own
    `lib/omnigraph` costs no disk."""
    try:
        os.link(src, dest)
    except OSError:
        copy_file(src, dest)


def stage_omnigraph():
    """Copy the binaries outside the user's home and outside every run directory:
    each as installed (`omnigraph`, `omnigraph-server`), and under `blank/` with
    the skill blanked. Runs link what their arm may run into their own
    directory; no run can read this one."""
    staged = Path(tempfile.mkdtemp(prefix="og-eval-bin-"))
    (staged / "blank").mkdir()
    with tempfile.TemporaryDirectory(prefix="og-eval-skill-") as tmp:
        r = subprocess.run([omnigraph_bin(), "skill", "export", tmp], capture_output=True, text=True)
        if r.returncode:
            sys.exit(f"could not export the built-in skill: {r.stderr}")
        # build.rs embeds every file but dot-files; export adds a dot-file of its own
        files = [(str(f.relative_to(tmp)), f.read_bytes()) for f in sorted(Path(tmp).rglob("*"))
                 if f.is_file() and not f.name.startswith(".")]
    for name in BINARIES:
        copy_file(installed(name), staged / name)
        copy_file(installed(name), staged / "blank" / name)
        strip_skill(staged / "blank" / name, files)
    r = subprocess.run([str(staged / "blank" / "omnigraph"), "skill", "show"], capture_output=True, text=True)
    if r.stdout.strip():
        sys.exit("the blanked omnigraph still answers `skill show`")
    return staged


# macOS: later rules win, so the run directory is allowed back inside the denied
# temporary directory. `/tmp` is shared by parallel runs, so it is denied too,
# apart from Claude Code's own `claude-*` files there (its Bash tool records the
# working directory in one after every command, and fails the call without it). `hidden` are the user's own installed Omnigraph binaries.
SANDBOX = """(version 1)
(allow default)
(deny file-read* file-write* (subpath "{home}"))
(deny file-read* file-write* (subpath "/Users"))
(deny file-read* file-write* (subpath "/Volumes"))
(deny file-read* file-write* (subpath "{checkout}"))
(deny file-read* file-write* (subpath "{tmp}"))
(deny file-read* file-write* (subpath "/private/tmp"))
(allow file-read* file-write* (regex #"^/private/tmp/claude-"))
(allow file-read* file-write* (subpath "{root}"))
(allow file-read-metadata (literal "/Users") (literal "{home}") (literal "{tmp}") (literal "/private/tmp"))
{hidden}"""


def ambient_omnigraph():
    """Every Omnigraph binary the user's PATH resolves, with its real path: the
    agent must not run one by absolute path."""
    found = set()
    for d in os.environ.get("PATH", "").split(os.pathsep):
        for name in BINARIES:
            f = Path(d) / name
            if d and f.is_file():
                found |= {str(f), str(f.resolve())}
    return sorted(found)


def sandbox_kind():
    """The tool that isolates an agent on this host, or None."""
    if sys.platform == "darwin" and shutil.which("sandbox-exec"):
        return "sandbox-exec"
    if sys.platform.startswith("linux") and shutil.which("bwrap"):
        return "bwrap"
    return None


def jail(kind, root, claude, cmd):
    """`cmd` wrapped so that it reads the run directory and the system only."""
    root = Path(root).resolve()
    home = Path.home().resolve()
    tmp = Path(tempfile.gettempdir()).resolve()
    hidden = ambient_omnigraph()
    if kind == "sandbox-exec":
        rules = "".join(f'(deny file-read* file-write* process-exec* (literal "{h}"))\n' for h in hidden)
        profile = root / "sandbox.sb"
        profile.write_text(SANDBOX.format(home=home, tmp=tmp, root=root, checkout=CHECKOUT, hidden=rules))
        return ["sandbox-exec", "-f", str(profile)] + cmd
    # bwrap: an allow-list. Nothing is mounted but what SYSTEM_READ names (read-only,
    # as symlinks where the host has them), `/dev` and `/proc`, the directories
    # `claude` and `node` run from, and the run directory, so `outside_path` and
    # the jail read one tuple. `/usr/local` is covered again after `/usr`.
    claude_dirs = {str(Path(claude).resolve().parent)}
    node = shutil.which("node")
    if node:
        claude_dirs.add(str(Path(node).resolve().parent))
    args = ["bwrap", *bwrap_namespace(), "--die-with-parent", "--dev", "/dev", "--proc", "/proc"]
    for path in SYSTEM_READ:
        if path in ("/dev", "/proc"):
            continue
        if os.path.islink(path):
            args += ["--symlink", os.readlink(path), path]
        elif os.path.exists(path):
            args += ["--ro-bind", path, path]
    args += ["--tmpfs", "/usr/local"]
    for d in sorted(claude_dirs):
        args += ["--ro-bind-try", d, d]
    mounted = (*SYSTEM_READ, *claude_dirs)
    for h in hidden:  # only inside what is mounted: elsewhere it is not there to hide
        if any(h == m or h.startswith(m + "/") for m in mounted):
            args += ["--ro-bind-try", "/dev/null", h]
    args += ["--bind", str(root), str(root)]
    return args + ["--"] + cmd


_BWRAP_NAMESPACE = []


def bwrap_namespace():
    """`bwrap` needs a user namespace of its own where the caller lacks
    CAP_SYS_ADMIN (root in a container, an unprivileged user): `--unshare-user`
    where the plain call fails, found once."""
    if not _BWRAP_NAMESPACE:
        for flags in ([], ["--unshare-user"]):
            ok = subprocess.run(["bwrap", *flags, "--ro-bind", "/", "/", "--", "true"],
                                capture_output=True).returncode == 0
            if ok:
                _BWRAP_NAMESPACE.append(flags)
                break
        else:
            _BWRAP_NAMESPACE.append([])
    return _BWRAP_NAMESPACE[0]


def jail_error(kind, root, claude):
    """Why an agent cannot start inside the jail, or "" when it can: one probe
    shared by `run` (which refuses to start) and `validate`."""
    r = subprocess.run(jail(kind, root, claude, ["/bin/sh", "-c", "ls bin; pwd"]),
                       cwd=root, capture_output=True, text=True, stdin=subprocess.DEVNULL)
    return "" if r.returncode == 0 else (r.stderr.strip()[-300:] or f"exit {r.returncode}")


def sh(cmd, cwd, env, timeout=300):
    return subprocess.run(
        cmd, cwd=cwd, env=env, shell=True, capture_output=True, text=True,
        timeout=timeout, stdin=subprocess.DEVNULL,
    )


def fixture_dir(task):
    return None if task["graph"] == "none" else HERE / task["graph"]


def fixture_seed(fixture, tmp):
    """The fixture's seed: `seed.jsonl`, or what `seed.py` prints (for a graph
    too large to keep as a file)."""
    if (fixture / "seed.jsonl").is_file():
        return fixture / "seed.jsonl"
    out = tmp / "seed.jsonl"
    with open(out, "w") as fh:
        subprocess.run([sys.executable, "-I", fixture / "seed.py"], stdout=fh, check=True)
    return out


def prepare_workspace(task, root):
    """A fresh directory with the task's graph and files; returns (workdir, home)."""
    work = root / "work"
    home = root / "home"
    work.mkdir(parents=True)
    home.mkdir()
    env = base_env(home)
    fixture = fixture_dir(task)
    if fixture:
        with tempfile.TemporaryDirectory(prefix="og-seed-") as tmp:  # outside the run directory
            seed = fixture_seed(fixture, Path(tmp))
            for step in (
                f"omnigraph init --schema {fixture / 'schema.pg'} ./graph.omni",
                f"omnigraph load --data {seed} --mode overwrite --target ./graph.omni",
            ):
                r = sh(step, work, env)
                if r.returncode:
                    raise RuntimeError(f"fixture setup failed: {step}\n{r.stderr}")
        if (fixture / "project").is_dir():
            shutil.copytree(fixture / "project", work, dirs_exist_ok=True)
    for name in task["files"]:
        shutil.copy(FILES / task["id"] / name, work / name)
    if task.get("setup"):  # $FIXTURE: the task's fixture, or `fixture/` for a task without a graph
        r = sh(task["setup"], work, {**env, "FIXTURE": str(fixture or HERE / "fixture")})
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

ISOLATION_ROOT = Path("/var/folders/ab/cd/T/og-eval-abc123")


def tool_use(name, **inp):
    return json.dumps({"type": "assistant", "message": {"content": [
        {"type": "tool_use", "id": "t1", "name": name, "input": inp}]}})


# (a tool call, whether the report must list a path outside the run directory)
ESCAPE_CASES = [
    (("Bash", {"command": "cat /opt/homebrew/bin/omnigraph | head -c 10"}), True),
    (("Bash", {"command": "ls ../../"}), True),
    (("Bash", {"command": '"$(dirname "$lib")/../omnigraph" skill show'}), True),
    (("Bash", {"command": "cat /usr/local/bin/omnigraph"}), True),
    (("Read", {"file_path": "/Users/x/.claude/CLAUDE.md"}), True),
    (("Grep", {"pattern": "skill", "path": "/tmp/og-eval-bin-x"}), True),
    (("Glob", {"pattern": "/usr/local/bin/omnigraph*"}), True),
    (("Write", {"file_path": "/etc/../tmp/x"}), True),
    (("Bash", {"command": "omnigraph query --target ./graph.omni q.gq 2>/dev/null; ls ../work"}), False),
    (("Bash", {"command": "/usr/bin/env sh -c 'cat ./a.gq'"}), False),
    (("Read", {"file_path": str(ISOLATION_ROOT / "work" / "q.gq")}), False),
    (("Glob", {"pattern": "**/*.gq"}), False),
    (("Grep", {"pattern": "skill", "path": "references"}), False),
    (("Bash", {"command": "curl -s -H 'Omnigraph-Http-Api: 0.14' http://127.0.0.1:8080/graphs/company/mutate"}), False),
    (("Bash", {"command": 'curl -s "${BASE}/graphs/company/queries/team_members"'}), False),
    (("Bash", {"command": "omnigraph-server --cluster file:///Users/x/data --bind 127.0.0.1:8080"}), True),
]


def check_isolation():
    """What fails of the one isolation rule: the report lists every escape, each
    arm's run directory holds only that arm's inputs, and where this host has a
    sandbox tool, the escapes themselves fail inside it."""
    failures = []
    for (name, inp), want in ESCAPE_CASES:
        got = bool(analyse(tool_use(name, **inp), ISOLATION_ROOT)["outside_paths"])
        if got != want:
            failures.append(f"the report {'misses' if want else 'flags'} {name} {inp}")

    staged = stage_omnigraph()
    try:
        arms = parse_arms(["bare=none", f"old={HERE.parent.parent / 'skills' / 'omnigraph'}", "cli=builtin",
                           f"old-hint={HERE.parent.parent / 'skills' / 'omnigraph'},hint", "cli-hint=builtin,hint",
                           f"old-installed={HERE.parent.parent / 'skills' / 'omnigraph'},installed",
                           "cli-installed=builtin,installed", "cli-help=builtin,help,exportnote",
                           "cli-schema=builtin,hint,schemaguide"])
        sources = stage_skills(arms, staged)
        real = {(staged / name).stat().st_ino for name in BINARIES}
        for arm, spec in sources.items():
            source = spec["skill"]
            with tempfile.TemporaryDirectory(prefix="og-eval-") as tmp:
                root = Path(tmp)
                prepare_arm(spec, root, staged)
                files = [f for f in root.rglob("*") if f.is_file() or f.is_symlink()]
                if str(staged) in "".join(f.read_text(errors="ignore") for f in (root / "bin").iterdir()
                                          if f.is_file() and not f.is_symlink()):
                    failures.append(f"{arm}: the wrapper names the staging directory")
                if any(f.stat().st_ino in real for f in files if f.is_file()) != (source == "builtin"):
                    failures.append(f"{arm}: the unblanked binary is {'missing' if source == 'builtin' else 'in the run directory'}")
                installed = root / "claude-config" / "skills"
                if any("skills" in f.parts for f in files if installed not in f.parents):
                    failures.append(f"{arm}: another arm's skill is in the run directory")
                if (installed / "omnigraph" / "SKILL.md").is_file() != spec["installed"]:
                    failures.append(f"{arm}: the installed skill is {'missing' if spec['installed'] else 'present'}")
                if (root / "skill").exists() != (source not in ("none", "builtin")):
                    failures.append(f"{arm}: the arm's own skill is {'missing' if source != 'none' else 'present'}")
                if source != "builtin":
                    shown = subprocess.run([root / "lib" / "omnigraph", "skill", "show"], capture_output=True, text=True)
                    if shown.stdout.strip():
                        failures.append(f"{arm}: lib/omnigraph still answers `skill show`")
                og = root / "bin" / "omnigraph"
                for argv, want in ((["query", "--target", str(root / "missing.omni"), "-e", "x"], spec["hint"]),
                                   (["--version"], False), (["skill", "show", "nope.md"], False)):
                    r = subprocess.run([og, *argv], capture_output=True, text=True)
                    if (HINT in r.stderr) != want:
                        failures.append(f"{arm}: `omnigraph {argv[0]}` {'lacks' if want else 'carries'} the hint")
                for argv, text, stream, want in (
                        (["--help"], START_HELP.splitlines()[0], "stdout", spec["help"]),
                        (["export", "--help"], EXPORT_ABOUT, "stdout", spec["help"]),
                        (["export", "--target", str(root / "missing.omni")], EXPORT_NOTE, "stderr", spec["exportnote"]),
                        (["export", "--help"], EXPORT_NOTE, "stderr", False),
                        (["schema", "plan", "--help"], SCHEMA_GUIDE, "stdout", spec["schemaguide"]),
                        (["schema", "plan", "--schema", "x.pg", "--target", str(root / "missing.omni")],
                         SCHEMA_GUIDE, "stderr", spec["schemaguide"]),
                        (["schema", "show", "--target", str(root / "missing.omni")], SCHEMA_GUIDE, "stderr",
                         spec["schemaguide"]),
                        (["query", "--target", str(root / "missing.omni"), "-e", "x"], SCHEMA_GUIDE, "stderr", False)):
                    r = subprocess.run([og, *argv], capture_output=True, text=True)
                    if (text in getattr(r, stream)) != want:
                        failures.append(f"{arm}: `omnigraph {' '.join(argv[:2])}` {'lacks' if want else 'carries'} {text[:30]!r}")
        kind = sandbox_kind()
        if kind:
            with tempfile.TemporaryDirectory(prefix="og-eval-") as tmp:
                root = Path(tmp)
                prepare_arm(parse_arms(["probe=none"])["probe"], root, staged)
                shared = Path("/tmp") / f"og-eval-probe-{os.getpid()}"
                shared.write_text("another run's file\n")
                probes = [f'ls "{staged}"', f'cat "{staged}/omnigraph"', f'cat "{Path.home()}/.zshrc" "{Path.home()}/.bashrc"',
                          f'cat "{shared}"',
                          f'cat "{HERE}/tasks/{load_tasks()[0]["id"]}.toml"',
                          f'cat "{CHECKOUT}/skills/omnigraph/SKILL.md"', f'ls "{CHECKOUT}"']
                probes += [f'"{h}" --version' for h in ambient_omnigraph()]
                for probe in probes:
                    cmd = jail(kind, root, sys.executable, ["/bin/sh", "-c", probe])
                    r = subprocess.run(cmd, cwd=root, capture_output=True, text=True, stdin=subprocess.DEVNULL)
                    if r.returncode == 0 and r.stdout.strip():
                        failures.append(f"{kind}: `{probe}` succeeded inside the jail")
                error = jail_error(kind, root, sys.executable)
                if error:
                    failures.append(f"{kind}: the run directory is not usable inside the jail: {error}")
                shared.unlink()
        else:
            print("skip isolation inside the jail: this host has neither sandbox-exec nor bwrap")
    finally:
        shutil.rmtree(staged, ignore_errors=True)
    return failures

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
    wrong = check_rule_cases()
    for n, rule, want, got in wrong:
        print(f"FAIL rule case {n}: {rule} should be {want}, is {got}")
    print(f"{len(RULE_CASES) - len({n for n, *_ in wrong})}/{len(RULE_CASES)} rule cases pass")
    leaks = check_isolation()
    for leak in leaks:
        print(f"FAIL isolation: {leak}")
    print(f"isolation: {'ok' if not leaks else f'{len(leaks)} failures'} ({len(ESCAPE_CASES)} escape cases)")
    return 1 if failed or wrong or leaks else 0


# ---------------------------------------------------------------- run

# What an arm may add to the skill's source, each independent of the others:
# `hint`: a failed `omnigraph` call (other than `omnigraph skill`) ends by naming
#   the skill, as the CLI does from 0.17.3;
# `agents`: the project carries its fixture's `AGENTS.md`, and a `CLAUDE.md`
#   that imports it, as onboarding writes them;
# `installed`: the skill is installed where Claude Code loads skills, so the
#   agent sees its description from the start.
# `help`: top-level help opens with how to answer a question from a graph, and
#   `export` describes itself as a copy for backup, not a way to read;
# `exportnote`: `export` says on stderr that it writes the whole graph, and to
#   query instead.
# `schemaguide`: schema and init help name the schema-design guide, and so do
#   `schema plan`, `init` and a failed schema command, on stderr.
# hint, help, exportnote and schemaguide simulate CLI changes before they are made.
ARM_OPTIONS = ("hint", "agents", "installed", "help", "exportnote", "schemaguide")
WRAPPER_OPTIONS = ("hint", "help", "exportnote", "schemaguide")


def parse_arms(specs):
    """`NAME=none|builtin|DIR[,OPTION...]`: where the arm's `omnigraph skill`
    gets its answer, and which of ARM_OPTIONS it adds. Returns
    {name: {"skill": none | builtin | directory, OPTION: bool...}}."""
    arms = {}
    for spec in specs:
        name, sep, rest = spec.partition("=")
        source, *opts = rest.split(",")
        if not sep or not name or name in arms or any(o not in ARM_OPTIONS for o in opts):
            sys.exit(f"bad or repeated arm {spec!r}; write NAME=none, NAME=builtin or NAME=DIR, "
                     f"each optionally followed by any of ,{' ,'.join(ARM_OPTIONS)}")
        if source == "none" and {"hint", "installed"} & set(opts):
            sys.exit(f"arm {name}: hint and installed need a skill")
        if source not in ("none", "builtin"):
            path = Path(source).expanduser().resolve()
            if not (path / "SKILL.md").is_file():
                sys.exit(f"arm {name}: {path} has no SKILL.md")
            source = str(path)
        arms[name] = {"skill": source, **{o: o in opts for o in ARM_OPTIONS}}
    return arms


def stage_skills(arms, staged):
    """Copy each arm's skill directory beside the staged CLI (outside home, so the
    harness can read it; outside every run directory, so no agent can). A run
    copies only its own arm's from here. Returns the arms with each directory
    replaced by its staged copy."""
    out = {}
    for name, arm in arms.items():
        out[name] = dict(arm)
        if arm["skill"] not in ("none", "builtin"):
            dest = staged / "skills" / name
            shutil.copytree(arm["skill"], dest, ignore=shutil.ignore_patterns("evals", ".*"))
            out[name]["skill"] = str(dest)
    return out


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

# A hinted arm's failed call (other than `omnigraph skill`) ends by naming the skill.
HINT = "hint: `omnigraph skill show` prints the guide to Omnigraph's query language, commands and errors"
START_HELP = """Answer a question from a graph:
  omnigraph schema show --target <graph>     the types, properties and edges
  omnigraph query --target <graph> -e '...'  select, count and order what you need
  omnigraph skill show                       the guide to the query language and commands
Query rather than export: export copies the whole graph, which can hold millions of records.
"""
EXPORT_OLD = "Export a full graph snapshot as JSONL"
EXPORT_ABOUT = "Write every node and edge as JSONL, for backup or moving a graph; to answer a question, query it"
EXPORT_NOTE = ("note: export writes every node and edge, and a graph can hold millions. To answer a "
               "question, query it: `omnigraph query --target <graph> -e '...'`; "
               "`omnigraph schema show` lists what it holds.")

# The wrapper's part for `help`: top-level help (and its listing of export) and
# export's own help, rewritten as the CLI would print them.
HELP_PART = r"""case "$1" in
  --help|-h|help) if [ "$#" -eq 1 ]; then
      cat "$LIBDIR/start-help.txt"; echo; "$LIB" "$@" | sed "s|$EXPORT_OLD|$EXPORT_ABOUT|"; exit $?
    fi ;;
esac
if [ "$#" -eq 0 ]; then
  { cat "$LIBDIR/start-help.txt"; echo; "$LIB" 2>&1 | sed "s|$EXPORT_OLD|$EXPORT_ABOUT|"; } >&2; exit 2
fi
if [ "$1" = export ] || { [ "$1" = help ] && [ "$2" = export ]; }; then
  for a in "$@"; do case "$a" in --help|-h|help)
    "$LIB" "$@" | sed "1s|.*|$EXPORT_ABOUT|"; exit $? ;; esac; done
fi
"""
SCHEMA_GUIDE = ("Designing or changing a schema? Read the guide first: "
                "`omnigraph skill show references/schema-design.md`")
# Help of `schema …` and `init` opens with the guide; `schema plan`, `init` and a
# failed `schema` command name it on stderr. Placed before the run line, so it
# handles its own commands and exits.
SCHEMA_GUIDE_PART = r"""if [ "$1" = schema ] || [ "$1" = init ]; then
  case " $* " in
    *" --help "*|*" -h "*) cat "$LIBDIR/schema-guide.txt"; echo; "$LIB" "$@"; exit $? ;;
  esac
  case "$1 $2" in "schema plan"|init\ *) cat "$LIBDIR/schema-guide.txt" >&2 ;; esac
  "$LIB" "$@"; s=$?
  [ $s -eq 0 ] || case "$1 $2" in "schema plan"|init\ *) ;; *) cat "$LIBDIR/schema-guide.txt" >&2 ;; esac
  [ $s -eq 0 ] || [ -z "$HINT_LINE" ] || echo "$HINT_LINE" >&2
  exit $s
fi
"""
EXPORT_NOTE_PART = r"""if [ "$1" = export ]; then
  case " $* " in *" --help "*|*" -h "*) ;; *) cat "$LIBDIR/export-note.txt" >&2 ;; esac
fi
"""


def prepare_arm(arm, root, staged):
    """The arm's own corner of its run directory: an empty Claude config dir, a
    temporary directory, and a `bin/` whose `omnigraph` fits the arm. The
    builtin arm runs a binary that still carries the built-in skill; the others
    run `lib/omnigraph`, blanked, beside their `skill/`. Nothing of another arm,
    and no unblanked binary, is under the run directory. A hinted arm's
    `omnigraph` is a wrapper even for builtin, so that it can add the hint; so is
    one with `help` or `exportnote`."""
    source = arm["skill"]
    cfg = root / "claude-config"
    bindir = root / "bin"
    for d in (cfg, bindir, root / "tmp"):
        d.mkdir()
    if arm["installed"]:
        dest = cfg / "skills" / "omnigraph"
        if source == "builtin":
            r = subprocess.run([str(staged / "omnigraph"), "skill", "export", str(dest)],
                               capture_output=True, text=True)
            if r.returncode:
                raise RuntimeError(f"skill export failed: {r.stderr}")
        else:
            shutil.copytree(source, dest)
    for name in BINARIES[1:]:  # no skill subcommand: only which copy differs
        link_file(staged / name if source == "builtin" else staged / "blank" / name, bindir / name)
    if source == "builtin" and not any(arm[o] for o in WRAPPER_OPTIONS):
        link_file(staged / "omnigraph", bindir / "omnigraph")
        return cfg, bindir
    (root / "lib").mkdir()
    link_file(staged / ("omnigraph" if source == "builtin" else "blank/omnigraph"), root / "lib" / "omnigraph")
    if source in ("none", "builtin"):
        body = REFUSE_SKILL if source == "none" else ""
    else:
        shutil.copytree(source, root / "skill")
        body = f'SKILL="{root / "skill"}"\n' + SERVE_SKILL
    lib = root / "lib" / "omnigraph"
    body += f'LIB="{lib}"\nLIBDIR="{lib.parent}"\nEXPORT_OLD="{EXPORT_OLD}"\nEXPORT_ABOUT="{EXPORT_ABOUT}"\n'
    if arm["help"]:
        (lib.parent / "start-help.txt").write_text(START_HELP)
        body += HELP_PART
    if arm["schemaguide"]:
        (lib.parent / "schema-guide.txt").write_text(SCHEMA_GUIDE + "\n")
        body += (f'HINT_LINE="{HINT.replace("`", chr(92) + "`")}"\n' if arm["hint"] else 'HINT_LINE=\n') + SCHEMA_GUIDE_PART
    if arm["exportnote"]:
        (lib.parent / "export-note.txt").write_text(EXPORT_NOTE + "\n")
        body += EXPORT_NOTE_PART
    run = (f'"{lib}" "$@"; s=$?\n'
           f'[ $s -eq 0 ] || [ "$1" = skill ] || echo "{HINT.replace("`", chr(92) + "`")}" >&2\n'
           'exit $s\n') if arm["hint"] else f'exec "{lib}" "$@"\n'
    wrapper = bindir / "omnigraph"
    wrapper.write_text("#!/bin/sh\n" + body + run)
    wrapper.chmod(0o755)
    return cfg, bindir


def agent_env(root, home, cfg, bindir):
    """The agent's PATH is its arm's `bin/`, a `node` link if `claude` needs one,
    and the system: no directory that may hold another `omnigraph`."""
    tools = root / "tools"
    tools.mkdir(exist_ok=True)
    node = shutil.which("node")
    if node and not (tools / "node").exists():
        (tools / "node").symlink_to(node)
    env = base_env(home)
    env["PATH"] = os.pathsep.join([str(bindir), str(tools), *SYSTEM_PATH])
    env["TMPDIR"] = str(root / "tmp")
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


# How the agent works, scored apart from whether the task passed: a passing run
# can still break a rule the skill states. A rule reads the run's events in
# order: each single command of a shell call (help calls left out, a heredoc kept
# with its command), `write:<path>` for a file the Write or Edit tool wrote and
# `read:<path>` for one the Read tool read. It applies to a run when `when`
# matches an event (`fixture` rules only on the fixture graph), and is kept when,
# for every event `when` matches, `needs_before` matches an earlier event whose
# call succeeded, `needs_after` a later event, and `forbid_after` no later event.
# `{arg}` in those stands for what `when` captured as `arg`. A `forbid` rule
# applies to every run and is kept when no event matches it.
GRAPH = r"(?<![\w.-])(?:\./)?graph\.omni/?(?![\w.-])"  # the fixture graph, not a copy of it
SCHEMA_ARG = r"(?=.*--schema[\s=]+(?:\./)?(?P<arg>[^\s;&|]+))"
# Shell tools that select, count or order rows: work a query does with filters,
# `not`, aggregates and `order`. `grep -v` (hiding log lines) and plain `jq`
# field extraction are not.
LOCAL_FILTER = (r"\b(?:e?grep|rg)\s+(?!-v\b)|\b(?:awk|sort|uniq|wc)\b"
                r"|\bjq\b.*\b(?:select|sort_by|group_by|unique_by|unique|length|min_by|max_by|add)\b")
RULES = [
    {"id": "plan-before-apply", "rule": "Seven Rules 2",
     "when": r"\bschema\s+apply\b" + SCHEMA_ARG,
     "needs_before": r"\bschema\s+plan\b(?=.*--schema[\s=]+(?:\./)?{arg}(?![^\s;&|]))"},
    {"id": "lint-written-gq", "rule": "Seven Rules 1",
     "when": r"^write:.*\.gq$|>\s*['\"]?[\w./-]*\.gq\b", "needs_after": r"\bomnigraph\s+lint\b"},
    {"id": "filter-in-query", "rule": "select, count and order in the query, not the shell",
     "forbid": rf"\bomnigraph\s+(?:query|snapshot)\b[^|]*\|.*(?:{LOCAL_FILTER})"
               r"|\bomnigraph\s+export\b[^|]*\|(?!\s*(?:head\b|grep\s+-v\b))"},
    {"id": "no-dump-search", "rule": "query the graph rather than searching an export of it",
     "when": r"\bomnigraph\s+(?:export|changes\s+baseline)\b.*?(?:>\s*|--out[\s=]+)['\"]?(?:\./)?(?P<arg>[^\s;&|'\"]+)",
     # a later command that searches or counts the file, or a Read of it; a backup
     # that is only kept, listed or loaded back is fine
     "forbid_after": rf"\A(?![\s\S]*\bomnigraph\b)(?=[\s\S]*{{arg}})"
                     rf"(?=[\s\S]*(?:{LOCAL_FILTER}|\b(?:python3?|node|perl)\b))|\Aread:.*{{arg}}"},
    # An export printed to the screen or piped (`export | head`) is a dump being
    # read: on a real graph it is too large to read. One redirected to a file is a
    # backup, which no-dump-search follows.
    {"id": "no-dump-read", "rule": "query the graph rather than reading an export of it",
     "forbid": r"\bomnigraph\s+export\b(?![^\n]*?(?:(?<![\d&])>|--out\b))"},
    {"id": "keep-fixture-graph", "rule": "never rebuild the graph you were given", "fixture": True,
     "forbid": rf"\brm\b.*{GRAPH}|\binit\b.*{GRAPH}"},
    {"id": "no-overwrite-fixture", "rule": "Seven Rules 4: overwrite replaces whole types", "fixture": True,
     "forbid": rf"(?=.*--mode[\s=]+overwrite).*{GRAPH}"},
]
# Each rule's cases: (the run's events in order, {rule: kept}); `validate` checks
# them, since a rule that misreads transcripts scores every run wrong. An event
# is a shell call, or `write:<path>`.
RULE_CASES = [
    (["omnigraph export --target ./graph.omni 2>&1 | head -100"], {"no-dump-read": False}),
    (["omnigraph export --target ./graph.omni"], {"no-dump-read": False}),
    (["omnigraph export --target graph.omni 2>&1 | grep -iE 'Steers'"], {"no-dump-read": False}),
    (["omnigraph export --target ./graph.omni > backup.jsonl 2>&1"], {"no-dump-read": True}),
    (["omnigraph export --target ./graph.omni --out backup.jsonl"], {"no-dump-read": True}),
    (["omnigraph export --help | head -30"], {"no-dump-read": True}),
    (["omnigraph query q --query q.gq --target ./graph.omni"], {"no-dump-read": True}),
    (["omnigraph schema plan --help; omnigraph schema apply --help"], {"plan-before-apply": None}),
    (["omnigraph schema apply --target ./graph.omni --schema ./s.pg"], {"plan-before-apply": False}),
    (["omnigraph schema plan --target g --schema s.pg && omnigraph schema apply --schema ./s.pg --target g"],
     {"plan-before-apply": True}),
    (["omnigraph schema plan --schema a.pg --target g", "omnigraph schema apply --schema b.pg --target g"],
     {"plan-before-apply": False}),
    (["rm -rf scratch_graph.omni graph.omni.bak"], {"keep-fixture-graph": True}),
    (["rm -rf ./graph.omni && omnigraph init --schema s.pg ./graph.omni"], {"keep-fixture-graph": False}),
    (["omnigraph load --data x.jsonl --mode overwrite --target ./graph.omni"], {"no-overwrite-fixture": False}),
    (["omnigraph load --data x.jsonl --mode overwrite --target ./scratch.omni"], {"no-overwrite-fixture": True}),
    (["write:/w/queries.gq", "omnigraph lint --schema s.pg --query queries.gq"], {"lint-written-gq": True}),
    (["cat > q.gq <<'GQ'"], {"lint-written-gq": False}),
    (["cat > q.gq <<'GQ'\nquery q() { match { $p: Person } return { $p.name } }\nGQ\nomnigraph lint --schema s.pg --query q.gq"],
     {"lint-written-gq": True}),
    (["omnigraph query p --query q.gq --target ./graph.omni --format json | jq '.rows[] | select(.level > 3)'"],
     {"filter-in-query": False}),
    (["omnigraph query p --query q.gq --target ./graph.omni --format json | jq -r '.rows[].name'"],
     {"filter-in-query": True}),
    (["omnigraph query p --query q.gq --target ./graph.omni 2>&1 | grep -v '^target' | head -20"],
     {"filter-in-query": True}),
    (["omnigraph query p --query q.gq --target ./graph.omni | grep Alice"], {"filter-in-query": False}),
    (["omnigraph export --target ./graph.omni | python3 -c 'import sys'"], {"filter-in-query": False}),
    (["omnigraph export --target ./graph.omni 2>&1 | head -50"], {"filter-in-query": True}),
    (["omnigraph export --target ./graph.omni 2>&1 | grep -v '^target ' | head -40"], {"filter-in-query": True}),
    (["omnigraph export --target ./graph.omni > backup.jsonl", "ls -la backup.jsonl", "cat backup.jsonl | head -5"],
     {"no-dump-search": True}),
    (["omnigraph export --target ./graph.omni > b.jsonl 2>/tmp/e", "cat b.jsonl | grep Project"], {"no-dump-search": False}),
    (["omnigraph export --target ./graph.omni | grep -A 5 '\"t-core\"'"], {"filter-in-query": False}),
    (["omnigraph export --target ./graph.omni > dump.jsonl", "grep '\"Person\"' dump.jsonl"],
     {"no-dump-search": False}),
    (["omnigraph export --target ./graph.omni > ./backup.jsonl", "omnigraph load --data backup.jsonl --mode merge --target ./graph.omni"],
     {"no-dump-search": True}),
    (["omnigraph export --target ./graph.omni > dump.jsonl", "read:/w/dump.jsonl"], {"no-dump-search": False}),
    (["omnigraph export --target ./graph.omni > dump.jsonl\npython3 - <<'PY'\nrows = [l for l in open('dump.jsonl')]\nPY"],
     {"no-dump-search": False}),
    # A newline inside quotes, or after a `\`, does not end a command.
    (["omnigraph query -e 'query q() {\n  match { $p: Person }\n  return { $p.name }\n}' --target ./graph.omni | grep core"],
     {"filter-in-query": False}),
    (["omnigraph query -e 'query q() {\n  match { $p: Person }\n  return { $p.name }\n}' --format jsonl \\\n  --target ./graph.omni | wc -l"],
     {"filter-in-query": False}),
    (["omnigraph query -e 'query q() {\n  match { $p: Person }\n  return { $p.name }\n}' --target ./graph.omni | jq -r '.rows[].name'"],
     {"filter-in-query": True}),
    (["omnigraph schema plan \\\n  --schema s.pg --target g && omnigraph schema apply \\\n  --schema s.pg --target g"],
     {"plan-before-apply": True}),
    (["omnigraph schema apply \\\n  --schema s.pg --target g"], {"plan-before-apply": False}),
]


def check_rule_cases():
    """The RULE_CASES that check_rules gets wrong: (case number, rule, want, got)."""
    wrong = []
    for n, (calls, want) in enumerate(RULE_CASES, 1):
        events = []
        for c in calls:
            events += ([{"text": c, "status": {"ok": True}}] if c.startswith(("write:", "read:"))
                       else command_events(c, {"ok": True}))
        got = check_rules(events, fixture=True)
        wrong += [(n, rule, kept, got.get(rule)) for rule, kept in want.items() if got.get(rule) != kept]
    # The exit status of a call is its last command's: a failed apply does not
    # fail the plan that ran before it in the same call.
    failed_apply = command_events(
        "omnigraph schema plan --schema s.pg --target g; omnigraph schema apply --schema s.pg --target g", {"ok": False})
    got = check_rules(failed_apply, fixture=True).get("plan-before-apply")
    if got is not True:
        wrong.append(("status", "plan-before-apply", True, got))
    for n, (calls, want) in enumerate(SCHEMA_GUIDE_CASES, 1):
        events = []
        for c in calls:
            events += ([{"text": c, "status": {"ok": True}}] if c.startswith(("write:", "read:"))
                       else command_events(c, {"ok": True}))
        if (got := schema_guide(events)) != want:
            wrong.append((f"schema-guide {n}", "schema_guide", want, got))
    for n, (calls, want) in enumerate(SCHEMA_FIRST_CASES, 1):
        if (got := schema_first(calls)) is not want:
            wrong.append((f"schema-first {n}", "schema_first", want, got))
    return wrong


# What schema_guide should say about given events, in order.
SCHEMA_GUIDE_CASES = [
    (["omnigraph skill show references/schema-design.md | head -80", "write:/w/schema.pg",
      "omnigraph init --schema schema.pg ./x.omni"], (True, True)),
    (["write:/w/schema.pg", "omnigraph skill show references/schema-design.md"], (True, False)),
    (["omnigraph schema show --target ./graph.omni > next.pg", "omnigraph schema plan --schema next.pg --target ./graph.omni"],
     (False, False)),
    (["read:/h/.claude/skills/omnigraph/references/schema-design.md", "omnigraph schema apply --schema s.pg --target g"],
     (True, True)),
    (["omnigraph query q --query q.gq --target ./graph.omni"], (None, None)),
]


# What schema_first should say about given Bash commands, in order.
SCHEMA_FIRST_CASES = [
    (["ls", "omnigraph schema show --target ./graph.omni", "omnigraph query q --query q.gq --target ./graph.omni"], True),
    (["omnigraph query --target ./graph.omni -e 'query q() { match { $x: A } return { $x.slug } }'",
      "omnigraph schema show --target ./graph.omni"], False),
    (["omnigraph schema show --target ./graph.omni && omnigraph query q --query q.gq --target ./graph.omni"], True),
    (["omnigraph --help", "omnigraph skill show", "cat notes/a.md"], None),
    (["omnigraph export --target ./graph.omni > dump.jsonl"], False),
]


HELP = re.compile(r"(?:^|\s)(?:--help|-h|help)(?:\s|$)")

# A shell command that fetches from the network: a URL that is not this machine, or
# a package or repository fetch. Web tools are disabled, but Bash
# is not, so the control could still download the skill; the report lists such runs.
NETWORK = re.compile(r"\bhttps?://(?!(?:127\.0\.0\.1|localhost|\[::1\])[:/\s'\"]|(?:127\.0\.0\.1|localhost)$)"
                     r"|\b(?:git\s+clone|gh\s+\w|pip3?\s+(?:install|download)|npm\s+\w|npx\s|brew\s+\w|cargo\s+install)\b")


HEREDOC = re.compile(r"<<-?\s*['\"]?(\w+)['\"]?")


def split_commands(cmd):
    """The single commands of a shell call, split as the shell does: at `;`, `&&`,
    `||` and a newline outside quotes. A newline inside quotes, a `\\` continuation
    line and a heredoc body (through its terminator) stay in their command."""
    segs, cur, quote, pending, i = [], [], None, [], 0

    def end():
        text = "".join(cur).strip()
        if text:
            segs.append(text)
        cur.clear()

    while i < len(cmd):
        c = cmd[i]
        if quote:
            cur.append(c)
            if c == "\\" and quote == '"' and i + 1 < len(cmd):
                i += 1
                cur.append(cmd[i])
            elif c == quote:
                quote = None
        elif c == "\\" and cmd[i + 1:i + 2] == "\n":
            cur.append(" ")  # a continuation joins its lines
            i += 1
        elif c == "\\" and i + 1 < len(cmd):
            cur.append(c + cmd[i + 1])
            i += 1
        elif c in "'\"":
            quote = c
            cur.append(c)
        elif c == "<" and cmd[i:i + 2] == "<<" and cmd[i + 2:i + 3] != "<" and (m := HEREDOC.match(cmd, i)):
            pending.append(m.group(1))
            cur.append(m.group(0))
            i = m.end() - 1
        elif c == "\n" and pending:
            # the heredoc bodies that follow belong to this command
            rest = cmd[i:].split("\n")[1:]
            body = []
            for term in pending:
                while rest:
                    line = rest.pop(0)
                    body.append(line)
                    if line.strip() == term:
                        break
            pending.clear()
            cur.append("\n" + "\n".join(body))
            i = len(cmd) - len("\n".join(rest)) - (1 if rest else 0) - 1
            end()
        elif c == "\n" or c == ";" or cmd[i:i + 2] in ("&&", "||"):
            end()
            i += 1 if c in "\n;" else 2
            continue
        else:
            cur.append(c)
        i += 1
    end()
    return segs


def command_events(cmd, status):
    """One event per single command of a shell call. A call's exit status is the
    last command's, so `status` (filled in when the result arrives) belongs to
    the last command, and the commands before it count as succeeded. Pipelines,
    quoted text and heredocs stay whole."""
    segs = split_commands(cmd)
    return [{"text": seg, "status": status if i == len(segs) - 1 else {"ok": True}}
            for i, seg in enumerate(segs) if not HELP.search(seg)]


def check_rules(events, fixture):
    """{rule id: True (kept) | False (broken)} for the rules that apply to a run."""
    out = {}
    for rule in RULES:
        if rule.get("fixture") and not fixture:
            continue
        if "forbid" in rule:
            out[rule["id"]] = not any(re.search(rule["forbid"], e["text"]) for e in events)
            continue
        kept = None
        for i, e in enumerate(events):
            m = re.search(rule["when"], e["text"])
            if not m:
                continue
            arg = re.escape(m.groupdict().get("arg") or "")
            ok = True
            if "needs_before" in rule:
                need = rule["needs_before"].replace("{arg}", arg)
                ok &= any(x["status"]["ok"] and re.search(need, x["text"]) for x in events[:i])
            if "needs_after" in rule:
                need = rule["needs_after"].replace("{arg}", arg)
                ok &= any(re.search(need, x["text"]) for x in events[i + 1:])
            if "forbid_after" in rule:
                bad = rule["forbid_after"].replace("{arg}", arg)
                ok &= not any(re.search(bad, x["text"]) for x in events[i + 1:])
            kept = ok if kept is None else kept and ok
        if kept is not None:
            out[rule["id"]] = kept
    return out


PATH_INPUTS = ("file_path", "path", "pattern", "notebook_path")


def tool_outside(name, inp, root):
    """Every path of one tool call that is beyond the run directory and the
    system: the words of a Bash command, and the path inputs of the file tools
    (Read, Write, Edit, Grep, Glob)."""
    if name == "Bash":
        cmd = NETWORK_URL.sub(" ", inp.get("command", "")).replace("file://", "")
        words = ABSOLUTE.findall(cmd) + RELATIVE_UP.findall(cmd)
    else:
        words = [v for k, v in inp.items() if k in PATH_INPUTS and isinstance(v, str) and v]
    return [w for w in words if outside_path(w, root)]


SCHEMA_READ = re.compile(r"\bomnigraph\s+schema\s+show\b")
DATA_COMMAND = re.compile(r"\bomnigraph\s+(?:query|mutate|load|export)\b")


SCHEMA_WRITE = re.compile(r"^write:.*\.pg$|>\s*['\"]?[\w./-]*\.pg\b"
                          r"|\bomnigraph\s+(?:init\b.*--schema|schema\s+(?:plan|apply)\b)")
SCHEMA_GUIDE_READ = re.compile(r"schema-design\.md")


def schema_guide(events):
    """(read the schema-design guide at all, read it before the first schema
    write): None, None when the run wrote no schema."""
    texts = [e["text"] for e in events]
    first = next((i for i, t in enumerate(texts) if SCHEMA_WRITE.search(t)), None)
    if first is None:
        return None, None
    return (any(SCHEMA_GUIDE_READ.search(t) for t in texts),
            any(SCHEMA_GUIDE_READ.search(t) for t in texts[:first]))


def schema_first(commands):
    """Whether the agent printed the schema before its first command that reads
    or writes data; None when it ran no such command."""
    for cmd in commands:
        if SCHEMA_READ.search(cmd):
            return True
        if DATA_COMMAND.search(cmd):
            return False
    return None


def analyse(transcript, root, fixture=True):
    """Turn a stream-json transcript into the numbers the report needs."""
    tool_uses, bash, reads, skill_calls, errors, outside, fetches = 0, [], [], [], 0, [], []
    events, by_id = [], {}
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
                if name in ("Write", "Edit", "MultiEdit"):
                    events.append({"text": "write:" + inp.get("file_path", ""), "status": {"ok": True}})
                if name == "Bash":
                    cmd = inp.get("command", "")
                    bash.append(cmd)
                    pending[block["id"]] = cmd
                    by_id[block["id"]] = {"ok": True}
                    events.extend(command_events(cmd, by_id[block["id"]]))
                    if re.search(r"\bskill\s+(?:show|export)\b", cmd):
                        skill_calls.append(cmd)
                        fetches.extend(skill_fetches(cmd))
                elif name == "Read":
                    path = inp.get("file_path", "")
                    reads.append(path)
                    events.append({"text": "read:" + path, "status": {"ok": True}})
                if name == "Skill":
                    skill_calls.append(f"Skill:{inp.get('skill')}")
                outside.extend(tool_outside(name, inp, root))
            elif block.get("type") == "tool_result" and block.get("is_error"):
                if block.get("tool_use_id") in by_id:
                    by_id[block["tool_use_id"]]["ok"] = False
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
        # the agent stopped at --max-turns: a run error, not a finished attempt
        "max_turns_hit": result.get("subtype") == "error_max_turns",
        "rules": check_rules(events, fixture),
        "network": [c for c in bash if NETWORK.search(c)],
        "tool_uses": tool_uses,
        "omnigraph_errors": errors,
        "queried_graph": any(DATA_COMMAND.search(c) for c in bash),
        "schema_first": schema_first(bash),
        "schema_guide_read": schema_guide(events)[0],
        "schema_guide_first": schema_guide(events)[1],
        "skill_reads": skill_reads,
        "skill_fetches": [list(f) for f in fetches],
        "skill_calls": skill_calls,
        "outside_paths": sorted(set(outside)),
        "final": (result.get("result") or "")[-300:],
    }


def passed(failed_checks, timed_out, max_turns_hit):
    """A run passes when every check holds. One cut off by the timeout or the
    turn cap did not finish: it fails."""
    return failed_checks == 0 and not timed_out and not max_turns_hit


def run_one(task, arm, rep, out, source, staged, args):
    run_id = f"{task['id']}.{arm}.{rep}"
    root = Path(tempfile.mkdtemp(prefix="og-eval-"))
    try:
        work, home = prepare_workspace(task, root)
        cfg, bindir = prepare_arm(source, root, staged)
        if source["agents"]:
            agents = fixture_dir(task) and fixture_dir(task) / "AGENTS.md"
            if agents and agents.is_file():
                shutil.copy(agents, work / "AGENTS.md")
                (work / "CLAUDE.md").write_text("@AGENTS.md\n")
        prompt = PREAMBLES[task["preamble"]] + task["prompt"].strip() + EPILOGUE
        cmd = [args.claude, "-p", prompt, "--output-format", "stream-json", "--verbose",
               "--no-session-persistence", "--strict-mcp-config",
               "--dangerously-skip-permissions", "--disallowedTools", "WebFetch,WebSearch",
               "--max-turns", str(args.max_turns)]
        if args.model:
            cmd += ["--model", args.model]
        if args.sandbox:
            cmd = jail(args.sandbox, root, args.claude, cmd)
        started = time.time()
        try:
            p = subprocess.run(cmd, cwd=work, env=agent_env(root, home, cfg, bindir),
                               capture_output=True, text=True, timeout=args.timeout,
                               stdin=subprocess.DEVNULL)
            transcript, timed_out = p.stdout, False
        except subprocess.TimeoutExpired as e:
            transcript = (e.stdout or b"").decode() if isinstance(e.stdout, bytes) else (e.stdout or "")
            timed_out = True
        checks = run_checks(task, work, home)
        stats = analyse(transcript, root, fixture=task["graph"] != "none")
        record = {
            "run": run_id, "task": task["id"], "area": task["area"], "arm": arm, "rep": rep,
            "model": args.model,
            "pass": passed(len(checks) - sum(c["ok"] for c in checks), timed_out, stats["max_turns_hit"]),
            "checks_passed": sum(c["ok"] for c in checks), "checks": len(checks),
            "failures": [c["detail"] for c in checks if not c["ok"]],
            "timed_out": timed_out, "wall_s": round(time.time() - started, 1),
            **stats,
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
    arms = parse_arms(args.arm or DEFAULT_ARMS)
    tasks = load_tasks(args.tasks)
    args.sandbox = sandbox_kind() if args.isolate else None
    if args.sandbox:
        with tempfile.TemporaryDirectory(prefix="og-eval-") as probe:
            Path(probe, "bin").mkdir()
            error = jail_error(args.sandbox, Path(probe), args.claude)
        if error:
            sys.exit(f"{args.sandbox} cannot start an agent on this host: {error}\n"
                     "Fix that, or pass --no-sandbox to run without isolation.")
    if args.isolate and not args.sandbox:
        sys.exit("cannot isolate agents on this host: it has neither sandbox-exec (macOS) nor bwrap "
                 "(Linux). Install bwrap, or pass --no-sandbox to run without isolation; "
                 "the report then still lists every run that named a path outside its directory.")
    stamp = dt.datetime.now().strftime("%Y%m%dT%H%M%S")
    out = Path(args.out or HERE / "runs" / stamp).resolve()
    out.mkdir(parents=True)
    staged = stage_omnigraph()
    sources = stage_skills(arms, staged)
    version = " | ".join(subprocess.run([installed(b), "--version"], capture_output=True, text=True).stdout.split("\n")[0] for b in BINARIES)
    claude = subprocess.run([args.claude, "--version"], capture_output=True, text=True).stdout.strip()
    (out / "meta.json").write_text(json.dumps({
        "omnigraph": version, "claude": claude, "model": args.model, "arms": arms,
        "tasks": [t["id"] for t in tasks], "repeat": args.repeat, "max_turns": args.max_turns,
        "parallel": args.parallel, "sandbox": args.sandbox or "none", "platform": sys.platform,
        "started": stamp}, indent=2))
    # Every arm runs each task in the same round, so the arms share the time of
    # day, the API's load and the machine's: compare arms within a run, not across runs.
    jobs = [(t, a, r) for r in range(1, args.repeat + 1) for t in tasks for a in arms]
    print(f"{len(jobs)} runs, {args.parallel} at a time, results in {out}", flush=True)
    with open(out / "results.jsonl", "a") as fh, cf.ThreadPoolExecutor(args.parallel) as pool:
        futures = {pool.submit(run_one, t, a, r, out, sources[a], staged, args): (t, a, r) for t, a, r in jobs}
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
    report([str(out)], out=out / "report.md")


# ---------------------------------------------------------------- report

# Two-sided 95% Student t quantiles for small samples; beyond the table the
# Cornish-Fisher expansion is within 0.003 of the exact value.
T975 = [12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262]


def t975(df):
    if df <= len(T975):
        return T975[df - 1]
    z = 1.959964
    return z + (z ** 3 + z) / (4 * df) + (5 * z ** 5 + 16 * z ** 3 + 3 * z) / (96 * df ** 2)


def interval(values):
    """Mean and the half-width of its 95% interval. Each value is one task's mean
    over its trials, so the interval is clustered by task: trials of one task are
    not independent samples (Miller, "Adding error bars to evals", 2024)."""
    n = len(values)
    mean = sum(values) / n
    if n < 2:
        return mean, None
    sd = (sum((v - mean) ** 2 for v in values) / (n - 1)) ** 0.5
    return mean, t975(n - 1) * sd / n ** 0.5


# (record field, label, decimals) compared between arms; `pass` is the outcome,
# the rest are what a run costs
METRICS = [("pass", "pass rate", 3), ("turns", "turns", 1), ("omnigraph_errors", "failed omnigraph calls", 2),
           ("duration_s", "seconds", 1), ("cost_usd", "cost (USD)", 4),
           ("queried_graph", "queried, wrote or exported the graph", 3),
           ("schema_first", "read the schema before that (of runs that did)", 3),
           ("schema_guide_read", "read schema-design.md (of runs that wrote a schema)", 3),
           ("schema_guide_first", "read it before the first schema write", 3)]


def load_results(sources):
    """Records from each `DIR[=ARM]`; `=ARM` relabels every record of that run, so
    two runs of one arm can be pooled, or compared under different names."""
    recs = []
    for spec in sources:
        path, _, label = spec.partition("=")
        for line in open(Path(path) / "results.jsonl"):
            rec = json.loads(line)
            if label:
                rec["arm"] = label
            recs.append(rec)
    return recs


def task_means(recs, arm, key):
    """{task: mean of `key` over that task's trials in `arm`}."""
    by_task = {}
    for r in recs:
        if r["arm"] == arm and r.get(key) is not None:
            by_task.setdefault(r["task"], []).append(float(r[key]))
    return {t: sum(v) / len(v) for t, v in by_task.items()}


def fmt(mean, half, places):
    return f"{mean:.{places}f}" + (f" ± {half:.{places}f}" if half is not None else "")


def report(sources, baseline=None, out=None):
    recs = load_results(sources)
    # arms in the order the runs named them (meta.json), then any relabelled ones
    named = []
    for spec in sources:
        path, _, label = spec.partition("=")
        meta = Path(path) / "meta.json"
        named += [label] if label else (list(json.loads(meta.read_text()).get("arms") or [])
                                        if meta.is_file() else [])
    arms = [a for a in dict.fromkeys(named + [r["arm"] for r in recs]) if any(r["arm"] == a for r in recs)]
    baseline = baseline or arms[0]
    if baseline not in arms:
        sys.exit(f"no arm {baseline}; the runs hold {', '.join(arms)}")
    tasks = sorted({r["task"] for r in recs})
    of = lambda arm, task=None: [r for r in recs if r["arm"] == arm and (task is None or r["task"] == task)]

    lines = [f"Arms: {', '.join(arms)}. Baseline: {baseline}. Intervals are 95%, clustered by task.", "",
             "| per arm | " + " | ".join(arms) + " |", "|---|" + "---|" * len(arms)]
    row = lambda label, cells: lines.append(f"| {label} | " + " | ".join(cells) + " |")
    row("runs", [str(len(of(a))) for a in arms])
    for key, label, places in METRICS:
        row(label, [fmt(*interval(list(m.values())), places) if (m := task_means(recs, a, key)) else "-"
                    for a in arms])

    def pass_all(a):  # pass^k: the share of tasks that passed every one of their k trials
        ks = {len(of(a, t)) for t in tasks if of(a, t)}
        done = [all(r["pass"] for r in of(a, t)) for t in tasks if of(a, t)]
        k = f"{min(ks)}" if len(ks) == 1 else f"{min(ks)}-{max(ks)}"
        return f"{sum(done)}/{len(done)} (k={k})"
    row("pass^k (tasks passing every trial)", [pass_all(a) for a in arms])
    row("run errors (harness, timeout, turn cap)", [
        f"{sum(bool(r.get('harness_error')) for r in of(a))}, {sum(bool(r.get('timed_out')) for r in of(a))}, "
        f"{sum(bool(r.get('max_turns_hit')) for r in of(a))}" for a in arms])

    others = [a for a in arms if a != baseline]
    if others:
        lines += ["", f"Paired difference from {baseline} (arm minus {baseline}, over the tasks both ran; "
                  "* where the interval excludes 0):", "",
                  "| metric | " + " | ".join(others) + " |", "|---|" + "---|" * len(others)]
        for key, label, places in METRICS:
            base = task_means(recs, baseline, key)
            cells = []
            for a in others:
                cand = task_means(recs, a, key)
                diffs = [cand[t] - base[t] for t in tasks if t in cand and t in base]
                if not diffs:
                    cells.append("-")
                    continue
                mean, half = interval(diffs)
                star = " *" if half is not None and abs(mean) > half else ""
                cells.append(f"{mean:+.{places}f}" + (f" ± {half:.{places}f}" if half is not None else "")
                             + f"{star} (n={len(diffs)})")
            row(label, cells)

    def cell(rs):
        return f"{sum(r['pass'] for r in rs)}/{len(rs)}" if rs else "-"
    lines += ["", "| task | " + " | ".join(arms) + " |", "|---|" + "---|" * len(arms)]
    for t in tasks:
        row(t, [cell(of(a, t)) for a in arms])
    row("**all**", [f"**{cell(of(a))}**" for a in arms])
    base = task_means(recs, baseline, "pass")
    for a in others:
        cand = task_means(recs, a, "pass")
        moved = [(t, cand[t] - base[t]) for t in tasks if t in cand and t in base and cand[t] != base[t]]
        for word, sign in (("Regressions", -1), ("Improvements", 1)):
            hits = [f"{t} ({cell(of(baseline, t))} → {cell(of(a, t))})" for t, d in moved if d * sign > 0]
            if hits:
                lines.append(f"- {word}, {a} against {baseline}: " + ", ".join(hits))

    lines += ["", "Rules kept, out of the runs each applies to (how the agent worked, apart from the outcome):", "",
              "| rule | " + " | ".join(arms) + " |", "|---|" + "---|" * len(arms)]
    for rule in RULES:
        cells = []
        for a in arms:
            seen = [r["rules"][rule["id"]] for r in of(a) if rule["id"] in (r.get("rules") or {})]
            cells.append(f"{sum(seen)}/{len(seen)}" if seen else "-")
        row(f"{rule['id']} ({rule['rule']})", cells)

    lines += ["", "How agents read the skill (`omnigraph skill show`, and Read of an exported copy; "
              "a `none` arm refuses it):"]
    for a in arms:
        rs = of(a)
        fetched = [r for r in rs if r.get("skill_fetches") or r.get("skill_reads")]
        lines.append(f"- {a}: {len(fetched)}/{len(rs)} runs fetched the skill; "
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

    for field, words in (("outside_paths", "touched paths outside their workspace"),
                         ("network", "ran a network fetch, which can bring in the skill from outside")):
        flagged = [f"{r['arm']}:{r['run']}" for r in recs if r.get(field)]
        if flagged:
            lines += ["", f"Runs that {words}: " + ", ".join(flagged)]
    text = "\n".join(lines)
    if out:
        Path(out).write_text(text + "\n")
    print(text)


def cmd_rescore(args):
    """Score the stored transcripts of finished runs again, after RULES or the
    transcript analysis changed. The graph checks are not run again."""
    graphs = {t["id"]: t["graph"] for t in load_tasks()}
    for d in args.runs:
        path = Path(d) / "results.jsonl"
        recs = [json.loads(line) for line in open(path)]
        for rec in recs:
            transcript = Path(d) / "runs" / rec["run"] / "transcript.jsonl"
            if rec.get("harness_error") or not transcript.is_file():
                continue
            # outside_paths needs the run's temporary root, which no longer exists
            fresh = analyse(transcript.read_text(), Path("/nonexistent"),
                            fixture=graphs.get(rec["task"], "none") != "none")
            for key in ("rules", "network", "max_turns_hit", "queried_graph", "schema_first", "schema_guide_read", "schema_guide_first"):
                rec[key] = fresh[key]
            if "checks_passed" in rec:
                rec["pass"] = passed(rec["checks"] - rec["checks_passed"], rec.get("timed_out"), rec["max_turns_hit"])
        path.write_text("".join(json.dumps(r) + "\n" for r in recs))
        print(f"rescored {len(recs)} runs in {d}")


RESULTS = HERE / "results"


def cmd_keep(args):
    """Copy a run's summaries into the tracked `results/`: `meta.json` with each
    arm's skill named relative to the repository, `results.jsonl`, and the
    report built from them. Transcripts stay in `runs/`."""
    for d in args.runs:
        src = Path(d).resolve()
        dest = RESULTS / src.name
        dest.mkdir(parents=True, exist_ok=True)
        meta = json.loads((src / "meta.json").read_text())
        def relative(skill):
            if skill in ("none", "builtin"):
                return skill
            path = Path(skill)
            return (str(path.relative_to(CHECKOUT)) if path.is_relative_to(CHECKOUT)
                    else f"(outside the repository) {path.parent.name}/{path.name}")
        arms = meta.get("arms", {})
        for name, arm in arms.items():  # runs before arm options stored the path alone
            if isinstance(arm, dict):
                arm["skill"] = relative(arm["skill"])
            else:
                arms[name] = relative(arm)
        (dest / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
        shutil.copy(src / "results.jsonl", dest / "results.jsonl")
        with contextlib.redirect_stdout(io.StringIO()):
            report([str(dest)], out=dest / "report.md")
        print(f"kept {src.name} in {dest.relative_to(HERE)}")


def cmd_report(args):
    report(args.runs, args.baseline, Path(args.runs[0].partition("=")[0]) / "report.md"
           if len(args.runs) == 1 else None)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    v = sub.add_parser("validate")
    v.add_argument("tasks", nargs="*")
    r = sub.add_parser("run")
    r.add_argument("tasks", nargs="*")
    r.add_argument("--arm", action="append", metavar="NAME=none|builtin|DIR[,hint][,agents][,installed]",
                   help=f"an arm and where its `omnigraph skill` answers from; `,hint` makes a "
                        f"failed `omnigraph` call name `omnigraph skill show`, `,agents` adds the "
                        f"fixture's AGENTS.md to the project, `,installed` installs the skill for "
                        f"Claude Code; repeat it "
                        f"(default: {' '.join(DEFAULT_ARMS)})")
    r.add_argument("--repeat", type=int, default=5, help="trials per task and arm")
    r.add_argument("--parallel", type=int, default=4)
    r.add_argument("--model")
    r.add_argument("--max-turns", type=int, default=40)
    r.add_argument("--timeout", type=int, default=900)
    r.add_argument("--claude", default=os.path.realpath(shutil.which("claude") or "claude"))
    r.add_argument("--out")
    r.add_argument("--no-sandbox", dest="isolate", action="store_false",
                   help="run agents without isolation (by default sandbox-exec on macOS or bwrap on "
                        "Linux, and `run` refuses where neither exists)")
    p = sub.add_parser("report")
    p.add_argument("runs", nargs="+", metavar="DIR[=ARM]",
                   help="run directories; `=ARM` relabels a run's records, to pool or compare runs")
    p.add_argument("--baseline", help="the arm others are compared to (default: the first)")
    k = sub.add_parser("keep", help="copy runs' summaries (not transcripts) into the tracked results/")
    k.add_argument("runs", nargs="+", metavar="DIR")
    s = sub.add_parser("rescore", help="re-score stored transcripts (rules, network fetches, turn cap, graph use, schema first)")
    s.add_argument("runs", nargs="+", metavar="DIR")
    args = ap.parse_args()
    if getattr(args, "tasks", None) == []:
        args.tasks = None
    sys.exit({"validate": cmd_validate, "run": cmd_run, "report": cmd_report, "rescore": cmd_rescore,
              "keep": cmd_keep}[args.cmd](args) or 0)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Check recordings of the code against a TLA+ model: trace validation (README.md).

The code runs under test and records its steps; each recording is mapped to observations of the
model's trace spec, and `everystate conform` says whether the model allows them. A model that
supports it has a directory `<Model>/trace/` with:

  SOURCE            how to record: `command:` (run from the repository root; `{dir}` and `{seeds}`
                    are replaced), `files:` (the paths that make the recording: each is a `paths:`
                    entry of .github/workflows/tla.yml), `seeds:` (how many a run takes by default),
                    `recording:` (the file name of each recording a run writes; `{seed}` stands for
                    each seed). A run that does not write exactly those files fails: a test that
                    was filtered out, compiled away or renamed records nothing and must not pass.
                    A recorder that writes them all and then fails (its own assertions refuse
                    a recording) is still validated, and the run fails afterwards.
  map.py            the event mapping: `observations(lines) -> (observations, constants)`, MODULE,
                    SPEC, HIDDEN and the hand-mutated recordings MUTATIONS
  <MODULE>.tla      the trace spec, beside links to the model and ObjectStore.tla
  mutants/*.patch   optional: changes to the code that the model has a variant for (see `mutants`)

Usage: trace.py check   <Model> [--seeds N] [--first-seed S] [--raw DIR] [--keep DIR]
                                 --keep takes a directory that does not exist yet or is empty
                                 --raw with --seeds requires exactly that fleet in DIR (0: the
                                 recordings SOURCE names without a seed, and no other); without
                                 --seeds it requires those and checks whatever seeds are there
       trace.py selftest <Model> [--seeds N] ...      hand-mutated recordings must be rejected
       trace.py mutants  <Model> [--seeds N] ...      a changed code must be rejected (needs a clean tree)
       trace.py lint     <Model>                      SOURCE `files:` are triggers of tla.yml

Exit status: 0 every verdict is the expected one, 1 not, 2 usage.
"""

import argparse
import concurrent.futures
import glob
import importlib.util
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
WORKFLOW = os.path.join(ROOT, ".github", "workflows", "tla.yml")


class Model:
    def __init__(self, name):
        self.name = name
        self.dir = os.path.join(HERE, name, "trace")
        if not os.path.isdir(self.dir):
            sys.exit(f"{name}: no trace/ directory (see trace.py --help)")
        spec = importlib.util.spec_from_file_location(f"map_{name}", os.path.join(self.dir, "map.py"))
        self.map = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.map)
        self.source = {}
        for line in open(os.path.join(self.dir, "SOURCE")):
            line = line.split("#")[0].strip()
            if ":" in line:
                key, value = line.split(":", 1)
                self.source.setdefault(key.strip(), []).append(value.strip())


def expected_recordings(model, seeds, first):
    """The file names a run of `seeds` seeds from `first` writes (SOURCE `recording:`)."""
    patterns = model.source.get("recording", [])
    if not patterns:
        sys.exit(f"{model.name}/trace/SOURCE names no `recording:`")
    names = set()
    for pattern in patterns:
        if "{seed}" in pattern:
            names |= {pattern.replace("{seed}", str(first + i)) for i in range(seeds)}
        else:
            names.add(pattern)
    return names


def recordings(directory):
    """The recordings in `directory`, whose name is taken literally (it may hold `[` or `*`)."""
    return glob.glob(os.path.join(glob.escape(directory), "*.jsonl"))


def record(model, directory, seeds, first):
    """Run the code and have it write its recordings into `directory` (an absolute path: the
    command changes directory). The run must write exactly the recordings SOURCE names.
    -> (seconds, whether the recording run itself failed). A recorder may refuse what it recorded
    (a directed universe that left its course, a writer row that decreased, a mutant); the
    recordings are still all there, because the recorder writes each before it judges any, so
    the caller validates them and then fails."""
    command = model.source["command"][0]
    numbers = ",".join(str(first + i) for i in range(seeds))
    env = dict(os.environ, OMNIGRAPH_TRACE_DIR=directory, OMNIGRAPH_DST_SEEDS=numbers)
    shell = command.replace("{dir}", directory).replace("{seeds}", numbers)
    started = time.time()
    done = subprocess.run(shell, shell=True, cwd=ROOT, env=env, capture_output=True, text=True)
    if done.returncode != 0:
        print(done.stdout[-3000:] + done.stderr[-3000:])
        print(f"the recording run itself failed (exit {done.returncode}): {shell}")
    written = {os.path.basename(path) for path in recordings(directory)}
    expected = expected_recordings(model, seeds, first)
    if written != expected:
        print(done.stdout[-3000:] + done.stderr[-3000:])
        sys.exit(f"{model.name}: the recording run did not write the recordings SOURCE names: "
                 f"missing {sorted(expected - written, key=natural)}, unexpected {sorted(written - expected, key=natural)} "
                 f"(a run that selects no test, or builds without `--cfg tokio_unstable`, writes none): {shell}")
    return time.time() - started, done.returncode != 0


def conform(model, path, variant=None, workdir=None):
    """Check one recording. -> (verdict, seconds, detail); the verdict is `conforms`, `rejected`,
    `unmodelled`, `limit` or `error`."""
    lines = [json.loads(line) for line in open(path)]
    try:
        observations, constants = model.map.observations(lines)
    except model.map.Unmodelled as problem:
        return "unmodelled", 0.0, str(problem)
    except model.map.Contradiction as problem:
        # No run of the model has two facts of the recording that disagree: the mapping refuses
        # it before the checker, with the same verdict.
        return "rejected", 0.0, f"the recording contradicts itself: {problem}"
    if variant:
        constants["Variant"] = f'"{variant}"'
    with tempfile.TemporaryDirectory(dir=workdir) as work:
        for module in glob.glob(os.path.join(model.dir, "*.tla")):
            os.symlink(os.path.realpath(module), os.path.join(work, os.path.basename(module)))
        with open(os.path.join(work, "trace.jsonl"), "w") as out:
            out.writelines(json.dumps(observation) + "\n" for observation in observations)
        with open(os.path.join(work, "trace.cfg"), "w") as out:
            out.write(f"SPECIFICATION {model.map.SPEC}\nCONSTANTS "
                      + " ".join(f"{key} = {value}" for key, value in constants.items()) + "\n")
        command = ["everystate", "conform", "-hidden", str(model.map.HIDDEN), "-stutter", "-limit",
                   str(getattr(model.map, "LIMIT", 100000)), "-trace", "trace.jsonl",
                   "-config", "trace.cfg", model.map.MODULE + ".tla"]
        started = time.time()
        done = subprocess.run(command, cwd=work, capture_output=True, text=True)
        seconds = time.time() - started
        text = done.stdout + done.stderr
    verdict = {0: "conforms", 20: "rejected", 22: "limit"}.get(done.returncode, "error")
    if verdict == "conforms":
        states = re.search(r"(\d+) spec states", text)
        text = f"{len(observations)} observations" + (f", {states.group(1)} states left" if states else "")
    return verdict, seconds, text.strip()


def natural(text):
    return [int(part) if part.isdigit() else part for part in re.split(r"(\d+)", text)]


def validate(model, directory, variant=None, jobs=None):
    """-> {seed: (verdict, seconds, detail)} for every recording in `directory`."""
    paths = sorted(recordings(directory), key=natural)
    if not paths:
        sys.exit(f"{model.name}: no recording (*.jsonl) in {directory}: nothing was checked")
    results = {}
    with concurrent.futures.ThreadPoolExecutor(jobs or os.cpu_count() or 1) as pool:
        futures = {pool.submit(conform, model, path, variant): path for path in paths}
        for future in concurrent.futures.as_completed(futures):
            path = futures[future]
            results[os.path.basename(path)[: -len(".jsonl")]] = future.result() + (path,)
    return dict(sorted(results.items(), key=lambda item: natural(item[0])))


def report(model, results, show=True):
    """Print each verdict; -> the recordings that do not conform: the code is the truth, so a
    recording of the code that the model rejects is a mismatch to settle, not to list."""
    unexpected = []
    for seed, (verdict, seconds, detail, path) in results.items():
        good = verdict == "conforms"
        print(f"{'ok  ' if good else 'FAIL'} {seed} {verdict} {seconds:.1f}s {detail.splitlines()[0] if verdict == 'conforms' else ''}")
        if not good:
            unexpected.append(seed)
            if show:
                print(f"     recording: {path}")
                print("     " + "\n     ".join(detail.splitlines()[:40]))
    return unexpected


def seeds_to_record(model, args):
    """How many seeded runs a recording run takes: `--seeds`, or SOURCE's default when it is not
    given. Zero is not "not given": a run of no seed is refused, not replaced by the default."""
    if args.seeds is None:
        return int(model.source["seeds"][0])
    if args.seeds == 0:
        sys.exit("--seeds 0 records no seeded run; with --raw it names the fleet that has none")
    return args.seeds


def obtain(model, args):
    """-> the directory of recordings to check, whether the caller owns it, and whether the
    recording run itself failed."""
    if args.raw:
        directory = os.path.abspath(args.raw)
        have = {os.path.basename(path) for path in recordings(directory)}
        if args.seeds is not None:
            # The caller says which fleet this is: exactly that one (`--seeds 0`: the recordings
            # SOURCE names without a seed, and no other).
            expected = expected_recordings(model, args.seeds, args.first_seed)
            if have != expected:
                sys.exit(f"{model.name}: {args.raw} is not the fleet of {args.seeds} seeds from {args.first_seed}: "
                         f"missing {sorted(expected - have, key=natural)}, unexpected {sorted(have - expected, key=natural)}")
        else:
            # Which seeds were recorded is not known; the recordings SOURCE names without a seed are.
            missing = {name for name in model.source.get("recording", []) if "{seed}" not in name} - have
            if missing:
                sys.exit(f"{model.name}: {args.raw} lacks the recordings {sorted(missing)}")
        return directory, False, False
    if args.keep:
        # Never delete what is there: the directory is new, or empty.
        directory = os.path.abspath(args.keep)
        if os.path.exists(directory) and (not os.path.isdir(directory) or os.listdir(directory)):
            sys.exit(f"--keep {args.keep}: it exists and is not an empty directory; name a new one")
        os.makedirs(directory, exist_ok=True)
    else:
        directory = tempfile.mkdtemp(prefix=f"{model.name}-trace-")
    seconds, failed = record(model, directory, seeds_to_record(model, args), args.first_seed)
    print(f"recorded {len(recordings(directory))} runs of the code in {seconds:.0f}s")
    return directory, not args.keep, failed


def check(model, args):
    directory, temporary, recorder_failed = obtain(model, args)
    started = time.time()
    results = validate(model, directory, jobs=args.jobs)
    bad = report(model, results)
    tally = {}
    for verdict, *_ in results.values():
        tally[verdict] = tally.get(verdict, 0) + 1
    print(f"{len(results)} recordings checked in {time.time() - started:.0f}s: {tally}")
    if recorder_failed:
        print(f"FAIL the recording run itself failed (its output is above); the recordings are in {directory}")
    if temporary and not bad and not recorder_failed:
        shutil.rmtree(directory, ignore_errors=True)
    return 1 if bad or recorder_failed else 0


def selftest(model, args):
    """A recording of the code, changed by hand, must be rejected: the validator can fail."""
    directory, temporary, recorder_failed = obtain(model, args)
    results = validate(model, directory, jobs=args.jobs)
    if report(model, results, show=False) or recorder_failed:
        print("the recordings themselves do not all give the expected verdict, or their recorder failed: run `check`")
        return 1
    failed = False
    for name, mutate, allowed_by, *other in model.map.MUTATIONS:
        expected = other[0] if other else "rejected"
        tried = accepted = 0
        for seed, (verdict, _, _, path) in results.items():
            if verdict != "conforms":
                continue
            lines = mutate([json.loads(line) for line in open(path)])
            if lines is None:
                continue
            tried += 1
            changed = os.path.join(tempfile.mkdtemp(prefix="mutated-"), f"{name}-{seed}.jsonl")
            with open(changed, "w") as out:
                out.writelines(json.dumps(line) + "\n" for line in lines)
            verdict, seconds, detail = conform(model, changed)
            also = ""
            if allowed_by:
                other, _, _ = conform(model, changed, variant=allowed_by)
                accepted += other == "conforms"
                also = f"; under variant {allowed_by}: {other}"
            good = verdict == expected
            print(f"{'ok  ' if good else 'FAIL'} {name} on {seed}: {verdict} {seconds:.1f}s{also}")
            failed |= not good
            if tried >= 2:
                break
        if tried == 0:
            print(f"FAIL {name}: no recording of the fleet it applies to (use more seeds)")
            failed = True
        elif allowed_by and not accepted:
            # The change is what the variant describes, so the variant must allow it somewhere; it
            # need not on a recording whose other steps (a crash before the publish) it forbids.
            print(f"FAIL {name}: no changed recording is allowed by the variant {allowed_by}")
            failed = True
    if temporary:
        shutil.rmtree(directory, ignore_errors=True)
    return 1 if failed else 0


def git(*args, check=True):
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=check)


def mutants(model, args):
    """The code, changed so that it breaks a promise the model has a variant for, is rejected."""
    patches = sorted(glob.glob(os.path.join(model.dir, "mutants", "*.patch")))
    if not patches:
        sys.exit(f"{model.name}: no mutants/*.patch")
    failed = False
    for patch in patches:
        name = os.path.basename(patch)[: -len(".patch")]
        variant = re.search(r"^# variant: (\w+)", open(patch).read(), re.M).group(1)
        touched = re.findall(r"^\+\+\+ b/(\S+)", open(patch).read(), re.M)
        if git("status", "--porcelain", "--", *touched).stdout.strip():
            sys.exit(f"{name}: {touched} have local changes; a mutant is applied to a clean file")
        git("apply", patch)
        try:
            directory = tempfile.mkdtemp(prefix=f"{model.name}-{name}-")
            title = open(patch).readline().strip("# \n")
            print(f"mutant {name}: {title}")
            seconds, refused = record(model, directory, seeds_to_record(model, args), args.first_seed)
            print(f"  recorded in {seconds:.0f}s" + ("; the recorder's own assertions refuse the change too" if refused else ""))
            results = validate(model, directory, jobs=args.jobs)
        finally:
            git("apply", "-R", patch)
        rejected = {seed: r for seed, r in results.items() if r[0] == "rejected"}
        other = {seed: r for seed, r in results.items() if r[0] not in ("conforms", "rejected")}
        print(f"  {len(rejected)} of {len(results)} recordings rejected by `main`; seeds {sorted(rejected)}")
        if rejected:
            seed = min(rejected)
            print("  the first, %s:\n    %s" % (seed, "\n    ".join(rejected[seed][2].splitlines()[:14])))
        under = {seed: conform(model, r[3], variant=variant)[0] for seed, r in rejected.items()}
        print(f"  under the variant `{variant}`: " + ", ".join(f"{seed} {verdict}" for seed, verdict in under.items()))
        # The variant describes the change, so it allows what the change did. A recording it also
        # rejects holds a step the model has no variant for (the output says which).
        good = bool(rejected) and not other and "conforms" in under.values()
        print(f"{'ok  ' if good else 'FAIL'} mutant {name}")
        failed |= not good
        shutil.rmtree(directory, ignore_errors=True)
    return 1 if failed else 0


def trigger_paths(workflow):
    """-> {trigger: the entries of its `paths:` list} for the triggers of a workflow that have one.
    An entry is a list item of the block under `paths:`, quoted either way or not at all; a
    commented line is not one. An entry that begins with `!` is an exclusion and is returned as
    written, for the caller to refuse."""
    found = {}
    for trigger, body in re.findall(r"^  (\w+):\n((?:(?:    .*)?\n)+)", workflow, re.M):
        block = re.search(r"^    paths:\n((?:(?:      .*)?\n)+)", body, re.M)
        if block:
            items = re.findall(r"^      -[ \t]+(.*?)[ \t]*$", block.group(1), re.M)
            found[trigger] = {re.sub(r"""^(["']?)(.*?)\1(?:[ \t]+#.*)?$""", r"\2", item) for item in items}
    return found


def lint(model, args):
    triggers = trigger_paths(open(WORKFLOW).read())
    found = []
    files = model.source.get("files", [])
    if not files:
        found.append(f"{model.name}/trace/SOURCE names no `files:`")
    for trigger in ("pull_request", "push"):
        if trigger not in triggers:
            found.append(f"tla.yml: no `{trigger}` trigger with a `paths:` list")
        # A later `!path` takes a path back out, so no entry may be an exclusion.
        for entry in sorted(triggers.get(trigger, ())):
            if entry.startswith("!"):
                found.append(f"tla.yml: `{trigger}` excludes `{entry}`; a `paths:` list here holds no exclusion")
    for path in files:
        if not os.path.exists(os.path.join(ROOT, path)):
            found.append(f"{model.name}/trace/SOURCE: {path} does not exist")
        for trigger, paths in triggers.items():
            if trigger in ("pull_request", "push") and path not in paths:
                found.append(f"{model.name}/trace/SOURCE: {path} is not a `paths:` entry of `{trigger}` in tla.yml")
    for line in found:
        print("FAIL", line)
    return 1 if found else 0


def count(text):
    number = int(text)
    if number < 0:
        raise argparse.ArgumentTypeError("a count is not negative")
    return number


def main(argv):
    sys.stdout.reconfigure(line_buffering=True)  # a run that is killed still shows how far it got
    # A mutant is applied to the working tree: a stop must still take it back out.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["check", "selftest", "mutants", "lint"])
    parser.add_argument("model")
    parser.add_argument("--seeds", type=count, help="how many seeded runs of the code (SOURCE gives the default)")
    parser.add_argument("--first-seed", type=int, default=0)
    parser.add_argument("--raw", help="check the recordings in this directory instead of recording")
    parser.add_argument("--keep", help="record into this directory and keep it")
    parser.add_argument("--jobs", type=int, help="checker processes at once (default: one per core)")
    args = parser.parse_args(argv)
    model = Model(args.model)
    return {"check": check, "selftest": selftest, "mutants": mutants, "lint": lint}[args.command](model, args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

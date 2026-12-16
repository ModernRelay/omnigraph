#!/usr/bin/env python3
"""Check every TLA+ model configuration under this directory (README.md).

A configuration is `<Model>/<Model>_<name>.cfg`. Its comment lines say what
to expect and how to run it:

    \\* expect: 0                    every property holds
    \\* expect: 12 NoLostAck         this invariant fails
    \\* expect: 13 Progress          this action or temporal property fails
    \\* run: simulate num=N seed=S depth=D   random simulation, not enumeration
    \\* ci: skip <why>               left out unless --full is given
    \\* ci: manual <why>             left out unless --manual is given (no CI runner holds it)
    \\* unplanted: TypeOK <why>      this property needs no failing configuration

Three rules are checked besides the expected results:

1. Planted failures. Every property a passing configuration of a model
   checks is the named failure of at least one failing configuration of that
   model that ran, or is listed `unplanted`. A pass that cannot fail proves
   nothing.
2. Mirrors. Every path in `<Model>/MIRRORS` exists and is a `paths:` entry
   of both triggers in .github/workflows/tla.yml, so a change to mirrored
   code runs the models.
3. One fault model. A model that EXTENDS ObjectStore links to the one copy.

Usage: check.py [--full] [--manual] [--list] [Model ...]
"""

import json
import os
import re
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
WORKFLOW = os.path.join(ROOT, ".github", "workflows", "tla.yml")
KEYWORDS = {
    "SPECIFICATION", "INIT", "NEXT", "CONSTANT", "CONSTANTS", "INVARIANT", "INVARIANTS",
    "PROPERTY", "PROPERTIES", "SYMMETRY", "VIEW", "ALIAS", "CHECK_DEADLOCK",
    "CONSTRAINT", "CONSTRAINTS", "ACTION_CONSTRAINT", "ACTION_CONSTRAINTS", "POSTCONDITION",
}


class Config:
    def __init__(self, model, path):
        self.model, self.path, self.name = model, path, os.path.basename(path)[: -len(".cfg")]
        text = open(path).read()
        notes = re.findall(r"^\\\*\s*(expect|run|ci|unplanted):\s*(.*)$", text, re.M)
        self.expect, self.failure, self.simulate, self.skip, self.unplanted = None, None, None, False, set()
        for key, value in notes:
            words = value.split()
            if key == "expect":
                self.expect = int(words[0])
                self.failure = words[1] if len(words) > 1 else None
            elif key == "run" and words and words[0] == "simulate":
                self.simulate = dict(word.split("=") for word in words[1:])
            elif key == "ci" and words and words[0] in ("skip", "manual"):
                self.skip = words[0]
            elif key == "unplanted":
                self.unplanted.add(words[0])
        # The properties this configuration checks.
        self.properties, section = [], None
        for token in re.sub(r"\\\*.*", "", text).split():
            if token in KEYWORDS:
                section = token
            elif section in ("INVARIANT", "INVARIANTS", "PROPERTY", "PROPERTIES"):
                self.properties.append(token)

    def problems(self):
        if self.expect is None:
            return ["no `\\* expect:` line"]
        if self.expect != 0 and not self.failure:
            return ["a failing configuration names the property that fails: `\\* expect: 12 Name`"]
        if self.expect != 0 and self.failure not in self.properties:
            return [f"expects {self.failure} to fail but does not check it"]
        return []

    def run(self):
        command = ["everystate", "-json", "-config", self.name + ".cfg"]
        if self.simulate:
            sim = self.simulate
            command += ["-simulate", "num=" + sim["num"], "-seed", sim["seed"], "-depth", sim["depth"]]
        else:
            command += ["-workers", "auto"]
        # wait4 gives the peak memory of this run alone (the checker and its children).
        with tempfile.TemporaryFile("w+") as out, tempfile.TemporaryFile("w+") as err:
            child = subprocess.Popen(command + [self.model + ".tla"], cwd=os.path.dirname(self.path),
                                     stdout=out, stderr=err)
            _, status, usage = os.wait4(child.pid, 0)
            child.returncode = os.waitstatus_to_exitcode(status)
            out.seek(0)
            err.seek(0)
            stdout, stderr = out.read(), err.read()
        try:
            result = json.loads(stdout)
        except ValueError:
            result = {"status": "unreadable", "output": (stdout + stderr)[-2000:]}
        # ru_maxrss is bytes on macOS and kilobytes on Linux.
        result["peak_mb"] = usage.ru_maxrss // (1 << 20 if sys.platform == "darwin" else 1 << 10)
        return child.returncode, result


def mirror_problems(model, directory):
    listing = os.path.join(directory, "MIRRORS")
    if not os.path.exists(listing):
        return [f"{model}: no MIRRORS file (the files this model describes, one path per line)"]
    workflow = open(WORKFLOW).read()
    triggers = re.findall(r"^  (pull_request|push):\n((?:    .*\n)+)", workflow, re.M)
    found = []
    for line in open(listing):
        path = line.split("#")[0].strip()
        if not path:
            continue
        if not os.path.exists(os.path.join(ROOT, path)):
            found.append(f"{model}/MIRRORS: {path} does not exist")
        for trigger, body in triggers:
            if f'- "{path}"' not in body:
                found.append(f"{model}/MIRRORS: {path} is not a `paths:` entry of `{trigger}` in tla.yml")
    if len(triggers) != 2:
        found.append("tla.yml: expected a pull_request and a push trigger with paths")
    return found


def main(argv):
    sys.stdout.reconfigure(line_buffering=True)  # a run that is killed still shows how far it got
    full = "--full" in argv
    manual = "--manual" in argv
    listing = "--list" in argv
    chosen = [arg for arg in argv if not arg.startswith("--")]
    models = sorted(name for name in os.listdir(HERE)
                    if os.path.exists(os.path.join(HERE, name, name + ".tla")))
    failed = False
    for model in models:
        if chosen and model not in chosen:
            continue
        directory = os.path.join(HERE, model)
        for problem in mirror_problems(model, directory):
            print("FAIL", problem)
            failed = True
        if "ObjectStore" in re.findall(r"^EXTENDS(.*)$", open(os.path.join(directory, model + ".tla")).read(), re.M)[0]:
            link = os.path.join(directory, "ObjectStore.tla")
            if not os.path.islink(link) or os.path.realpath(link) != os.path.join(os.path.realpath(HERE), "ObjectStore.tla"):
                print(f"FAIL {model}/ObjectStore.tla is not a link to ../ObjectStore.tla")
                failed = True
        configs = [Config(model, os.path.join(directory, name))
                   for name in sorted(os.listdir(directory)) if name.endswith(".cfg")]
        planted, ran_all = set(), True
        for config in configs:
            for problem in config.problems():
                print(f"FAIL {config.name}: {problem}")
                failed = True
            if config.problems():
                continue
            if (config.skip == "skip" and not full) or (config.skip == "manual" and not manual):
                print(f"SKIP {config.name} (ci: {config.skip}; runs with --{'full' if config.skip == 'skip' else 'manual'})")
                ran_all = ran_all and config.expect == 0
                continue
            if listing:
                print(f"     {config.name} expect={config.expect} {config.failure or ''}")
                continue
            start = time.time()
            code, result = config.run()
            seconds = int(time.time() - start)
            name = result.get("name")
            summary = f"{result.get('status')} {name or ''} generated={result.get('generated')} " \
                      f"distinct={result.get('distinct')} depth={result.get('depth')} peak={result.get('peak_mb')}MB"
            good = code == config.expect and (config.expect == 0 or name == config.failure)
            if good:
                print(f"ok   {config.name} exit={code} {seconds}s {summary}")
                if config.expect != 0:
                    planted.add(name)
            else:
                want = f"{config.expect} {config.failure or ''}".strip()
                print(f"FAIL {config.name} exit={code} {name or ''} expected={want} {seconds}s {summary}")
                print(result.get("output", ""))
                failed = True
        if listing:
            continue
        # Rule 1: every property a passing configuration checks has a planted failure.
        allowed = set().union(*(config.unplanted for config in configs)) if configs else set()
        for config in configs:
            if config.expect != 0 or config.problems():
                continue
            for name in config.properties:
                if name not in planted and name not in allowed:
                    print(f"FAIL {config.name}: {name} passes here and no failing configuration of {model} "
                          f"that ran names it (add one, or `\\* unplanted: {name} <why>`)")
                    failed = True
                    allowed.add(name)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

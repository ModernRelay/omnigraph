#!/usr/bin/env python3
"""Check every TLA+ model configuration under this directory (README.md).

A configuration is `<Model>/<Model>_<name>.cfg`. Its comment lines say what
to expect and how to run it:

    \\* expect: 0                    every property holds
    \\* expect: 12 NoLostAck         this invariant fails
    \\* expect: 13 Progress          this action or temporal property fails
    \\* run: simulate num=N seed=S depth=D   random simulation, not enumeration
    \\* ci: skip <why>               left out unless --full is given
    \\* ci: manual <why>             left out unless --manual is given (too large or too slow for both checkers in CI)
    \\* unplanted: TypeOK <why>      this property needs no failing configuration
    \\* only-fails: Name <why>       this property is planted to fail and passes nowhere
    \\* tlc: skip <why>             TLC does not check this configuration (--checker tlc, both)

Rules checked besides the expected results:

1. Planted failures. Every property a passing configuration of a model
   checks is the named failure of at least one failing configuration of that
   model that ran, or is listed `unplanted` with the reason. A pass that
   cannot fail proves nothing; neither does a model with no configuration,
   a tier in which no passing configuration of a model ran, or a pass whose
   output cannot be read. The reverse holds too: a property a failing
   configuration names passes in some configuration of the model, or is
   listed `only-fails` with the reason, so dropping the one positive check of
   a property is refused.
2. Mirrors. Every path in `<Model>/MIRRORS` exists and is an entry of the
   `paths:` list of both triggers in .github/workflows/tla.yml (a line that
   is commented out is not one, and a `!` exclusion is refused), so a change
   to mirrored code runs the models.
3. One fault model. A model that EXTENDS ObjectStore links to the one copy.
4. One reduction. A configuration has a VIEW or a SYMMETRY, not both: the two
   checkers count different numbers of distinct states with both (README.md).
5. Promises. The comment above every property a configuration checks (or, for
   a one-line definition, above the run of one-line definitions it is in) cites
   the contract statement it holds (`\\* contract: E4, write:3 (G2).` and
   then the prose), or `\\* contract: none.` and the reason. The list holds
   contract addresses and nothing else. Every address a module cites is one
   docs/dev/contract.md still defines, so a statement that is renumbered or
   removed, or a gap that is closed, fails here until the model is read again.

A selection that would check less than it says is refused: an unknown option
or model name, a directory whose module is not named after it, and a
configuration that is both `ci: manual` and `tlc: skip`.

A second checker guards against a bug in the first. `--checker both` runs
each configuration with everystate and with TLC (the reference checker,
tla2tools.jar, pinned below and verified by SHA256) and fails on any
difference in the result or, for a passing exhaustive run, in the number of
distinct states. README.md says what is compared and what is left out.

`--coverage` runs no checker. It prints, for each contract statement a model
cites, the properties that cite it and the configurations that plant their
failure. The table is derived, so nothing keeps a copy of it.

Usage: check.py [--full] [--manual] [--list] [--coverage] [--checker everystate|tlc|both] [Model ...]
"""

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
WORKFLOW = os.path.join(ROOT, ".github", "workflows", "tla.yml")
CONTRACT = os.path.join("docs", "dev", "contract.md")
CHECKED = ("INVARIANT", "INVARIANTS", "PROPERTY", "PROPERTIES")
KEYWORDS = {
    "SPECIFICATION", "INIT", "NEXT", "CONSTANT", "CONSTANTS", "INVARIANT", "INVARIANTS",
    "PROPERTY", "PROPERTIES", "SYMMETRY", "VIEW", "ALIAS", "CHECK_DEADLOCK",
    "CONSTRAINT", "CONSTRAINTS", "ACTION_CONSTRAINT", "ACTION_CONSTRAINTS", "POSTCONDITION",
}

# The second checker: one pinned release of TLC. A new version is a new pair,
# so a run never uses a jar nobody verified.
TLC_VERSION = "v1.7.4"
TLC_URL = f"https://github.com/tlaplus/tlaplus/releases/download/{TLC_VERSION}/tla2tools.jar"
TLC_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
# JVM options of a TLC run. A CI runner has 16 GB; `TLC_JAVA_OPTS` replaces these.
TLC_JAVA_OPTS = "-XX:+UseParallelGC -Xmx10g"


def blank_comments(text, line_comments):
    """The text with every `(* *)` comment blanked (they nest), and every `\\*` comment too when
    `line_comments`; lines are kept. Read as the checkers read it, left to right: a `(*` inside
    a `\\*` comment or a string opens nothing, and neither does a `\\*` inside a block."""
    out, at, depth = [], 0, 0
    while at < len(text):
        two = text[at:at + 2]
        if depth:
            depth += (two == "(*") - (two == "*)")
            step = 2 if two in ("(*", "*)") else 1
            out.append(re.sub(r"[^\n]", " ", text[at:at + step]))
        elif two == "(*":
            depth, step = 1, 2
            out.append("  ")
        elif two == "\\*":
            step = (text.find("\n", at) if "\n" in text[at:] else len(text)) - at
            out.append(" " * step if line_comments else text[at:at + step])
        elif text[at] == '"':
            end = text.find('"', at + 1)
            line = text.find("\n", at)
            # A string ends on its line; an unclosed quote is left for the checker to refuse.
            step = end + 1 - at if end != -1 and (line == -1 or end < line) else 1
            out.append(text[at:at + step])
        else:
            step = 1
            out.append(text[at])
        at += step
    return "".join(out)


def strip_comments(text):
    """A module or a configuration without its `(* *)` and `\\*` comments."""
    return blank_comments(text, True)


def blank_blocks(text):
    """The text with every `(* *)` comment blanked, lines and `\\*` comments kept."""
    return blank_comments(text, False)


def sections(text):
    """A configuration as its sections, [(keyword, [token, ...]), ...], with comments left out."""
    found = []
    for token in re.findall(r'(?:"[^"]*"|\S)+', strip_comments(text)):  # a quoted string is one token
        if token in KEYWORDS:
            found.append((token, []))
        elif found:
            found[-1][1].append(token)
        else:
            found.append(("", [token]))  # a token before any keyword: the checkers refuse it too
    return found


class Config:
    def __init__(self, model, path):
        self.model, self.path, self.name = model, path, os.path.basename(path)[: -len(".cfg")]
        text = open(path).read()
        notes = re.findall(r"^\\\*\s*(expect|run|ci|unplanted|only-fails|tlc):\s*(.*)$", text, re.M)
        self.expect, self.failure, self.simulate, self.skip, self.unplanted = None, None, None, False, set()
        self.tlc_skip, self.unreasoned, self.only_fails = None, [], set()
        for key, value in notes:
            words = value.split()
            if key == "expect":
                self.expect = int(words[0])
                self.failure = words[1] if len(words) > 1 else None
            elif key == "run" and words and words[0] == "simulate":
                self.simulate = dict(word.split("=") for word in words[1:])
            elif key == "ci" and words and words[0] in ("skip", "manual"):
                self.skip = words[0]
                if len(words) < 2:
                    self.unreasoned.append(f"`\\* ci: {words[0]}` states why (and, for manual, the measured size)")
            elif key == "only-fails" and words:
                self.only_fails.add(words[0])
                if len(words) < 2:
                    self.unreasoned.append(f"`\\* only-fails: {words[0]}` states why it passes nowhere")
            elif key == "unplanted" and words:
                self.unplanted.add(words[0])
                if len(words) < 2:
                    self.unreasoned.append(
                        f"`\\* unplanted: {words[0]}` states why it needs no failing configuration")
            elif key == "tlc" and words and words[0] == "skip":
                self.tlc_skip = " ".join(words[1:]) or "no reason given"
        # The properties this configuration checks.
        self.properties, self.temporal = [], []
        self.sections = sections(text)
        keywords = {keyword for keyword, _ in self.sections}
        self.view, self.symmetry = "VIEW" in keywords, "SYMMETRY" in keywords
        for keyword, tokens in self.sections:
            if keyword in CHECKED:
                self.properties += tokens
                if keyword in ("PROPERTY", "PROPERTIES"):
                    self.temporal += tokens

    def problems(self):
        if self.expect is None:
            return ["no `\\* expect:` line"]
        if self.expect != 0 and not self.failure:
            return ["a failing configuration names the property that fails: `\\* expect: 12 Name`"]
        if self.expect != 0 and self.failure not in self.properties:
            return [f"expects {self.failure} to fail but does not check it"]
        if self.tlc_skip is not None and self.tlc_skip == "no reason given":
            return ["`\\* tlc: skip` states why TLC does not check it"]
        if self.tlc_skip is not None and self.skip == "manual":
            return ["`ci: manual` and `tlc: skip` together: no run would check it "
                    "(TLC is the one checker of a manual configuration in CI)"]
        if self.view and self.symmetry:
            return ["VIEW and SYMMETRY together: everystate and TLC count different numbers of "
                    "distinct states (README.md, Two checkers); use one of them"]
        return self.unreasoned

    def run(self):
        command = ["everystate", "-json", "-config", self.name + ".cfg"]
        if self.simulate:
            sim = self.simulate
            command += ["-simulate", "num=" + sim["num"], "-seed", sim["seed"], "-depth", sim["depth"]]
        else:
            command += ["-workers", "auto"]
        code, stdout, stderr, peak = run_measured(command + [self.model + ".tla"], os.path.dirname(self.path))
        try:
            result = json.loads(stdout)
        except ValueError:
            result = {"status": "unreadable", "output": (stdout + stderr)[-2000:]}
        result["peak_mb"] = peak
        # One shape for both checkers: kind is ok, invariant, action-property, liveness or something else.
        result["kind"] = result.get("status")
        return code, result

    def run_tlc(self, jar, cfg=None, properties=None):
        """Run TLC on this configuration. `properties` replaces its invariants and properties by
        those, to find which property a liveness failure (which TLC does not name) belongs to."""
        directory = os.path.dirname(self.path)
        with tempfile.TemporaryDirectory() as scratch:
            # Written from the sections, not the lines: a section may span lines or share one.
            # TLC 1.7.4 does not read `ALIAS` in a configuration, which only shapes the printed
            # counterexample, so the copy it reads has no `ALIAS` section.
            path = os.path.join(scratch, "tlc.cfg")
            keep = [" ".join([keyword, *tokens]) for keyword, tokens in self.sections
                    if keyword != "ALIAS" and (properties is None or keyword not in CHECKED)]
            extra = [] if properties is None else [f"PROPERTY {p}" for p in properties]
            open(path, "w").write("\n".join(keep + extra) + "\n")
            command = ["java", *os.environ.get("TLC_JAVA_OPTS", TLC_JAVA_OPTS).split(),
                       "-cp", jar, "tlc2.TLC", "-metadir", os.path.join(scratch, "states"),
                       "-config", path]
            if self.simulate:
                sim = self.simulate
                command += ["-simulate", "num=" + sim["num"], "-seed", sim["seed"], "-depth", sim["depth"]]
            else:
                command += ["-workers", "auto"]
            code, stdout, stderr, peak = run_measured(command + [self.model + ".tla"], directory)
        text = stdout + stderr
        result = {"peak_mb": peak, "output": text[-2000:]}
        counts = re.search(r"^([\d,]+) states generated, ([\d,]+) distinct states found", text, re.M)
        if counts:
            result["generated"], result["distinct"] = (int(n.replace(",", "")) for n in counts.groups())
        if self.simulate:
            result["distinct"] = -1  # a random walk has no state count
        depth = re.search(r"depth of the complete state graph search is (\d+)", text)
        result["depth"] = int(depth.group(1)) if depth else None
        if code == 0 and "Error:" not in text and (
                "Model checking completed. No error has been found." in text
                or self.simulate and re.search(r"^Finished in ", text, re.M)):
            result["kind"] = "ok"
        elif (m := re.search(r"^Error: Invariant (\w+) is violated", text, re.M)):
            result["kind"], result["name"] = "invariant", m.group(1)
        elif (m := re.search(r"^Error: Action property (\w+) is violated", text, re.M)):
            result["kind"], result["name"] = "action-property", m.group(1)
        elif "Error: Temporal properties were violated" in text:
            result["kind"] = "liveness"  # TLC does not say which: the caller asks property by property
        else:
            result["kind"] = "unreadable"
        if code not in (0, 12, 13):
            result["kind"] = "unreadable"  # killed or crashed: what it printed so far is not a result
        return code, result

    def tlc_liveness_failures(self, jar):
        """The temporal properties TLC finds violated, each checked alone (TLC does not name them)."""
        found = []
        for name in self.temporal:
            kind = self.run_tlc(jar, properties=[name])[1]["kind"]
            if kind == "liveness":
                found.append(name)
            elif kind != "ok":
                found.append(f"{name}:{kind}")  # a run nobody can read is not a pass
        return sorted(found)


def run_measured(command, cwd):
    """Run a command; return its exit code, stdout, stderr and the peak memory of it alone."""
    # wait4 gives the peak memory of this run alone (the checker and its children).
    with tempfile.TemporaryFile("w+") as out, tempfile.TemporaryFile("w+") as err:
        child = subprocess.Popen(command, cwd=cwd, stdout=out, stderr=err)
        _, status, usage = os.wait4(child.pid, 0)
        code = os.waitstatus_to_exitcode(status)
        out.seek(0)
        err.seek(0)
        stdout, stderr = out.read(), err.read()
    # ru_maxrss is bytes on macOS and kilobytes on Linux.
    return code, stdout, stderr, usage.ru_maxrss // (1 << 20 if sys.platform == "darwin" else 1 << 10)


def tlc_jar():
    """The pinned tla2tools.jar: `$TLC_JAR`, else a cached download. Its SHA256 must match the pin."""
    # Absolute: TLC runs in the model's directory, and must run the jar that was verified here.
    path = os.path.abspath(os.environ.get("TLC_JAR") or os.path.join(
        os.environ.get("XDG_CACHE_HOME") or os.path.expanduser("~/.cache"),
        "omnigraph-tla", f"tla2tools-{TLC_VERSION}.jar"))
    if not os.path.exists(path):
        if os.environ.get("TLC_JAR"):
            sys.exit(f"TLC_JAR={path} does not exist")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with urllib.request.urlopen(TLC_URL) as response, tempfile.NamedTemporaryFile(
                dir=os.path.dirname(path), delete=False) as partial:
            shutil.copyfileobj(response, partial)
        os.replace(partial.name, path)
    digest = hashlib.sha256(open(path, "rb").read()).hexdigest()
    if digest != TLC_SHA256:
        sys.exit(f"{path}: SHA256 {digest} is not the pinned {TLC_SHA256} ({TLC_URL}); "
                 "delete it, or update the pin on purpose")
    if shutil.which("java") is None:
        sys.exit("TLC needs java on the PATH")
    return path


def settle(config, checker, jar):
    """Run a configuration with the chosen checker(s). Return the lines to print, the results by
    checker and the problems found."""
    results, problems = {}, []
    if checker in ("everystate", "both"):
        start = time.time()
        code, result = config.run()
        result["seconds"] = int(time.time() - start)
        results["everystate"] = (code, result)
    if checker in ("tlc", "both") and config.tlc_skip is None:
        start = time.time()
        code, result = config.run_tlc(jar)
        if result["kind"] == "liveness":
            failing = config.tlc_liveness_failures(jar)
            result["name"] = ",".join(failing)  # a set: TLC checks every property in one run
        result["seconds"] = int(time.time() - start)
        results["tlc"] = (code, result)
    for checker_name, (code, result) in results.items():
        name = result.get("name")
        # A pass is a result that says so: an exit of 0 with output nobody can read is not one.
        kinds = {0: ("ok",), 12: ("invariant",), 13: ("action-property", "liveness")}
        good = code == config.expect and result["kind"] in kinds.get(config.expect, ()) and (
            config.expect == 0 or name == config.failure)
        if not good:
            want = f"{config.expect} {config.failure or ''}".strip()
            problems.append(f"{checker_name} exit={code} {result['kind']} {name or ''} expected={want}\n"
                            + result.get("output", ""))
    if len(results) == 2:
        problems += compare(config, results["everystate"][1], results["tlc"][1])
    return results, problems


def compare(config, es, tlc):
    """The differences between the two checkers on one configuration."""
    found = []
    if es["kind"] != tlc["kind"]:
        found.append(f"everystate: {es['kind']}, TLC: {tlc['kind']}")
    elif es["kind"] != "ok" and es.get("name") != tlc.get("name"):
        found.append(f"everystate names {es.get('name')}, TLC names {tlc.get('name')}")
    elif es["kind"] == "ok" and not config.simulate:
        # Exhaustive and passing: both visited every reachable state. (A failing run stops at its
        # first violation, so its counts depend on the search order and are not compared.)
        # With a VIEW, the state that stands for a class of equal views is the first one reached,
        # and its number of successors is not the same in each class member: the number of generated
        # states depends on the order of the search, the number of distinct states does not.
        for field in ("distinct",) if config.view else ("distinct", "generated"):
            if es.get(field) is None or es.get(field) != tlc.get(field):
                found.append(f"{field} states: everystate {es.get(field)}, TLC {tlc.get(field)}")
    return found


def mirror_problems(model, directory):
    listing = os.path.join(directory, "MIRRORS")
    if not os.path.exists(listing):
        return [f"{model}: no MIRRORS file (the files this model describes, one path per line)"]
    workflow = open(WORKFLOW).read()
    triggers = []
    for trigger, body in re.findall(r"^  (pull_request|push):\n((?:    .*\n)+)", workflow, re.M):
        listed = re.search(r"^    paths:\n((?:      .*\n)+)", body, re.M)
        # A line that is the entry and nothing else: a commented-out path is not one.
        entries = re.findall(r'^      - "([^"\n]+)"[ \t]*(?:#.*)?$', listed.group(1), re.M) if listed else []
        if any(entry.startswith("!") for entry in entries):
            return [f"tla.yml: `{trigger}` has a `!` exclusion in its paths; a later one can cancel a mirrored path"]
        triggers.append((trigger, set(entries)))
    found = []
    for line in open(listing):
        path = line.split("#")[0].strip()
        if not path:
            continue
        if not os.path.exists(os.path.join(ROOT, path)):
            found.append(f"{model}/MIRRORS: {path} does not exist")
        for trigger, entries in triggers:
            if path not in entries:
                found.append(f"{model}/MIRRORS: {path} is not a `paths:` entry of `{trigger}` in tla.yml")
    if len(triggers) != 2:
        found.append("tla.yml: expected a pull_request and a push trigger with paths")
    return found


def contract_addresses():
    """Every address docs/dev/contract.md defines (its "Addresses and marks"), and the pattern
    that finds one in a citation."""
    text = open(os.path.join(ROOT, CONTRACT)).read()
    kinds = re.findall(r"^\| \*\*(\w+)\*\* \|", text, re.M)  # the rows of the rules per kind
    columns = [cell.split()[0] for cell in re.search(r"^\| \| (sees .*) \|$", text, re.M).group(1).split("|")]
    section = lambda title: text.split(f"\n## {title}\n")[1].split("\n## ")[0]
    boundary = section("Boundary")
    defined = set(re.findall(r"^\*\*(E\d+)\.", text, re.M))  # a rule for every operation
    defined |= set(re.findall(r"^\| `(G\d+)` \|", section("Gaps"), re.M))
    defined |= set(re.findall(r"^\| `(D\d+)`[ †]*\|", section("Decisions"), re.M))
    defined |= set(re.findall(r"^\d+\. `(\w+:\d+)`", text, re.M))  # a detail of one kind
    defined |= {f"{kind}.{column}" for kind in kinds for column in columns}
    defined |= {f"{a}+{b}" for at, a in enumerate(kinds) for b in kinds[at:]}
    defined |= {"Boundary, " + name for name in re.findall(r"^- \*\*([^*]+)\.\*\*", boundary, re.M)}
    kind = "|".join(kinds)
    pattern = re.compile(rf"\b[EGD]\d+(?![\w:])|\b(?:{kind})(?::\d+|\.\w+|\+\w+)(?![\w:])"
                         rf"|Boundary, [A-Z][a-z]+(?: [a-z]+)*")
    return defined, pattern


def citation(text, pattern):
    """What follows `contract:` in a comment, up to the end of its first sentence: the addresses
    it lists, or "none", and what is wrong with it."""
    listed, _, rest = text.partition(". ")
    listed = listed.strip().rstrip(".")
    if re.match(r"none\b", listed):
        wrong = None if listed == "none" and rest.strip() else "`contract: none.` is followed by the reason"
        return "none", wrong
    addresses = pattern.findall(listed)
    left = re.sub(r"[\s,()]", "", pattern.sub("", listed))
    if left or not addresses:
        return addresses, (f"`contract: {listed}` is a list of contract addresses and nothing else "
                           f"(`E4, write:3 (G2).` then the prose); `{left or listed}` is not one")
    return addresses, None


def citation_problems():
    """Rule 4, second half: every address a module cites after the word `contract` exists, and a
    `contract:` comment is a list of addresses, or `none` and the reason."""
    defined, pattern = contract_addresses()
    found = []
    for directory, _, names in sorted(os.walk(HERE)):
        for name in sorted(names):
            path = os.path.join(directory, name)
            if not name.endswith(".tla") or os.path.islink(path):
                continue
            for number, line in enumerate(open(path), 1):
                where = f"{os.path.relpath(path, HERE)}:{number}"
                listed = re.search(r"\\\*\s*contract:\s*(.*)", line)
                if listed and (wrong := citation(listed.group(1), pattern)[1]):
                    found.append(f"{where}: {wrong}")
                cited = re.search(r"\bcontract\b(.*)", line)
                for address in pattern.findall(cited.group(1)) if cited else []:
                    if address not in defined:
                        found.append(f"{where}: cites `{address}`, which {CONTRACT} does not define")
    return found


def promises(model, directory, configs):
    """Rule 4, first half: every checked property cites a contract statement, or `none`.
    Returns the problems and, for each property, what its comment cites."""
    _, pattern = contract_addresses()
    # Block comments are blanked: a definition that is commented out cites nothing.
    lines = blank_blocks(open(os.path.join(directory, model + ".tla")).read()).split("\n")
    found, cites = [], {}
    for name in sorted({name for config in configs for name in config.properties}):
        at = next((i for i, line in enumerate(lines) if re.match(rf"{re.escape(name)}\s*==", line)), None)
        if at is None:
            found.append(f"{model}: {name} is checked and {model}.tla does not define it")
            continue
        # One comment may stand above a run of one-line definitions (a table of probes). Only a
        # one-line definition shares it: a definition that continues on the next line has its own.
        # One line: the next line that is neither blank nor a comment starts a definition or is a
        # separator, so nothing continues this one.
        def one_line(i):
            if not re.match(r"\w+(\(.*\))?\s*==.*\S", lines[i]):
                return False
            rest = [line for line in lines[i + 1:] if line.strip() and not line.startswith("\\*")]
            return not rest or bool(re.match(r"\w+(\(.*\))?\s*==|[-=]{4}", rest[0]))
        while one_line(at) and at > 0 and one_line(at - 1):
            at -= 1
        comment = []
        while at > 0 and lines[at - 1].startswith("\\*"):
            at -= 1
            comment.insert(0, lines[at])
        cited = [re.search(r"\\\*\s*contract:\s*(.*)", line) for line in comment]
        cited = [citation(match.group(1), pattern)[0] for match in cited if match]
        if not any(cited):
            found.append(f"{model}: the comment above {name} names no contract statement "
                         f"(`\\* contract: E4.`, or `\\* contract: none.` and why)")
        cites[name] = sorted({a for listed in cited if listed != "none" for a in listed})
    return found, cites


def coverage(models):
    """The contract statements the models cite: statement, the properties that cite it, and the
    configurations whose named failure is that property."""
    rows = {}
    for model in models:
        directory = os.path.join(HERE, model)
        configs = [Config(model, os.path.join(directory, name))
                   for name in sorted(os.listdir(directory)) if name.endswith(".cfg")]
        for name, addresses in promises(model, directory, configs)[1].items():
            planted = sorted(config.name[len(model) + 1:] for config in configs
                             if config.expect and config.failure == name)
            for address in addresses:
                rows.setdefault(address, []).append(f"{model}.{name} (fails in: {', '.join(planted) or 'none'})")
    order = lambda address: (re.sub(r"\d+", "", address), [int(n) for n in re.findall(r"\d+", address)])
    for address in sorted(rows, key=order):
        for at, row in enumerate(rows[address]):
            print(f"{address if at == 0 else '':<22} {row}")
    return 0


def main(argv):
    sys.stdout.reconfigure(line_buffering=True)  # a run that is killed still shows how far it got
    checker = "everystate"
    if "--checker" in argv:
        at = argv.index("--checker")
        checker = argv[at + 1] if at + 1 < len(argv) else ""
        argv = argv[:at] + argv[at + 2:]
        if checker not in ("everystate", "tlc", "both"):
            sys.exit("--checker takes everystate, tlc or both")
    options = {arg for arg in argv if arg.startswith("-")}
    if unknown := options - {"--full", "--manual", "--list", "--coverage"}:
        sys.exit(f"unknown option {' '.join(sorted(unknown))} (the usage is at the top of check.py)")
    full, manual, listing = "--full" in options, "--manual" in options, "--list" in options
    chosen = [arg for arg in argv if not arg.startswith("-")]
    # A model is a directory `<Model>` that holds `<Model>.tla`. A directory with a module or a
    # configuration and no module of its own name would be left out without a word.
    models, failed = [], False
    for name in sorted(os.listdir(HERE)):
        inside = os.listdir(os.path.join(HERE, name)) if os.path.isdir(os.path.join(HERE, name)) else []
        if name + ".tla" in inside:
            models.append(name)
        elif any(entry.endswith((".tla", ".cfg")) for entry in inside):
            print(f"FAIL {name}/ holds a module or a configuration and no {name}.tla")
            failed = True
    if unknown := [name for name in chosen if name not in models]:
        sys.exit(f"no model named {' '.join(unknown)} (the models: {' '.join(models) or 'none'})")
    if not models:
        sys.exit("no model under " + HERE)
    for problem in citation_problems():
        print("FAIL", problem)
        failed = True
    if "--coverage" in options:
        return coverage([model for model in models if not chosen or model in chosen]) or int(failed)
    jar = tlc_jar() if checker != "everystate" and not listing else None
    for model in models:
        if chosen and model not in chosen:
            continue
        directory = os.path.join(HERE, model)
        for problem in mirror_problems(model, directory):
            print("FAIL", problem)
            failed = True
        module = strip_comments(open(os.path.join(directory, model + ".tla")).read())
        extends = re.search(r"\bEXTENDS\s+(\w+(?:\s*,\s*\w+)*)", module)  # the list may span lines
        if extends and "ObjectStore" in re.split(r"\s*,\s*", extends.group(1)):
            link = os.path.join(directory, "ObjectStore.tla")
            if not os.path.islink(link) or os.path.realpath(link) != os.path.join(os.path.realpath(HERE), "ObjectStore.tla"):
                print(f"FAIL {model}/ObjectStore.tla is not a link to ../ObjectStore.tla")
                failed = True
        configs = [Config(model, os.path.join(directory, name))
                   for name in sorted(os.listdir(directory)) if name.endswith(".cfg")]
        if not configs:
            print(f"FAIL {model} has no configuration: nothing checks it")
            failed = True
        for problem in promises(model, directory, configs)[0]:
            print("FAIL", problem)
            failed = True
        planted, passed = set(), 0
        for config in configs:
            for problem in config.problems():
                print(f"FAIL {config.name}: {problem}")
                failed = True
            if config.problems():
                continue
            if (config.skip == "skip" and not full) or (config.skip == "manual" and not manual):
                print(f"SKIP {config.name} (ci: {config.skip}; runs with --{'full' if config.skip == 'skip' else 'manual'})")
                continue
            if listing:
                print(f"     {config.name} expect={config.expect} {config.failure or ''}"
                      + (f" (no TLC: {config.tlc_skip})" if config.tlc_skip else ""))
                continue
            if checker == "tlc" and config.tlc_skip is not None:
                print(f"SKIP {config.name} (tlc: skip {config.tlc_skip})")
                continue
            if checker == "both" and config.tlc_skip is not None:
                print(f"note {config.name}: TLC does not check it ({config.tlc_skip})")
            results, problems = settle(config, checker, jar)
            summaries = []
            for checker_name, (code, result) in results.items():
                summaries.append(
                    f"[{checker_name}] {result['kind']} {result.get('name') or ''} "
                    f"generated={result.get('generated')} distinct={result.get('distinct')} "
                    f"depth={result.get('depth')} {result['seconds']}s peak={result.get('peak_mb')}MB")
            if not problems:
                code = next(iter(results.values()))[0]
                print(f"ok   {config.name} exit={code} " + " ".join(summaries))
                if config.expect != 0:
                    planted.add(config.failure)
                passed += config.expect == 0
            else:
                print(f"FAIL {config.name} " + " ".join(summaries))
                for problem in problems:
                    print("  " + problem.replace("\n", "\n  "))
                failed = True
        if listing:
            continue
        if not passed:
            print(f"FAIL {model}: no passing configuration ran in this tier, so nothing was checked to hold")
            failed = True
        # Rule 1, reversed: a planted property passes somewhere, or is listed `only-fails`.
        holds = {name for config in configs if config.expect == 0 for name in config.properties}
        exempt = set().union(*(config.only_fails for config in configs)) if configs else set()
        for name in sorted({config.failure for config in configs if config.expect} - holds - exempt):
            print(f"FAIL {model}: {name} is planted to fail and no passing configuration checks it "
                  f"(add it to one, or `\\* only-fails: {name} <why>`)")
            failed = True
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

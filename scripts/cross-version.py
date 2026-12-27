#!/usr/bin/env python3
"""Compare every GQT case the GQ 2 merge base and this tree share.

The GQ 2 side is the `omnigraph-gqt` runner built from the pinned merge
base with main (`.github/gq-2-commit`), sharing only the scripted request
gate with this tree's runner (docs/dev/test-ownership.md). Each side links
its own engine. For each case path present at both
commits, each side runs its own text of the case: the merge base's case with
the GQ 2 runner, this tree's case with the current one. GQ 2 text
written after the merge base lives in this tree under `GQ_2_DIR`, each
case paired with the case of the same path under `CASES_DIR`, its hand
rewrite; the GQ 2 runner runs the first and the current runner the
second, as for a case of the merge base.

Both texts get one rewrite before they run: their `--- runner` section is
replaced by a single deterministic-simulation environment (in-memory store,
seed 0), whose diagnostic trace (`--trace`) records every step's result as
evidence: the Arrow schema and rows of a read (sorted when the step's rows are
unordered), a write's affected counts, and every error. Nothing else of the
case changes, and both sides get the same rewrite, so a difference is the
engines', not the environment's.

Steps pair by operation signature in sequence order. Results are compared per
binding and session. The ledger sums store requests across loop iterations
for each numbered step. Concurrent workers have separate ledger slots.
For each result pair the script
compares the column names, the Arrow column types, the rows (as an unordered
multiset unless both steps' rows are ordered), the affected counts, and the
error: whether the step failed, and its diagnostic code (`T7`, `Q018`, ...)
when either side prints one. A difference passes only when
`crates/omnigraph-gqt/cross-version.tsv` lists it, keyed by case, step and
aspect, naming the bullet of the GQ 3 RFC's Compatibility and reversibility
section that sanctions it (`BULLETS` below) and why. Rows still under review
(`OPEN`) pass with a warning and are counted separately. A listed row that matches
no difference fails too, so the table never outlives what it excuses.

    cross-version.py run --gq-2-runner BIN --current-runner BIN \\
        --base-ref SHA --work DIR [--jobs N] [--case PATH ...]
    cross-version.py --self-test
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
CASES_DIR = "crates/omnigraph-gqt/cases"
# GQ 2 text kept in this tree (a repro of a respelling defect found
# after the merge base), each case the GQ 2 side of the case of the same
# path under CASES_DIR.
GQ_2_DIR = "crates/omnigraph-gqt/gq-2"
TABLE = ROOT / "crates/omnigraph-gqt/cross-version.tsv"
ASPECTS = ("columns", "types", "rows", "affected", "error", "steps", "requests")

# The bullets of the RFC's "Compatibility and reversibility" section a table
# row may cite, each with the sentence that sanctions a difference. A row
# names one key; the key is the citation, the sentence what a reviewer checks.
BULLETS = {
    "language.integer-range": "Language: an integer literal compared with an integer property must fit its range (`T3`).",
    "language.untyped-empty-list": "Language: a bare `[]` needs a context that determines its element type (`T7`).",
    "language.full-text-value": "Language: a full-text call read as a value in `return`, `order` or an aggregate is accepted (`T35`).",
    "writes.selection": "Write selection: a later group that selects on a type an earlier group changes is refused (`T91`), even for disjoint predicates.",
    "language.rrf-identical-arms": "Language: an `rrf` whose arms are identical becomes a type error with no rewrite; rewritten by hand.",
    "language.rrf-two-bindings": "Language: an `rrf` whose arms rank two bindings becomes a type error with no rewrite; rewritten by hand.",
    "language.grouped-order-meta-field": "Language: an order key over grouped rows that is a meta-field neither returned nor a key is refused.",
    "language.accepted-block-compared": "Language: a block compared with a column (`T40`) is accepted.",
    "language.accepted-unbound-triple": "Language: a triple with neither end bound (`T5`) is accepted.",
    "language.accepted-order-key-not-returned": "Language: an order key that is not a return item (`T42`) is accepted.",
    "language.accepted-item-beside-aggregates": "Language: a Boolean or property item beside aggregates (`T9`, `T58`) is accepted.",
    "language.accepted-lexical-under-not-or": "Language: a lexical predicate under `not` or `or` (`T38`) is accepted.",
    "language.diagnostic": "Language: removed GQ 2 forms fail with a diagnostic. Text that still compiles can change results.",
    "schema.reserved-edge-renamed": "Schema: an edge named with a reserved word, `edge In`, is refused in a schema being admitted and respelled once under `@rename_from`, which keeps its identity and data; a row naming the edge's type names the new one.",
    "results.index-state": "Results: rows change where GQ 2's answer depended on index state.",
    "results.letter-case": "Results: rows change where GQ 2's answer depended on letter case.",
    "results.full-text-analysis": "Results: rows change on every full-text field where GQ 2's analysis differs from its profile (`english_v1` by default: the token filter, the stop list's stems and NFC).",
    "results.bm25-f64": "Results: `bm25` scores are `bm25_v1`'s `F64` on every field, where GQ 2 gave Lance's `F32`.",
    "results.full-text-index-required": "Results: a read that GQ 2 refused with `FullTextIndexRequired` returns rows.",
    "results.fusion-window": "Results: fusion rows can change when a filtered arm fills its window independently of the page limit, and a fusion result loses the fan-out rows and population columns today's carries.",
    "results.limit-tie-rule": "Results: a read with `limit` and no `order` returns the first rows under the tie rule rather than the first rows a scan yields.",
    "results.signed-zero": "Results: numeric predicates treat the two signs of zero as equal, including membership tests and write selections (read:10).",
    "results.integer-float-comparison": "Results: an integer property compared with a whole-number float literal compares as `F64`.",
    "results.distance-rename": "Language (respelling map): an unaliased `nearest` column `d._distance` becomes `_distance`, the one rename the fixed map carries.",
    "results.null-order": "Results: an `order` key without `nulls` over an expression that can be null puts nulls last ascending and first descending, the reverse of GQ 2, so such a read returns its null rows at the other end.",
    "results.hop-range-self-loop": "Results: a hop range other than the single hop no longer returns its start node through a self-loop, since the start is at distance 0 and the range starts at 1 (section 2's `Expand` row).",
    "results.avg-exact-integer": "Results: `avg` over integers is computed exactly and rounded once to `F64`, where GQ 2 summed in `F64`, so its value changes only where that sum lost precision.",
    "results.float-sum-exact": "Results: `sum` and `avg` over floats are computed exactly and rounded once, where GQ 2 added in `F64` in the order rows arrived, so a value changes in its last bits where that order lost precision, and no longer changes with the order rows are read in.",
    "results.bm25-score-rename": "Results: a full-text score GQ 2 returned as `<binding>._score` is the `_score` column, the same rename the fixed map makes for `_distance`.",
    "results.mutation-where-lexical": "Results: a lexical predicate in a write's `where` is accepted, as in a read (`T38` lifted).",
    "settings.engine-setting-removed": "Settings and introspection: the `engine` setting, whose only value since 0.12 is `v2` and which changes nothing, is removed: `set engine = v2;` and `OMNIGRAPH_ENGINE` are refused as an unknown setting, with a fix that deletes the line.",
    "settings.catalogue-operators": "Settings and introspection: the catalogue's operator rows describe GQ 3's operators, so a read of them returns different rows.",
}

# Why a step's store requests may rise (aspect `requests`, under
# `--measure`): a rise is a difference like any other and passes only when a
# row names one of these.
COSTS = {
    "cost.exact-lexical-scan": "RFC section 4: the exact lexical scan answers every `match_terms` and `bm25`, and no query reads a full-text index, so a lexical read reads its text column's data files.",
    "cost.key-string-btree": "RFC section 4, Scalar indexes: a String with `@key` and no `@index` gets a BTREE only, where GQ 2 built it a full-text index, so maintenance that catches a lagging index up rebuilds that BTREE whole too, reading the key column and writing the BTREE's files.",
    "cost.signed-zero": "Results: a delete that now matches zero publishes a change and the next write reads its deletion file.",
    "cost.accepted-refusal": "Compatibility, Language: a text GQ 2 refused is accepted, so the step runs a read where GQ 2 refused before reading.",
    # Compatibility, Store requests. The ceiling belongs to the individual
    # step in the table, including a refusal or a read after one.
    "cost.scalar-probe": "Probing a scalar index can cost more than a scan on a small fragment.",
    "cost.cold-index-page": "Concurrent searches of one filter can each fetch the same uncached index page.",
    "cost.late-materialization": "A pushed filter can read matching identities separately.",
    "cost.fusion-window-refill": "Refilling a filtered ranking can run every arm again.",
    "cost.group-selection": "A group selects its targets before checking its sinks, even on refusal.",
    "cost.cold-branch": "Another branch finishes last, leaving its coordinator warm instead.",
    "cost.cold-version": "The load or input refusal leaves the next reader to open the table version.",
}

# Differences this branch makes that no Compatibility bullet names. A row may
# cite one of these keys so that the job stays a check of everything else,
# but it is not a sanction: the job prints every such row as a warning, and
# the key leaves this list when the RFC's Compatibility section decides it
# (adds a bullet, which a row then cites) or the branch reverts the change.
OPEN: dict[str, str] = {}

DIAGNOSTIC_CODE = re.compile(r"\b([QTPL]\d{1,3})\b")


# --------------------------------------------------------------------------
# Case text
# --------------------------------------------------------------------------

RUNNER_BODY = (
    "timeout_ms: {timeout}\n"
    "environments:\n"
    "  - target: omnigraph-engine-dst\n"
    "    storage: in-memory-object-store\n"
    "    seeds: [0]\n"
)


def simulated(text: str, timeout_ms: int = 60000) -> str:
    """The case with its runner section replaced by one DST environment."""
    lines = text.splitlines(keepends=True)
    out: list[str] = []
    i = 0
    replaced = False
    while i < len(lines):
        if lines[i].rstrip("\r\n") == "--- runner" and not replaced:
            out.append(lines[i])
            i += 1
            while i < len(lines) and not lines[i].startswith("--- "):
                i += 1
            out.append(RUNNER_BODY.format(timeout=timeout_ms))
            replaced = True
            continue
        out.append(lines[i])
        i += 1
    if not replaced:
        raise ValueError("the case has no `--- runner` section")
    return "".join(out)


# --------------------------------------------------------------------------
# Observations
# --------------------------------------------------------------------------


@dataclass
class Observation:
    """What one step answered: a read's columns, types and rows, a write's
    affected counts, or the error it failed with."""

    columns: list[str] | None = None
    types: list[str] | None = None
    rows: list | None = None
    ordered: bool = False
    affected: tuple[int, int] | None = None
    error: str | None = None
    extra: list = field(default_factory=list)

    def code(self) -> str | None:
        if self.error is None:
            return None
        found = DIAGNOSTIC_CODE.search(self.error)
        return found.group(1) if found else None

    def to_json(self) -> dict:
        return {
            "columns": self.columns,
            "types": self.types,
            "rows": self.rows,
            "ordered": self.ordered,
            "affected": list(self.affected) if self.affected else None,
            "error": self.error,
        }


def step_key(row: dict) -> tuple:
    binding = row.get("loop_binding")
    return (
        int(row.get("step") or 0),
        json.dumps(binding, sort_keys=True) if binding is not None else "",
        str(row.get("session") or ""),
    )


ERROR_OBSERVATION = re.compile(r"actual (?:[a-z ]+ )?error: (.*)", re.S)


OPERATION = re.compile(r"operation: ordinal=\d+ .*? expected=(\w+)(.*)", re.S)
DECLARATION_NAME = re.compile(r'\bname: "([^"]*)"')
CSV_SECTION = re.compile(r"^---[ \t]+csv[ \t]+(\S+)", re.M)
LOAD_SOURCE = re.compile(r'LoadStmt \{ source: "(file://[^"]*/)([^"/]+)"')
ORDINAL_FIELD = re.compile(r"ordinal: \d+,? ?")


def signature(text: str, csv_names: frozenset[str] = frozenset()) -> str:
    """What identifies a step across the two texts of a case: its kind and its
    declared query name, or for a step without one its parsed statement."""
    found = OPERATION.match(text)
    if not found:
        return text
    kind, rest = found.groups()
    if kind in ("Query", "Mutate"):
        name = DECLARATION_NAME.search(rest)
        return f"{kind}:{name.group(1) if name else ''}"
    # Case.materialize_csv_fixtures prepends a fresh directory per run.
    # Only strip it from a declared fixture. Keep the target and mode.
    if kind == "Control" and csv_names:
        source = LOAD_SOURCE.search(rest)
        if source and source.group(2) in csv_names:
            rest = rest[:source.start(1)] + rest[source.end(1):]
    return f"{kind}:{ORDINAL_FIELD.sub('', rest)[:160]}"


def observations(
    trace: Path, csv_names: frozenset[str] = frozenset()
) -> tuple[dict[tuple, Observation], list[tuple[tuple, str]]]:
    """Every step's observation from one attempt's diagnostic trace, and the
    steps in the order they ran, each with its signature."""
    steps: dict[tuple, Observation] = {}
    order: list[tuple[tuple, str]] = []
    with trace.open() as handle:
        for line in handle:
            row = json.loads(line)
            kind = row.get("kind")
            if kind == "observation" and str(row.get("text", "")).startswith("operation: "):
                key = step_key(row)[:2]
                if not order or order[-1][0] != key:
                    order.append((key, signature(row["text"], csv_names)))
            if kind == "evidence":
                record = row.get("record")
                value = row.get("value") or {}
                obs = steps.setdefault(step_key(row), Observation())
                if record == "query_result":
                    obs.columns = [f["name"] for f in value.get("schema", [])]
                    obs.types = [
                        f"{f['type']}{'' if f.get('nullable', True) else ' not null'}"
                        for f in value.get("schema", [])
                    ]
                    rows = value.get("rows")
                    if isinstance(rows, dict) and "Ok" in rows:
                        obs.rows = rows["Ok"]
                    elif isinstance(rows, dict) and "Err" in rows:
                        obs.error = f"rows unreadable: {rows['Err']}"
                    obs.ordered = bool(value.get("ordered"))
                elif record == "query_error":
                    obs.error = value.get("message", "")
                elif record == "parameter_error":
                    obs.error = value.get("message", "")
                elif record == "mutation_result":
                    if "error" in value:
                        obs.error = value["error"]
                    else:
                        obs.affected = (value.get("nodes", 0), value.get("edges", 0))
            elif kind == "observation" and row.get("step"):
                text = row.get("text", "")
                found = ERROR_OBSERVATION.match(text)
                if found:
                    obs = steps.setdefault(step_key(row), Observation())
                    if obs.error is None:
                        obs.error = found.group(1)
    return steps, order


def align(old: list[tuple[tuple, str]], new: list[tuple[tuple, str]]) -> dict[tuple, tuple]:
    """Current step -> GQ 2 step: equal signatures in sequence order, and
    within a replaced run of equal length, position for position."""
    import difflib

    matcher = difflib.SequenceMatcher(
        a=[sig for _, sig in old], b=[sig for _, sig in new], autojunk=False
    )
    pairs: dict[tuple, tuple] = {}
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "equal" or (tag == "replace" and i2 - i1 == j2 - j1):
            for k in range(i2 - i1):
                pairs[new[j1 + k][0]] = old[i1 + k][0]
    return pairs


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def differences(old: Observation, new: Observation) -> list[tuple[str, str]]:
    """The aspects in which two observations of one step differ, each with a
    one-line description."""
    found: list[tuple[str, str]] = []
    if (old.error is None) != (new.error is None):
        found.append(
            (
                "error",
                f"GQ 2 {'failed: ' + short(old.error) if old.error else 'succeeded'}; "
                f"current {'failed: ' + short(new.error) if new.error else 'succeeded'}",
            )
        )
        return found
    if old.error is not None:
        if old.code() != new.code():
            found.append(
                ("error", f"code {old.code() or '(none)'} became {new.code() or '(none)'}")
            )
        return found
    if old.columns is not None or new.columns is not None:
        if old.columns != new.columns:
            found.append(("columns", f"{old.columns} became {new.columns}"))
        elif old.types != new.types:
            found.append(("types", f"{old.types} became {new.types}"))
        old_rows = old.rows or []
        new_rows = new.rows or []
        if old.ordered and new.ordered:
            same = [canonical(r) for r in old_rows] == [canonical(r) for r in new_rows]
        else:
            same = Counter(canonical(r) for r in old_rows) == Counter(
                canonical(r) for r in new_rows
            )
        if not same:
            found.append(
                ("rows", f"{len(old_rows)} rows became {len(new_rows)}, contents differ")
            )
    if old.affected != new.affected:
        found.append(("affected", f"{old.affected} became {new.affected}"))
    return found


def short(text: str | None, limit: int = 160) -> str:
    if text is None:
        return ""
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


# --------------------------------------------------------------------------
# The sanctioned table
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Sanction:
    case: str
    step: str
    aspect: str
    bullet: str
    why: str
    line: int
    request_limit: int | None


def read_table(path: Path) -> list[Sanction]:
    """Rows of case, step, aspect, bullet and why. Only request rows add
    a maximum total, measured across all iterations. `#` comments and
    blank lines are ignored; `step` is an ordinal or `*` for every step."""
    rows: list[Sanction] = []
    errors: list[str] = []
    for number, raw in enumerate(path.read_text().splitlines(), start=1):
        if not raw.strip() or raw.startswith("#"):
            continue
        parts = raw.split("\t")
        if len(parts) < 5:
            errors.append(f"{path.name}:{number}: expected at least 5 tab-separated fields")
            continue
        case, step, aspect, bullet, why, *extra = (p.strip() for p in parts)
        limit = None
        if aspect == "requests":
            if not re.fullmatch(r"[1-9][0-9]*", step):
                errors.append(f"{path.name}:{number}: a request budget needs one current step")
                continue
            if len(extra) != 1 or not re.fullmatch(r"[1-9][0-9]*", extra[0]):
                errors.append(f"{path.name}:{number}: a request row needs a positive maximum total")
                continue
            limit = int(extra[0])
        elif extra:
            errors.append(f"{path.name}:{number}: only requests take a maximum total")
        if not (step == "*" or step.isdigit() or (step.startswith("gq2:") and step[4:].isdigit())):
            errors.append(
                f"{path.name}:{number}: step `{step}` is not a current ordinal, `gq2:<ordinal>` or `*`"
            )
        if aspect not in ASPECTS:
            errors.append(f"{path.name}:{number}: aspect `{aspect}` is not one of {', '.join(ASPECTS)}")
        if aspect == "requests":
            if bullet not in COSTS and bullet not in OPEN:
                errors.append(f"{path.name}:{number}: `{bullet}` names no cost reason")
        elif bullet not in BULLETS and bullet not in OPEN:
            errors.append(f"{path.name}:{number}: bullet `{bullet}` names no Compatibility bullet")
        if len(why) < 20:
            errors.append(f"{path.name}:{number}: the reason is missing or too short to review")
        rows.append(Sanction(case, step, aspect, bullet, why, number, limit))
    keys = Counter((r.case, r.step, r.aspect) for r in rows)
    for key, count in keys.items():
        if count > 1:
            errors.append(f"{path.name}: {key} is listed {count} times")
    if errors:
        raise SystemExit("\n".join(errors))
    return rows


def sanctioned(rows: list[Sanction], case: str, step: str, aspect: str) -> Sanction | None:
    for row in rows:
        if row.case == case and row.aspect == aspect and row.step in (step, "*"):
            return row
    return None


def classify(rows: list[Sanction], findings: list[dict]) -> set[int]:
    """Track a matched row even when the finding exceeds its budget.
    Telling the author to remove that row as stale would hide the regression."""
    used: set[int] = set()
    for finding in findings:
        row = sanctioned(rows, finding["case"], finding["step"], finding["aspect"])
        if row is None:
            continue
        used.add(row.line)
        if row.request_limit is not None and finding["requests"] > row.request_limit:
            finding["detail"] += f" (maximum {row.request_limit})"
        else:
            finding["bullet"] = row.bullet
    return used


# --------------------------------------------------------------------------
# Running
# --------------------------------------------------------------------------


def paired_cases(base_ref: str) -> list[tuple[str, str]]:
    """(merge-base path, current path) of every case present at both commits:
    the same path, or a path git's rename detection pairs (the corpus moved
    `cases/v2/` to `cases/` in the break)."""

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(ROOT), *args], check=True, capture_output=True, text=True
        ).stdout

    base = {
        line for line in git("ls-tree", "-r", "--name-only", base_ref, "--", CASES_DIR).splitlines()
        if line.endswith(".gqt")
    }
    current = {str(p.relative_to(ROOT)) for p in (ROOT / CASES_DIR).rglob("*.gqt")}
    pairs = {path: path for path in base & current}
    for line in git("diff", "-M", "--name-status", base_ref, "--", CASES_DIR).splitlines():
        parts = line.split("\t")
        if parts[0].startswith("R") and len(parts) == 3 and parts[2] in current:
            pairs[parts[1]] = parts[2]
    pairs.update(in_tree_pairs(ROOT))
    return sorted(pairs.items(), key=lambda pair: pair[1])


def in_tree_pairs(root: Path) -> dict[str, str]:
    """(GQ 2 path, current path) of every case under `GQ_2_DIR`:
    the case of the same path under `CASES_DIR` is its hand rewrite, which
    must exist."""
    pairs = {}
    for path in sorted((root / GQ_2_DIR).rglob("*.gqt")):
        relative = path.relative_to(root / GQ_2_DIR)
        current = Path(CASES_DIR) / relative
        if not (root / current).is_file():
            raise SystemExit(
                f"{path.relative_to(root)} has no hand rewrite at {current}: "
                "an in-tree GQ 2 case pairs with the case of the same path under the corpus"
            )
        pairs[str(path.relative_to(root))] = str(current)
    return pairs


def gq_2_text(base_ref: str, path: str) -> str:
    """A pair's GQ 2 text: this tree's file under `GQ_2_DIR`, else
    the merge base's case."""
    if path.startswith(GQ_2_DIR + "/"):
        return (ROOT / path).read_text()
    return base_text(base_ref, path)


def base_text(base_ref: str, path: str) -> str:
    return subprocess.run(
        ["git", "-C", str(ROOT), "show", f"{base_ref}:{path}"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


@dataclass
class SideResult:
    status: str
    steps: dict[tuple, Observation]
    order: list
    message: str = ""
    failure: tuple | None = None
    costs: dict = field(default_factory=dict)


def request_replay_mismatch(artifacts: Path) -> bool:
    """The runner uses replay_mismatch for any disagreement, even a lost worker.
    Only two successful executions differing solely in I/O evidence qualify.
    """
    reports = list(artifacts.glob("invocation-*.json"))
    if len(reports) != 1:
        return False
    report = json.loads(reports[0].read_text())
    error = report["result"].get("Err", "")
    if not error.startswith("replay_mismatch:") or len(error.splitlines()) != 1:
        return False
    attempts = report["attempts"]
    if [a["replay"] for a in attempts] != [0, 1]:
        return False
    observed = []
    io = []
    for attempt in attempts:
        worker = attempt["outcome"].get("Ok")
        if not worker or worker["code"] != "passed" or worker["result"] != {"Ok": None}:
            return False
        # Compare the same fields as dst_runner::replay_difference. The
        # measurements include elapsed time and bytes, which it excludes.
        worker.pop("measurements", None)
        evidence = worker["evidence"]
        worker["evidence"] = [row for row in evidence if row["kind"] != "io"]
        observed.append((attempt["environment"], attempt["seed"], worker))
        io.append([row for row in evidence if row["kind"] == "io"])
    return observed[0] == observed[1] and io[0] != io[1]


def only_request_replays_failed(*sides: SideResult) -> bool:
    failed = [side for side in sides if side.status != "passed"]
    return bool(failed) and all(
        side.status == "request_mismatch" and side.failure is None for side in failed
    )


def paired_publisher(old: str, new: str) -> str:
    """Run both versions on the same catalog. GQT validates the headers."""
    for text in (old, new):
        for line in text.splitlines():
            if line.startswith("--- "):
                break
            if line == "# catalog: log":
                return "graph_log"
    return "off"


def run_side(
    runner: Path,
    text: str,
    work: Path,
    relative: str,
    timeout_s: int,
    publisher: str,
    reuse: bool = False,
    measure: bool = False,
) -> SideResult:
    csv_names = frozenset(CSV_SECTION.findall(text))
    case_path = work / "cases" / relative
    artifacts = work / "artifacts" / relative
    status_file = artifacts / "status.json"
    if reuse and status_file.exists():
        saved = json.loads(status_file.read_text())
        return read_side(artifacts, saved["status"], saved["message"], csv_names)
    case_path.parent.mkdir(parents=True, exist_ok=True)
    case_path.write_text(simulated(text))
    if artifacts.exists():
        shutil.rmtree(artifacts)
    artifacts.mkdir(parents=True)
    env = dict(os.environ)
    env["OMNIGRAPH_GQ_SECOND_PUBLISHER"] = publisher
    env.setdefault("RUST_MIN_STACK", "16777216")
    env.pop("OMNIGRAPH_GQ_BLESS", None)
    try:
        proc = subprocess.run(
            [str(runner), str(case_path), "--trace", "--artifacts", str(artifacts)]
            + (["--measure"] if measure else []),
            capture_output=True,
            text=True,
            timeout=timeout_s,
            env=env,
            cwd=str(work),
        )
        output = proc.stdout + proc.stderr
        status = "passed" if proc.returncode == 0 else "failed"
    except subprocess.TimeoutExpired:
        output = f"timed out after {timeout_s} s"
        status = "timeout"
    # The output opens with trace paths; its end holds the verdict.
    tail = " ".join(output.split())[-900:]
    status_file.write_text(json.dumps({"status": status, "message": tail}))
    return read_side(artifacts, status, tail, csv_names)


def read_side(artifacts: Path, status: str, message: str, csv_names: frozenset[str]) -> SideResult:
    traces = sorted((artifacts / "trace").glob("*.jsonl")) if (artifacts / "trace").exists() else []
    first = None
    for trace in traces:
        with trace.open() as handle:
            start = json.loads(handle.readline())
        if start.get("replay") == 0:
            first = trace
            break
    # A catalog mismatch is a successful GQT invocation with no selected
    # workers. Two such invocations cannot establish agreement.
    if first is None and status == "passed":
        return SideResult("failed", {}, [], f"missing replay 0 trace: {message}")
    steps, order = observations(first, csv_names) if first else ({}, [])
    if status == "failed" and request_replay_mismatch(artifacts):
        status = "request_mismatch"
    return SideResult(
        status,
        steps,
        order,
        message,
        failed_assertion(first, csv_names) if first else None,
        step_costs(artifacts),
    )


def step_costs(artifacts: Path) -> dict[int, dict[str, int]]:
    """Each step's store metrics under `--measure` (seed 0): `requests` and
    one count per `<realm>_<kind>.<verb>` class."""
    costs: dict[int, dict[str, int]] = {}
    cost_dir = artifacts / "cost"
    if not cost_dir.exists():
        return costs
    for tsv in sorted(cost_dir.glob("*.tsv")):
        with tsv.open() as handle:
            header = handle.readline().rstrip("\n").split("\t")
            for line in handle:
                row = dict(zip(header, line.rstrip("\n").split("\t")))
                if row.get("slot") != "step" or row.get("seed") != "0":
                    continue
                metric = row.get("metric", "")
                if metric in ("makespan", "span", "simulated_us", "usd_micro", "bytes_read", "bytes_written"):
                    continue
                try:
                    value = int(float(row.get("value", "0")))
                except ValueError:
                    continue
                step = int(row.get("step", "0"))
                costs.setdefault(step, {})[metric] = value
        break
    return costs


def paired_costs(
    old: SideResult, new: SideResult, pairs: dict[tuple, tuple]
) -> Iterator[tuple[int, str, dict, dict]]:
    """The ledger groups by step number, even when results have many bindings."""
    old_counts = Counter(key[0] for key, _ in old.order)
    new_counts = Counter(key[0] for key, _ in new.order)
    counts = Counter((key[0], prior[0]) for key, prior in pairs.items())
    names = {key[0]: name for key, name in new.order}
    for (step, prior), count in counts.items():
        if count != new_counts[step] or count != old_counts[prior]:
            raise ValueError(f"step {step} and GQ 2 step {prior} only partly align; cannot compare request totals")
        before = old.costs.get(prior, {})
        after = new.costs.get(step, {})
        if "requests" not in before or "requests" not in after:
            raise ValueError(f"missing request count for step {step} or GQ 2 step {prior}")
        yield step, names[step], before, after


def failed_assertion(trace: Path, csv_names: frozenset[str]) -> tuple | None:
    """The (signature, message) of the step whose assertion failed, if any."""
    names: dict = {}
    with trace.open() as handle:
        for line in handle:
            row = json.loads(line)
            if row.get("kind") == "observation" and str(row.get("text", "")).startswith("operation: "):
                names[step_key(row)[:2]] = signature(row["text"], csv_names)
            if row.get("kind") == "evidence" and row.get("record") == "assertion":
                value = row.get("value") or {}
                if value.get("status") == "failed":
                    message = re.sub(r"\b[0-9A-HJKMNP-TV-Z]{26}\b", "<ulid>", value.get("message", ""))
                    return (names.get(step_key(row)[:2], ""), message)
    return None


def summarize(findings: list[dict]) -> dict:
    by_bullet = Counter(f["bullet"] for f in findings if "bullet" in f)
    unlisted = [f for f in findings if "bullet" not in f]
    pending = sum(count for bullet, count in by_bullet.items() if bullet in OPEN)
    return {
        "differences": len(findings),
        "sanctioned": sum(by_bullet.values()) - pending,
        "open": pending,
        "unsanctioned": unlisted,
        "by_bullet": dict(by_bullet),
    }


def run(args: argparse.Namespace) -> int:
    table = read_table(Path(args.table))
    pairs = paired_cases(args.base_ref)
    if args.case:
        wanted = set(args.case)
        pairs = [pair for pair in pairs if pair[1] in wanted or pair[0] in wanted]
    cases = pairs
    if not cases:
        print("::error::no case exists at both commits", file=sys.stderr)
        return 1
    work = Path(args.work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    gq_2_runner = Path(args.gq_2_runner).resolve()
    current_runner = Path(args.current_runner).resolve()
    for label, runner in (("GQ 2", gq_2_runner), ("current", current_runner)):
        if not (runner.is_file() and os.access(runner, os.X_OK)):
            print(f"::error::the {label} GQT runner {runner} is missing or not executable", file=sys.stderr)
            return 1

    def compare_case(pair: tuple[str, str]):
        old_path, relative = pair
        old_text = gq_2_text(args.base_ref, old_path)
        new_text = (ROOT / relative).read_text()
        publisher = paired_publisher(old_text, new_text)
        old = run_side(
            gq_2_runner,
            old_text,
            work / "gq-2",
            relative,
            args.timeout,
            publisher,
            args.reuse,
            args.measure,
        )
        new = run_side(
            current_runner,
            new_text,
            work / "current",
            relative,
            args.timeout,
            publisher,
            args.reuse,
            args.measure,
        )
        return relative, old, new

    findings: list[dict] = []
    unrunnable: list[str] = []
    shared_failures: list[str] = []
    costs: list[dict] = []
    nondeterministic: set[str] = set()
    compared_steps = 0
    request_steps = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        for relative, old, new in pool.map(compare_case, cases):
            case = relative.removeprefix(CASES_DIR + "/")
            if args.measure and only_request_replays_failed(old, new):
                # The simulation's two runs of the seed measured different
                # store requests (seen on 4-CPU runners for a CSV load and a
                # concurrent block): the counts are not deterministic, so the
                # case's requests are not compared. The rows pass compares
                # its rows.
                nondeterministic.add(case)
                shared_failures.append(
                    f"{case}: store requests differ between the simulation's two runs of seed 0; "
                    "its requests are not compared"
                )
                continue
            # Identical runner failures still leave the rest of the case unchecked.
            for label, side in (("GQ 2", old), ("current", new)):
                if side.status != "passed":
                    why = f"step {side.failure[0]}: {short(side.failure[1], 400)}; " if side.failure else ""
                    unrunnable.append(f"{case}: {label} {side.status}: {why}{side.message}")
            pairs = align(old.order, new.order)
            matched_old = set(pairs.values())
            for key, sig in old.order:
                if key not in matched_old:
                    findings.append(
                        {
                            "case": case,
                            "step": f"gq2:{key[0]}",
                            "aspect": "steps",
                            "detail": f"GQ 2 step {key[0]} ({sig}) has no current counterpart",
                        }
                    )
            if args.measure:
                try:
                    measured = list(paired_costs(old, new, pairs))
                except ValueError as error:
                    unrunnable.append(f"{case}: {error}")
                    measured = []
                request_steps += len(measured)
                for step, name, before, after in measured:
                    if after["requests"] > before["requests"]:
                        findings.append(
                            {
                                "case": case,
                                "step": str(step),
                                "aspect": "requests",
                                "requests": after["requests"],
                                "detail": f"{before['requests']} store requests became {after['requests']}",
                            }
                        )
                    if before["requests"] != after["requests"]:
                        classes = sorted(set(before) | set(after))
                        costs.append(
                            {
                                "case": case,
                                "step": step,
                                "signature": name,
                                "edition_2": before["requests"],
                                "current": after["requests"],
                                "classes": {
                                    c: after.get(c, 0) - before.get(c, 0)
                                    for c in classes
                                    if c != "requests" and after.get(c, 0) != before.get(c, 0)
                                },
                            }
                        )
            names = dict(new.order)
            for key in sorted(new.steps):
                op = key[:2]
                if op not in pairs:
                    continue
                old_key = pairs[op] + key[2:]
                if old_key not in old.steps:
                    continue
                compared_steps += 1
                for aspect, detail in differences(old.steps[old_key], new.steps[key]):
                    findings.append(
                        {
                            "case": case,
                            "step": str(key[0]),
                            "edition_2_step": old_key[0],
                            "signature": names.get(op, ""),
                            "aspect": aspect,
                            "detail": detail,
                            "edition_2": old.steps[old_key].to_json(),
                            "current": new.steps[key].to_json(),
                        }
                    )

    used = classify(table, findings)
    compared = {current.removeprefix(CASES_DIR + "/") for _, current in cases}
    stale = [
        row
        for row in table
        if row.line not in used
        and row.case in compared
        and row.case not in nondeterministic
        and (args.measure or row.aspect != "requests")
    ]

    report = {
        "base_ref": args.base_ref,
        "cases": len(cases),
        "steps_compared": compared_steps,
        "request_steps_compared": request_steps,
        **summarize(findings),
        "shared_failures": shared_failures,
        "stale_rows": [row.__dict__ for row in stale],
        "unrunnable": unrunnable,
        "findings": findings,
        "costs": costs,
    }
    (work / "report.json").write_text(json.dumps(report, indent=1, sort_keys=True))
    print(
        f"cross-version: {len(cases)} cases, {compared_steps} steps compared, "
        f"{report['differences']} differences, {report['sanctioned']} sanctioned, "
        f"{report['open']} open, {len(report['unsanctioned'])} unlisted"
    )
    if args.measure:
        print(f"store requests: {request_steps} step totals compared")
    for bullet, count in sorted(report["by_bullet"].items()):
        print(f"  {count:4} {bullet}")
    failed = False
    for item in unrunnable:
        failed = True
        print(f"::error::not comparable: {item}")
    for item in shared_failures:
        print(f"::warning::{item}")
    for finding in findings:
        if finding.get("bullet") in OPEN:
            print(
                f"::warning::not sanctioned by the RFC ({finding['bullet']}): {finding['case']} "
                f"step {finding['step']} {finding['aspect']}: {finding['detail']}"
            )
    for finding in report["unsanctioned"]:
        failed = True
        print(
            f"::error::unsanctioned difference: {finding['case']} step {finding['step']} "
            f"{finding['aspect']}: {finding['detail']}"
        )
    for row in stale:
        failed = True
        print(
            f"::error::{TABLE.name}:{row.line}: {row.case} step {row.step} {row.aspect} "
            "sanctions no difference; remove the row"
        )
    print(f"report: {work / 'report.json'}")
    return 1 if failed else 0


# --------------------------------------------------------------------------
# Self-test
# --------------------------------------------------------------------------


class SelfTest(unittest.TestCase):
    CASE = (
        "# issue: none\n--- runner\ntimeout_ms: 1000\nenvironments:\n"
        "  - target: omnigraph-engine\n    storage: local-filesystem\n--- schema\nnode A {}\n"
    )

    def test_missing_results_are_not_a_request_replay_warning(self):
        passed = SideResult("passed", {}, [])
        message = "replay_mismatch: seed=0; evidence[1] differs"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # A missing report and a failed second worker can both leave
            # a replay_mismatch line and a successful first trace.
            def warns():
                return only_request_replays_failed(read_side(root, "failed", message, frozenset()), passed)

            self.assertFalse(warns())
            def attempt(replay):
                worker = {
                    "code": "passed", "phase": "execution", "input_digest": "same",
                    "result": {"Ok": None}, "observations": ["same"],
                    "evidence": [{"kind": "io", "value": {"requests": replay}}],
                }
                return {
                    "seed": 0, "replay": replay, "environment": {"target": "omnigraph-engine-dst"},
                    "outcome": {"Ok": worker},
                }

            attempts = [attempt(0), attempt(1)]
            report = root / "invocation-test.json"

            def record():
                report.write_text(json.dumps({"result": {"Err": message}, "attempts": attempts}))

            record()
            replay = read_side(root, "failed", message, frozenset())
            worker = attempts[1]["outcome"]["Ok"]
            worker["code"] = "environment_changed"
            record()
            self.assertFalse(warns())
            worker["code"] = "passed"
            worker["evidence"].append({"kind": "query_result", "value": {"rows": []}})
            record()
            self.assertFalse(warns())
            worker["evidence"].pop()
            worker["observations"] = ["different"]
            record()
            self.assertFalse(warns())
        assertion = SideResult("failed", {}, [], failure=("Concurrent", "missing park"))
        timeout = SideResult("timeout", {}, [])
        self.assertFalse(only_request_replays_failed(passed, passed))
        self.assertTrue(only_request_replays_failed(replay, passed))
        self.assertTrue(only_request_replays_failed(replay, replay))
        self.assertFalse(only_request_replays_failed(assertion, assertion))
        self.assertFalse(only_request_replays_failed(replay, assertion))
        self.assertFalse(only_request_replays_failed(timeout, replay))

    def test_an_unselected_case_is_not_a_successful_comparison(self):
        with tempfile.TemporaryDirectory() as tmp:
            side = read_side(Path(tmp), "passed", "GQT not run", frozenset())
            self.assertEqual(side.status, "failed")
            self.assertIn("trace", side.message)
            self.assertFalse(only_request_replays_failed(side, side))

    def test_both_sides_use_the_catalog_required_by_either_header(self):
        log = "# catalog: log\n" + self.CASE
        self.assertEqual(paired_publisher(log, self.CASE), "graph_log")
        self.assertEqual(paired_publisher(self.CASE, log), "graph_log")
        self.assertEqual(paired_publisher(self.CASE, self.CASE + "# catalog: log\n"), "off")

    def test_runner_section_becomes_one_simulated_environment(self):
        text = simulated(self.CASE)
        self.assertIn("omnigraph-engine-dst", text)
        self.assertNotIn("local-filesystem", text)
        self.assertTrue(text.endswith("--- schema\nnode A {}\n"))

    def test_a_case_without_a_runner_section_is_refused(self):
        with self.assertRaises(ValueError):
            simulated("--- schema\n")

    def test_steps_align_by_kind_and_name_across_an_inserted_step(self):
        old = [((1, ""), "Query:a"), ((2, ""), "Query:b"), ((3, ""), "Mutate:c")]
        new = [((1, ""), "Query:a"), ((2, ""), "Query:new"), ((3, ""), "Query:b"), ((4, ""), "Mutate:c")]
        self.assertEqual(align(old, new), {(1, ""): (1, ""), (3, ""): (2, ""), (4, ""): (3, "")})
        renamed = [((1, ""), "Query:a"), ((2, ""), "Query:b2"), ((3, ""), "Mutate:c")]
        self.assertEqual(align(old, renamed)[(2, "")], (2, ""))

    def test_requests_pair_once_per_step_across_a_loop_and_an_inserted_step(self):
        old = SideResult(
            "passed", {}, [((1, x), "Query:a") for x in ("a", "b")],
            costs={1: {"requests": 0}},
        )
        new = SideResult(
            "passed", {}, [((1, ""), "Query:added"), ((2, "a"), "Query:a"), ((2, "b"), "Query:a")],
            costs={1: {"requests": 9}, 2: {"requests": 1}},
        )
        pairs = align(old.order, new.order)
        self.assertEqual(
            list(paired_costs(old, new, pairs)),
            [(2, "Query:a", old.costs[1], new.costs[2])],
        )
        del new.costs[2]
        with self.assertRaisesRegex(ValueError, "missing request count"):
            list(paired_costs(old, new, pairs))

    def test_loop_totals_require_a_complete_one_to_one_step_match(self):
        loop = SideResult("passed", {}, [((1, x), "Query:a") for x in ("a", "b")])
        for order in (loop.order[:1], [((1, ""), "Query:a"), ((2, ""), "Query:a")]):
            other = SideResult("passed", {}, order)
            for old, new in ((loop, other), (other, loop)):
                with self.assertRaisesRegex(ValueError, "only partly align"):
                    list(paired_costs(old, new, align(old.order, new.order)))

    def test_an_in_tree_gq_2_case_pairs_with_its_hand_rewrite(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / GQ_2_DIR).mkdir(parents=True)
            (root / CASES_DIR).mkdir(parents=True)
            (root / GQ_2_DIR / "a.gqt").write_text(self.CASE)
            (root / CASES_DIR / "a.gqt").write_text(self.CASE)
            self.assertEqual(
                in_tree_pairs(root), {f"{GQ_2_DIR}/a.gqt": f"{CASES_DIR}/a.gqt"}
            )
            (root / GQ_2_DIR / "b.gqt").write_text(self.CASE)
            with self.assertRaises(SystemExit):
                in_tree_pairs(root)

    def test_every_in_tree_gq_2_case_has_its_hand_rewrite(self):
        in_tree_pairs(ROOT)

    def test_signature_names_the_declaration(self):
        text = 'operation: ordinal=4 line=Some(9) binding=None generation=0 expected=Query(QueryStep { ordinal: 4, source: "q", name: "rows" })'
        self.assertEqual(signature(text), "Query:rows")

    def test_load_alignment_uses_the_declared_csv_name_across_temporary_directories(self):
        names = frozenset(CSV_SECTION.findall("--- csv partial.csv\n--- csv short.csv\n--- csv replace.csv\n"))

        def load(directory, name):
            return (
                'operation: ordinal=6 line=Some(20) binding=None generation=0 '
                'expected=Control(ControlStep { ordinal: 6, name: "load csv", prefix: [], '
                'write: Load { stmt: LoadStmt { source: "file:///' + directory + '/' + name
                + '", target: Node("Person"), mode: Overwrite } } })'
            )

        before = load("old", "replace.csv")
        after = load("new", "replace.csv")
        self.assertNotEqual(signature(before), signature(after))
        old = [((6, ""), signature(before, names))]
        new = [
            ((6, ""), signature(load("new", "partial.csv"), names)),
            ((7, ""), signature(load("new", "short.csv"), names)),
            ((8, ""), "Query:partial"),
            ((9, ""), signature(after, names)),
        ]
        self.assertEqual(align(old, new), {(9, ""): (6, "")})

    def test_unordered_rows_compare_as_multisets(self):
        a = Observation(columns=["x"], types=["Int64"], rows=[{"x": 1}, {"x": 2}])
        b = Observation(columns=["x"], types=["Int64"], rows=[{"x": 2}, {"x": 1}])
        self.assertEqual(differences(a, b), [])
        b.rows = [{"x": 2}, {"x": 2}]
        self.assertEqual([d[0] for d in differences(a, b)], ["rows"])

    def test_ordered_rows_compare_in_order_only_when_both_are_ordered(self):
        a = Observation(columns=["x"], types=["Int64"], rows=[{"x": 1}, {"x": 2}], ordered=True)
        b = Observation(columns=["x"], types=["Int64"], rows=[{"x": 2}, {"x": 1}], ordered=True)
        self.assertEqual([d[0] for d in differences(a, b)], ["rows"])
        b.ordered = False
        self.assertEqual(differences(a, b), [])

    def test_types_and_columns_are_aspects(self):
        a = Observation(columns=["x"], types=["Float32"], rows=[])
        b = Observation(columns=["x"], types=["Float64"], rows=[])
        self.assertEqual([d[0] for d in differences(a, b)], ["types"])
        b.columns = ["y"]
        self.assertEqual([d[0] for d in differences(a, b)], ["columns"])

    def test_errors_compare_by_failure_and_code(self):
        a = Observation(error="type error: T7: one")
        b = Observation(error="type error: T7: reworded")
        self.assertEqual(differences(a, b), [])
        b.error = "type error: T65: other"
        self.assertEqual([d[0] for d in differences(a, b)], ["error"])
        self.assertEqual(
            [d[0] for d in differences(a, Observation(rows=[], columns=[]))], ["error"]
        )

    def test_affected_counts_are_an_aspect(self):
        self.assertEqual(
            [d[0] for d in differences(Observation(affected=(1, 0)), Observation(affected=(2, 0)))],
            ["affected"],
        )

    @mock.patch.dict(OPEN, {"open:example": "An unresolved difference."})
    def test_open_and_unlisted_differences_are_never_counted_as_sanctioned(self):
        findings = [
            {"bullet": "results.letter-case"},
            {"bullet": "open:example"},
            {"bullet": "open:example"},
            {"case": "unlisted.gqt"},
        ]
        report = summarize(findings)
        self.assertEqual(report["sanctioned"], 1)
        self.assertEqual(report["open"], 2)
        self.assertEqual(report["unsanctioned"], [findings[-1]])
        self.assertEqual(report["differences"], 4)

    def test_request_reason_only_covers_its_measured_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "t.tsv"
            row = "a.gqt\t1\trequests\tcost.exact-lexical-scan\tRead a field for an exact score."
            path.write_text(row + "\t12\n")
            rows = read_table(path)
            for total in (11, 12, 13):
                finding = dict(case="a.gqt", step="1", aspect="requests", requests=total, detail="")
                self.assertEqual(classify(rows, [finding]), {1})
                self.assertEqual("bullet" in finding, total <= 12)
            for step in ("*", "gq2:1", "0"):
                path.write_text(row.replace("\t1\t", f"\t{step}\t") + "\t12\n")
                with self.assertRaises(SystemExit):
                    read_table(path)
            for invalid in ("", "\t0", "\t-1", "\t1.5", "\tunknown"):
                path.write_text(row + invalid + "\n")
                with self.assertRaises(SystemExit):
                    read_table(path)

    def test_table_refuses_unknown_bullets_aspects_and_duplicates(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "t.tsv"
            path.write_text("a.gqt\t1\trows\tno.such.bullet\tbecause it is a long enough reason\n")
            with self.assertRaises(SystemExit):
                read_table(path)
            path.write_text("a.gqt\t1\tshape\tresults.letter-case\tbecause it is a long enough reason\n")
            with self.assertRaises(SystemExit):
                read_table(path)
            row = "a.gqt\t1\trows\tresults.letter-case\tbecause it is a long enough reason\n"
            path.write_text(row + row)
            with self.assertRaises(SystemExit):
                read_table(path)
            path.write_text("# comment\n\n" + row)
            rows = read_table(path)
            self.assertEqual(len(rows), 1)
            self.assertIsNotNone(sanctioned(rows, "a.gqt", "1", "rows"))
            self.assertIsNone(sanctioned(rows, "a.gqt", "2", "rows"))

    def test_observations_read_a_trace(self):
        rows = [
            {"kind": "evidence", "record": "query_result", "step": 1, "value": {
                "schema": [{"name": "x", "type": "Int64", "nullable": False}],
                "rows": {"Ok": [{"x": 1}]}, "ordered": True}},
            {"kind": "evidence", "record": "mutation_result", "step": 2, "value": {"nodes": 3, "edges": 1}},
            {"kind": "evidence", "record": "query_error", "step": 3, "value": {"message": "type error: T82: x"}},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "t.jsonl"
            path.write_text("".join(json.dumps(r) + "\n" for r in rows))
            seen, _ = observations(path)
        self.assertEqual(seen[(1, "", "")].types, ["Int64 not null"])
        self.assertEqual(seen[(2, "", "")].affected, (3, 1))
        self.assertEqual(seen[(3, "", "")].code(), "T82")

    def test_checked_in_table_reads(self):
        read_table(TABLE)

    def test_workflows_build_the_registered_predecessor(self):
        commit = (ROOT / ".github/gq-2-commit").read_text().strip()
        self.assertRegex(commit, r"^[0-9a-f]{40}$")
        expected = 'GQ_2_SOURCE_COMMIT="$(cat .github/gq-2-commit)"'
        consumers = set()
        for workflow in (ROOT / ".github/workflows").glob("*.y*ml"):
            assignments = re.findall(r"^[ \t]*(GQ_2_SOURCE_COMMIT[:=].*)$", workflow.read_text(), re.M)
            if assignments:
                self.assertEqual(assignments, [expected], workflow.name)
                consumers.add(workflow.name)
        self.assertTrue({"ci.yml", "gqt-slow-nightly.yml"} <= consumers, consumers)


def main() -> int:
    if "--self-test" in sys.argv[1:]:
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(SelfTest)
        return 0 if unittest.TextTestRunner(verbosity=1).run(suite).wasSuccessful() else 1
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run")
    r.add_argument("--gq-2-runner", required=True)
    r.add_argument("--current-runner", required=True)
    r.add_argument("--base-ref", required=True)
    r.add_argument("--work", required=True)
    r.add_argument("--table", default=str(TABLE))
    r.add_argument("--jobs", type=int, default=os.cpu_count() or 2)
    r.add_argument("--timeout", type=int, default=600)
    r.add_argument(
        "--measure",
        action="store_true",
        help="also compare each aligned step's store requests under the simulation; a rise is a difference",
    )
    r.add_argument(
        "--reuse",
        action="store_true",
        help="compare the traces an earlier run left under --work instead of running again",
    )
    r.add_argument("--case", action="append", help="a case path under the repository root")
    args = parser.parse_args()
    return run(args)


if __name__ == "__main__":
    sys.exit(main())

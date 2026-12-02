#!/usr/bin/env python3
"""Classify an `openapi.json` change for the `openapi-classify` job.

Reads `oasdiff changelog --format json` output (run with `--flatten-allof` and
the policy in `.github/oasdiff-severity.txt`), the base and head contract
literal, and the pull request's compat trailers; prints the markdown for the
sticky pull-request comment and exits 1 when the change is unacceptable
(docs/dev/ci.md, "Compatibility declaration"):

- The `Omnigraph-Http-Api` header enum is the admission identifier. Its changes
  are reported separately and never count as the shape break that justifies a
  contract move.
- A shape break (an ERR-level wire change) must leave the contract above the
  newest released minor: a second break inside an unreleased minor needs no
  new value, a break after the minor shipped needs the next one.
- A moved contract needs a wire ERR, except the fixed reset 0.14 to 0.18.
- No WARN is ignored: each is listed and needs the pull request's compat
  trailer to acknowledge it.
- A new response enum value is INFO only for properties listed in
  `.github/oasdiff-extensible-enums.txt`; any other is review-required and
  needs the same trailer.
- A removal after deprecation still needs classification, and the floor (the
  later of one released minor and 14 days after the deprecating release) is
  checked against release tags where the removed entity is an operation.
- An added operation or parameter with an empty capability diff is a note.
"""

from __future__ import annotations

import argparse
import datetime
import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

MARKER = "<!-- openapi-classify -->"
ERR, WARN = 3, 2
ADDITIVE = {"new-endpoint", "endpoint-added", "new-optional-request-parameter", "new-optional-request-property",
            "new-request-path-parameter", "api-path-added"}
ADMISSION_HEADER = "`Omnigraph-Http-Api`"
ENUM_ADDED = "response-property-enum-value-added"
WITH_DEPRECATION = re.compile(r".*-removed-with-deprecation$")
RESET_FROM, RESET_TO = "0.14", "0.18"
FLOOR_DAYS = 14

_SPEC = importlib.util.spec_from_file_location("check_compat_fragments", Path(__file__).with_name("check-compat-fragments.py"))
assert _SPEC is not None and _SPEC.loader is not None
compat = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = compat
_SPEC.loader.exec_module(compat)


def is_admission(change: dict) -> bool:
    """A change to the header parameter that carries the admission identifier."""
    return change.get("id", "").startswith("request-parameter-enum-value-") and ADMISSION_HEADER in change.get("text", "")


def enum_property(change: dict) -> str | None:
    match = re.search(r"to the `([^`]+)` response property", change.get("text", ""))
    return match[1] if match else None


def load_allowlist(text: str) -> frozenset[str]:
    """Property names whose supported consumers pass tolerant-decoding tests."""
    lines = (line.split("#", 1)[0].strip() for line in text.splitlines())
    return frozenset(line for line in lines if line)


def classify(changes: list[dict], base_contract: str | None, head_contract: str | None,
             base_table: str | None, head_table: str | None, *, released: set[tuple[int, int]] | None = None,
             extensible: frozenset[str] = frozenset(), acknowledged: bool = False,
             floors: dict[str, str] | None = None) -> tuple[str, bool]:
    """(markdown comment, whether the change is acceptable).

    `acknowledged` says the pull request carries a compat trailer; `floors`
    maps a with-deprecation removal's `operation path` to a reason it fails
    the deprecation floor (absent when the floor is met or unverifiable)."""
    admission = [c for c in changes if is_admission(c)]
    wire = [c for c in changes if not is_admission(c)]
    errs = [c for c in wire if c.get("level") == ERR]
    reviews = [c for c in wire if c.get("id") == ENUM_ADDED and enum_property(c) not in extensible]
    # An enum addition on an allowlisted property is INFO whatever the policy file says.
    warns = [c for c in wire if c.get("level") == WARN and c.get("id") != ENUM_ADDED]
    deprecated = [c for c in wire if WITH_DEPRECATION.fullmatch(c.get("id", ""))]
    added = [c for c in wire if c.get("id") in ADDITIVE]
    base_caps, _ = compat.parse_table(base_table)
    head_caps, _ = compat.parse_table(head_table)
    moved = base_contract != head_contract
    reset = (base_contract, head_contract) == (RESET_FROM, RESET_TO)
    newest = max(released) if released else None
    head_tuple = compat.contract_tuple(head_contract)
    problems, notes = [], []
    if errs and not moved:
        if newest is not None and head_tuple is not None and head_tuple <= newest:
            problems.append(f"{len(errs)} wire ERR change(s) while the contract `{head_contract}` is already "
                            f"released (newest released minor {newest[0]}.{newest[1]}): a break after a release "
                            "moves the contract to the next minor.")
        else:
            notes.append(f"{len(errs)} wire ERR change(s) inside the unreleased contract `{head_contract}`: "
                         "a second break in the same minor needs no new value.")
    if moved and not reset and not errs:
        problems.append(f"`HTTP_API_CONTRACT` moved `{base_contract}` -> `{head_contract}` with no wire ERR change: "
                        "the contract moves only for a shape break (header-enum changes do not count, and the "
                        f"only baseline reset is {RESET_FROM} -> {RESET_TO}).")
    if moved and not reset and newest is not None and head_tuple is not None and head_tuple <= newest:
        problems.append(f"the new contract `{head_contract}` is not above the newest released minor "
                        f"{newest[0]}.{newest[1]}.")
    if (warns or reviews) and not acknowledged:
        problems.append(f"{len(warns)} WARN and {len(reviews)} review-required change(s) need the pull request's "
                        "compat trailer (a changelog.d fragment) to acknowledge them.")
    for change in deprecated:
        key = f"{change.get('operation', '')} {change.get('path', '')}"
        if floors and key in floors:
            problems.append(f"removal of `{key}` after deprecation fails the floor: {floors[key]}")
    if deprecated and not acknowledged:
        problems.append(f"{len(deprecated)} removal(s) after deprecation need the pull request's compat trailer.")
    if added and base_caps == head_caps:
        notes.append(f"{len(added)} added operation(s) or parameter(s) with an empty capability diff: "
                     "add a capability if a client must detect them before sending.")
    lines = [MARKER, "### OpenAPI classification", "",
             f"Contract `{base_contract}` -> `{head_contract}`; {len(wire)} wire change(s) "
             f"({len(errs)} ERR, {len(warns)} WARN, {len(reviews)} review-required enum addition(s), "
             f"{len(deprecated)} removal(s) after deprecation, {len(added)} additive operation/parameter), "
             f"{len(admission)} admission-identifier change(s) reported separately."]
    lines += ["", *[f"- **Fails:** {p}" for p in problems], *[f"- Note: {n}" for n in notes]]
    for label, group in (("ERR", errs), ("WARN", warns), ("REVIEW", reviews), ("DEPRECATED REMOVAL", deprecated)):
        for change in group[:20]:
            lines.append(f"- {label} `{change.get('operation', '')} {change.get('path', '')}`: {change.get('text', '')}")
        if len(group) > 20:
            lines.append(f"- ... and {len(group) - 20} more {label} change(s)")
    if admission:
        lines.append(f"- Admission: {len(admission)} change(s) to the `Omnigraph-Http-Api` enum "
                     "(derived from the accepted set; never a justification for a contract move).")
    return "\n".join(lines) + "\n", not problems


def show(ref: str, path: str) -> str | None:
    result = subprocess.run(["git", "show", f"{ref}:{path}"], capture_output=True, text=True)
    return result.stdout if result.returncode == 0 else None


def tag_date(tag: str) -> datetime.datetime | None:
    result = subprocess.run(["git", "log", "-1", "--format=%cI", tag], capture_output=True, text=True)
    return datetime.datetime.fromisoformat(result.stdout.strip()) if result.returncode == 0 and result.stdout.strip() else None


def deprecation_floors(changes: list[dict], released: set[tuple[int, int]], today: datetime.datetime) -> dict[str, str]:
    """For each operation removed after deprecation, why it fails the floor, if it does.

    The deprecating release is the oldest stable tag whose `openapi.json` marks the
    operation deprecated. Other entities (parameters, properties) are not
    traced: a reviewer decides, after the trailer acknowledges them."""
    floors: dict[str, str] = {}
    tags = sorted((t for t in subprocess.run(["git", "tag", "--list", "v*"], capture_output=True, text=True).stdout.split()
                   if re.fullmatch(r"v\d+\.\d+\.\d+", t)), key=lambda t: tuple(int(x) for x in t[1:].split(".")))
    for change in changes:
        if change.get("id") not in ("api-removed-with-deprecation", "api-path-removed-with-deprecation"):
            continue
        operation, path = change.get("operation", ""), change.get("path", "")
        first = None
        for tag in tags:
            raw = show(tag, "openapi.json")
            if raw is None:
                continue
            try:
                item = json.loads(raw).get("paths", {}).get(path, {})
            except ValueError:
                continue
            ops = [item.get(operation.lower())] if operation else list(item.values())
            if any(isinstance(op, dict) and op.get("deprecated") for op in ops):
                first = tag
                break
        key = f"{operation} {path}"
        if first is None:
            floors[key] = "no stable release marks it deprecated"
            continue
        major, minor = (int(x) for x in first[1:].split(".")[:2])
        if not any(r > (major, minor) for r in released):
            floors[key] = f"deprecated in {first}, and no later minor has been released"
            continue
        date = tag_date(first)
        if date is not None and (today - date).days < FLOOR_DAYS:
            floors[key] = f"deprecated in {first}, less than {FLOOR_DAYS} days ago"
    return floors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--changelog", help="oasdiff changelog --format json output")
    parser.add_argument("--base", help="base commit")
    parser.add_argument("--out", help="write the markdown here")
    parser.add_argument("--released", help="comma-separated released minors, for tests")
    parser.add_argument("--extensible", default=".github/oasdiff-extensible-enums.txt")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        import test_check_compat_fragments as tests  # noqa: PLC0415

        return tests.run_all()
    table, lib = compat.TABLE, compat.LIB
    head_table = Path(table).read_text() if Path(table).is_file() else None
    head_lib = Path(lib).read_text()
    base_table, base_lib = show(args.base, table), show(args.base, lib)
    changes = json.loads(Path(args.changelog).read_text() or "[]") or []
    released = compat.released_minors(args.released)
    fragments = {p: Path(p).read_text() for p in compat.changed_fragments(args.base) if Path(p).is_file()}
    acknowledged = any(compat.TRAILER.match(line) for text in fragments.values() for line in text.splitlines())
    allow = Path(args.extensible)
    markdown, ok = classify(
        changes, compat.contract_of(base_table, base_lib), compat.contract_of(head_table, head_lib), base_table, head_table,
        released=released, extensible=load_allowlist(allow.read_text()) if allow.is_file() else frozenset(),
        acknowledged=acknowledged, floors=deprecation_floors(changes, released, datetime.datetime.now(datetime.timezone.utc)))
    Path(args.out).write_text(markdown)
    print(markdown)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))
    sys.exit(main())

#!/usr/bin/env python3
"""Classify an `openapi.json` change for the `openapi-classify` job.

This guards RULE 1 of the contract (docs/dev/ci.md, "Compatibility
declaration"): evolve by addition. Servers only add; clients ignore unknown
response fields and treat unknown enum values as `Unknown`; servers reject
unknown request fields. The classifier reads `oasdiff changelog --format json`
output (run with `--flatten-allof` and the policy in
`.github/oasdiff-severity.txt`), the base and head envelope range, and the pull
request's compat trailers; it prints the markdown for the sticky pull-request
comment and exits 1 when the change breaks rule 1 without moving the envelope.
It guards the SHAPE of the wire, never behaviour: a behaviour change is opt-in
by requirement name or it bumps the envelope, and only the cross-version matrix
and review can see that.

- The admission header parameters (`Omnigraph-Api`, the legacy
  `Omnigraph-Http-Api`, `Omnigraph-Require`, `Omnigraph-Gq`) are derived from the
  table. Their changes are reported separately and never count as the shape
  break that justifies an envelope move.
- A shape break (an ERR-level wire change: removing or narrowing a request or
  response element, retyping, a newly required request element) inside an
  envelope version that a stable release already serves is refused: add the next
  version (`api=add`), keeping the old one through its deprecation window. Inside
  an unreleased version a second break needs no new value.
- `api=add` needs a wire ERR, except the first move (the legacy contract, which
  is envelope 0, to the range 0..1), which is an ordinary deprecation of the
  legacy header and needs none; `api=retire` needs none.
- No WARN is ignored: each is listed and needs the pull request's compat
  trailer to acknowledge it.
- A new response enum value is INFO only for properties listed in
  `.github/oasdiff-extensible-enums.txt` (consumers that decode unknown values
  as `Unknown` and prove it); any other is review-required and needs the same
  trailer.
- A removal after deprecation still needs classification, and the floor (the
  later of one released minor and 14 days after the deprecating release) is
  checked against release tags where the removed entity is an operation.
- An added operation or parameter is a note: a request that depends on it is a
  new field or route, which an old server already rejects.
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
ADMISSION_HEADERS = ("`Omnigraph-Api`", "`Omnigraph-Http-Api`", "`Omnigraph-Require`", "`Omnigraph-Gq`")
ENUM_ADDED = "response-property-enum-value-added"
WITH_DEPRECATION = re.compile(r".*-removed-with-deprecation$")
FLOOR_DAYS = 14

_SPEC = importlib.util.spec_from_file_location("check_compat_fragments", Path(__file__).with_name("check-compat-fragments.py"))
assert _SPEC is not None and _SPEC.loader is not None
compat = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = compat
_SPEC.loader.exec_module(compat)


def is_admission(change: dict) -> bool:
    """A change to the header parameter that carries the admission identifier (the
    envelope version, or the legacy contract it replaced)."""
    text = change.get("text", "")
    return "parameter" in change.get("id", "") and any(header in text for header in ADMISSION_HEADERS)


def enum_property(change: dict) -> str | None:
    match = re.search(r"to the `([^`]+)` response property", change.get("text", ""))
    return match[1] if match else None


def load_allowlist(text: str) -> frozenset[str]:
    """Property names whose supported consumers pass tolerant-decoding tests."""
    lines = (line.split("#", 1)[0].strip() for line in text.splitlines())
    return frozenset(line for line in lines if line)


def classify(changes: list[dict], base_api: dict | None, head_api: dict | None,
             *, released_api_max: int | None = None,
             extensible: frozenset[str] = frozenset(), acknowledged: bool = False,
             floors: dict[str, str] | None = None) -> tuple[str, bool]:
    """(markdown comment, whether the change is acceptable).

    `released_api_max` is the newest envelope version a declared stable release
    serves (`compat/releases.json` at the base). `acknowledged` says the pull
    request carries a compat trailer; `floors` maps a with-deprecation
    removal's `operation path` to a reason it fails the deprecation floor
    (absent when the floor is met or unverifiable)."""
    admission = [c for c in changes if is_admission(c)]
    wire = [c for c in changes if not is_admission(c)]
    errs = [c for c in wire if c.get("level") == ERR]
    reviews = [c for c in wire if c.get("id") == ENUM_ADDED and enum_property(c) not in extensible]
    # An enum addition on an allowlisted property is INFO whatever the policy file says.
    warns = [c for c in wire if c.get("level") == WARN and c.get("id") != ENUM_ADDED]
    deprecated = [c for c in wire if WITH_DEPRECATION.fullmatch(c.get("id", ""))]
    added = [c for c in wire if c.get("id") in ADDITIVE]
    kind, reason = compat.api_kind(base_api, head_api)
    first_move = kind == "add" and base_api is not None and base_api.get("legacy") is not None
    problems, notes = [], []
    if reason:
        problems.append(f"the envelope range: {reason}.")
    served = head_api["max"] if head_api and head_api.get("max") is not None else None
    if errs and kind == "unchanged":
        if released_api_max is not None and served is not None and served <= released_api_max:
            problems.append(f"{len(errs)} wire ERR change(s) inside envelope version {served}, which a stable "
                            f"release already serves (newest released: {released_api_max}): add version "
                            f"{released_api_max + 1} (`api=add`) and keep {served} through its deprecation window.")
        else:
            notes.append(f"{len(errs)} wire ERR change(s) inside the unreleased envelope version {served}: "
                         "a second break in the same version needs no new value.")
    if kind == "add" and not errs and not first_move:
        problems.append(f"`API_MAX` rose to {served} with no wire ERR change: a version is added only for a "
                        "shape break (header changes do not count).")
    if (warns or reviews) and not acknowledged:
        problems.append(f"{len(warns)} WARN and {len(reviews)} review-required change(s) need the pull request's "
                        "compat trailer (a changelog.d fragment) to acknowledge them.")
    for change in deprecated:
        key = f"{change.get('operation', '')} {change.get('path', '')}"
        if floors and key in floors:
            problems.append(f"removal of `{key}` after deprecation fails the floor: {floors[key]}")
    if deprecated and not acknowledged:
        problems.append(f"{len(deprecated)} removal(s) after deprecation need the pull request's compat trailer.")
    if added:
        notes.append(f"{len(added)} added operation(s) or parameter(s): a request that depends on one is a new "
                     "field or route, which an old server already rejects; only behaviour that changes nothing in "
                     "the request's shape needs a requirement name.")
    span = lambda api: "none" if not api else (api["legacy"] and f"legacy {api['legacy']}") or f"{api['min']}..{api['max']}"  # noqa: E731
    lines = [MARKER, "### OpenAPI classification", "",
             f"Envelope `{span(base_api)}` -> `{span(head_api)}` ({kind or 'invalid'}); {len(wire)} wire change(s) "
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
        lines.append(f"- Admission: {len(admission)} change(s) to the `Omnigraph-Api` header parameter "
                     "(derived from the table; never a justification for an envelope move).")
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
    parser.add_argument("--released-api-max", type=int, help="newest released envelope version, for tests")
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
    released_api_max = args.released_api_max
    if released_api_max is None:
        released_api_max = compat.released_api_max_of(show(args.base, compat.MANIFEST))
    fragments = {p: Path(p).read_text() for p in compat.changed_fragments(args.base) if Path(p).is_file()}
    acknowledged = any(compat.TRAILER.match(line) for text in fragments.values() for line in text.splitlines())
    allow = Path(args.extensible)
    markdown, ok = classify(
        changes, compat.parse_api(base_table, base_lib), compat.parse_api(head_table, head_lib),
        released_api_max=released_api_max, extensible=load_allowlist(allow.read_text()) if allow.is_file() else frozenset(),
        acknowledged=acknowledged, floors=deprecation_floors(changes, released, datetime.datetime.now(datetime.timezone.utc)))
    Path(args.out).write_text(markdown)
    print(markdown)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))
    sys.exit(main())

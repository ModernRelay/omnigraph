#!/usr/bin/env python3
"""The release manifest: what each release understands, one row each.

`compat/releases.json` lists the releases a client can face as a server: the
stable releases and the rolling `edge` build. Each client runs its live suite
against the rows its envelope versions intersect, plus the old envelope-0
servers (which must refuse it), `edge` and the managed pin (docs/dev/ci.md,
"Release manifest and the cross-version matrix"). The manifest is the only list
of "which servers"; no workflow types one in, and the support window is
whatever the matrix runs.

    release-manifest.py validate [--manifest compat/releases.json]
    release-manifest.py matrix --speaks 1[,2] [--last N]
    release-manifest.py generate --version-json FILE --compat-source FILE [--channel stable|edge] [--released DATE] [--out FILE]
    release-manifest.py add --row FILE [--manifest compat/releases.json]

A row of a release before the declaration (`declared: false`) records the legacy
`http_contract` it sent (`0.x`, verbatim) and is envelope 0 (`api {0, 0}`). A
declared row carries `api {min, max, deprecated}`, `gq {min, max}`,
`internal_schema {writes, serves}` and `requirements` (the names the build
understands). The envelope-0 rows are the servers a new client must be refused
by.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).parent
_SPEC = importlib.util.spec_from_file_location("check_compat_fragments", HERE / "check-compat-fragments.py")
assert _SPEC is not None and _SPEC.loader is not None
lint = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = lint
_SPEC.loader.exec_module(lint)

DEFAULT = "compat/releases.json"
FORMAT = 1
STABLE = re.compile(r"(\d+)\.(\d+)\.(\d+)")
EDGE = "edge"


def version_key(release: str) -> tuple[int, int, int]:
    match = STABLE.fullmatch(release)
    return (int(match[1]), int(match[2]), int(match[3])) if match else (10**9, 0, 0)


def validate(manifest: dict) -> list[str]:
    errors: list[str] = []
    if manifest.get("format") != FORMAT:
        errors.append(f"format must be {FORMAT}")
    first = manifest.get("first_declaring")
    if not isinstance(first, str) or not STABLE.fullmatch(first):
        errors.append("`first_declaring` must name the first release that declares (X.Y.Z)")
        first = "0.0.0"
    rows = manifest.get("releases")
    if not isinstance(rows, list) or not rows:
        return errors + ["`releases` must be a non-empty list"]
    seen: set[tuple[str, str]] = set()
    previous: tuple[int, int, int] | None = None
    edge_seen = False
    for index, row in enumerate(rows):
        where = f"releases[{index}]"
        if not isinstance(row, dict):
            errors.append(f"{where}: not an object")
            continue
        release, channel, declared = row.get("release"), row.get("channel"), row.get("declared")
        where = f"{where} ({release})"
        if channel not in ("stable", "edge"):
            errors.append(f"{where}: channel must be `stable` or `edge`")
            continue
        if not isinstance(declared, bool):
            errors.append(f"{where}: declared must be true or false")
            continue
        if (release, channel) in seen:
            errors.append(f"{where}: appears twice")
        seen.add((release, channel))
        if channel == "stable":
            if edge_seen:
                errors.append(f"{where}: stable rows come before the `edge` row")
            if not isinstance(release, str) or not STABLE.fullmatch(release):
                errors.append(f"{where}: a stable release is X.Y.Z")
                continue
            key = version_key(release)
            if previous is not None and key <= previous:
                errors.append(f"{where}: stable rows are sorted by ascending version")
            previous = key
            if declared and key < version_key(first):
                errors.append(f"{where}: declared before the first declaring release {first}")
            if not declared and key >= version_key(first):
                errors.append(f"{where}: at or after the first declaring release {first}, so it must declare")
        else:
            edge_seen = True
            if release != EDGE:
                errors.append(f"{where}: the edge row is named `edge`")
            if not declared:
                errors.append(f"{where}: the edge build declares")
        if declared:
            errors += validate_declared(where, row)
        else:
            if not isinstance(row.get("http_contract"), str) or not re.fullmatch(r"\d+\.\d+", row["http_contract"]):
                errors.append(f"{where}: an undeclared row records the legacy `http_contract` it sent (N.M)")
            if row.get("api") != {"min": 0, "max": 0, "deprecated": []}:
                errors.append(f"{where}: an undeclared row is envelope 0: api {{min: 0, max: 0, deprecated: []}}")
            if row.get("requirements", []) != []:
                errors.append(f"{where}: an undeclared row lists no requirements")
    return errors


def validate_declared(where: str, row: dict) -> list[str]:
    errors: list[str] = []
    for retired in ("capabilities", "capabilities_digest", "cli_capabilities", "gq_languages"):
        if retired in row:
            errors.append(f"{where}: `{retired}` is not a field of a revision-3 row")
    api = row.get("api")
    if not (isinstance(api, dict) and all(isinstance(api.get(k), int) for k in ("min", "max"))
            and isinstance(api.get("deprecated", []), list)):
        errors.append(f"{where}: a declared row has api {{min, max, deprecated}}")
    elif not 0 <= api["min"] <= api["max"] or not set(api.get("deprecated", [])) <= set(range(api["min"], api["max"] + 1)):
        errors.append(f"{where}: api range {api['min']}..{api['max']} (deprecated {api.get('deprecated')}) is not a legal range")
    gq = row.get("gq")
    if not (isinstance(gq, dict) and isinstance(gq.get("min"), int) and isinstance(gq.get("max"), int)
            and gq["min"] <= gq["max"]):
        errors.append(f"{where}: gq is {{min, max}} with min <= max")
    schema = row.get("internal_schema")
    if not (isinstance(schema, dict) and isinstance(schema.get("writes"), int)
            and isinstance(schema.get("serves"), list) and len(schema["serves"]) == 2):
        errors.append(f"{where}: internal_schema is {{writes, serves: [lo, hi]}}")
    names = row.get("requirements")
    if not (isinstance(names, list) and all(isinstance(n, str) for n in names)):
        errors.append(f"{where}: requirements is a list of names")
        return errors
    for name in names:
        if not lint.NAME.fullmatch(name):
            errors.append(f"{where}: requirement `{name}` is not dotted lowercase {lint.NAME.pattern}")
    if names != sorted(names) or len(set(names)) != len(names):
        errors.append(f"{where}: requirements are sorted and unique")
    return errors


def matrix(manifest: dict, speaks: set[int], last: int) -> list[dict]:
    """The servers a client that sends `speaks` must run its live suite against.

    - `release`: the newest `last` declared stable releases whose envelope range
      intersects (`expect: serves`);
    - `legacy-envelope-0`: the newest `last` stable releases before the
      envelope, which speak only envelope 0 (`expect: refuses` unless the client
      speaks 0): the proof that an old server refuses a new client;
    - `edge`: the rolling build, when its range intersects;
    - `managed-pin`: resolved by the control plane, not here."""
    declared = [row for row in manifest["releases"] if row["channel"] == "stable" and row["declared"]
                and speaks & set(range(row["api"]["min"], row["api"]["max"] + 1))]
    declared = sorted(declared, key=lambda row: version_key(row["release"]))[-last:]
    result = [{"kind": "release", "release": row["release"], "api": row["api"], "expect": "serves"}
              for row in declared]
    legacy = [row for row in manifest["releases"] if row["channel"] == "stable" and not row["declared"]]
    legacy = sorted(legacy, key=lambda row: version_key(row["release"]))[-last:]
    expect = "serves" if 0 in speaks else "refuses"
    result += [{"kind": "legacy-envelope-0", "release": row["release"], "api": row["api"],
                "http_contract": row["http_contract"], "expect": expect} for row in legacy]
    edge = next((row for row in manifest["releases"] if row["channel"] == "edge"), None)
    if edge is not None and speaks & set(range(edge["api"]["min"], edge["api"]["max"] + 1)):
        result.append({"kind": "edge", "release": EDGE, "api": edge["api"], "expect": "serves"})
    result.append({"kind": "managed-pin", "release": None, "api": None, "expect": "serves"})
    return result


def generate(version_json: dict, compat_source: str, channel: str, released: str | None) -> dict:
    """One row, from `omnigraph version --json` and the table at the built commit.

    The requirement names are the server's: they come from the table's
    `REQUIREMENTS`, because the CLI reports only what it needs itself."""
    rows, problems = lint.parse_rows(compat_source)
    if problems:
        raise SystemExit("; ".join(problems))
    server_api = lint.parse_api(compat_source, None)
    gq = lint.parse_gq(compat_source)
    if server_api is None or server_api["max"] is None or gq is None:
        raise SystemExit("the table declares no API_MIN, API_MAX, GQ_MIN or GQ_MAX")
    version = str(version_json["version"])
    core = version.split("-")[0].split("+")[0]
    row = {
        "release": core if channel == "stable" else EDGE,
        "channel": channel,
        "declared": True,
        "api": {"min": server_api["min"], "max": server_api["max"], "deprecated": server_api["deprecated"]},
        "gq": {"min": gq[0], "max": gq[1]},
        "internal_schema": version_json["internal_schema"],
        "requirements": sorted(rows),
        "build": version,
    }
    if version_json.get("commit"):
        row["commit"] = version_json["commit"]
    if released:
        row["released"] = released
    return row


def add(manifest: dict, row: dict) -> dict:
    """The manifest with `row` replacing its channel's row for that release."""
    rows = [r for r in manifest["releases"] if (r["release"], r["channel"]) != (row["release"], row["channel"])]
    rows.append(row)
    stable = sorted((r for r in rows if r["channel"] == "stable"), key=lambda r: version_key(r["release"]))
    edge = [r for r in rows if r["channel"] == "edge"]
    return {**manifest, "releases": stable + edge}


def load(path: str) -> dict:
    return json.loads(Path(path).read_text())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("command", choices=("validate", "matrix", "generate", "add"))
    parser.add_argument("--manifest", default=DEFAULT)
    parser.add_argument("--speaks", default="1", help="comma-separated envelope versions the client sends")
    parser.add_argument("--last", type=int, default=3, help="newest N stable releases to include")
    parser.add_argument("--version-json")
    parser.add_argument("--compat-source")
    parser.add_argument("--channel", default="stable", choices=("stable", "edge"))
    parser.add_argument("--released")
    parser.add_argument("--row")
    parser.add_argument("--out")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        import test_release_manifest as tests  # noqa: PLC0415

        return tests.run_all()
    if args.command == "validate":
        errors = validate(load(args.manifest))
        for error in errors:
            print(f"error: {error}")
        return 1 if errors else 0
    if args.command == "matrix":
        speaks = {int(v) for v in args.speaks.split(",") if v.strip()}
        print(json.dumps(matrix(load(args.manifest), speaks, args.last), indent=2))
        return 0
    if args.command == "generate":
        row = generate(json.loads(Path(args.version_json).read_text()), Path(args.compat_source).read_text(),
                       args.channel, args.released)
        text = json.dumps(row, indent=2) + "\n"
        Path(args.out).write_text(text) if args.out else print(text, end="")
        return 0
    manifest = add(load(args.manifest), json.loads(Path(args.row).read_text()))
    errors = validate(manifest)
    if errors:
        for error in errors:
            print(f"error: {error}")
        return 1
    Path(args.manifest).write_text(json.dumps(manifest, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(HERE))
    sys.exit(main())

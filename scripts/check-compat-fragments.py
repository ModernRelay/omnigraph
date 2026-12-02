#!/usr/bin/env python3
"""Bookkeeping and evidence checks for the declared client contract.

The server declares what it speaks in one table,
`crates/omnigraph-api-types/src/compat.rs`: the envelope version range
(`API_MIN`, `API_MAX`, `API_DEPRECATED`) and the capability registry
(`CAPABILITIES`). This check proves that table and the `changelog.d`
fragments tell one story (docs/dev/ci.md, "Compatibility declaration"). It
proves bookkeeping consistency and that evidence exists; it does not decide
whether a change alters behaviour. A reviewer does.

Rules, all computed from the diff (the pull-request title and the
`skip-changelog` label play no part):

1. Every `changelog.d` fragment added or changed since the base that is a
   `*.breaking.md` or `*.changed.md` note ends with one trailer,
   `<!-- compat: surface=S[,S] api=A capabilities=D -->`. `S` names surfaces,
   `A` is `unchanged`, `add`, `retire` or `reset`, and `D` is `none:<reason>`
   or a comma-separated list of `+name` / `-name`. Fragments of other
   categories may carry one; if they do it is validated.
2. A pull request that changes `openapi.json` or the table adds or changes
   some fragment (any category) whose trailer records the decision.
3. The union of the fragments' deltas equals the registry's base-to-head diff of
   ACTIVE names; each delta item's registry surface is among the fragment's
   surfaces; `none:` is allowed only with `api=unchanged`; `add`, `retire` and
   `reset` name `http`.
4. A registry row is never deleted or reworded: per name, `surface` and
   `summary` (the promise) never change, a retired name stays registered, and
   a retired name returns only with the identical promise. Names follow one
   grammar, rows are sorted, and an active row names a conformance test
   `path::fn` that exists.
5. The envelope range moves only with the fragment that says so, and the
   trailer's `api=` equals the move the diff makes: `add` raises `API_MAX`
   past every released envelope version and keeps the lower ones; `retire`
   raises `API_MIN`, only for versions listed in `API_DEPRECATED` for at least
   two released minors and 60 days; `reset` is the one fixed transition from
   the legacy `HTTP_API_CONTRACT` `"0.14"` to the range 1..1. Listing a
   version in `API_DEPRECATED` needs a `*.deprecated.md` fragment.

`--base REF` (default `origin/main`) names the base; the head is the working
tree. `--released 0.17,0.18` overrides the released minors read from `v0.N.P`
tags; `--released-api-max N` overrides the newest released envelope version
read from `compat/releases.json` at the base. `--self-test` runs the
in-memory cases.
"""

from __future__ import annotations

import argparse
import datetime
import json
import re
import subprocess
import sys
from pathlib import Path

TABLE = "crates/omnigraph-api-types/src/compat.rs"
LIB = "crates/omnigraph-api-types/src/lib.rs"
OPENAPI = "openapi.json"
SURFACES = ("http", "cli", "gq", "pg", "cluster_yaml", "policy", "storage_format")
SURFACE_VARIANTS = {"Http": "http", "Cli": "cli", "Gq": "gq", "Pg": "pg", "ClusterYaml": "cluster_yaml",
                    "Policy": "policy", "StorageFormat": "storage_format"}
APIS = ("unchanged", "add", "retire", "reset")
TRAILER = re.compile(r"^<!--\s*compat:\s*(?P<fields>.*?)\s*-->\s*$")
# One grammar; crates/omnigraph-api-types/src/compat.rs checks the same expression.
NAME = re.compile(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+")
LEGACY_CONTRACT = re.compile(r'\bHTTP_API_CONTRACT:\s*&str\s*=\s*"(?P<value>[^"]*)"')
API_MIN = re.compile(r"\bpub const API_MIN:\s*u32\s*=\s*(\d+)\s*;")
API_MAX = re.compile(r"\bpub const API_MAX:\s*u32\s*=\s*(\d+)\s*;")
API_DEPRECATED = re.compile(r"\bpub const API_DEPRECATED:\s*&\[u32\]\s*=\s*&\[([^\]]*)\]\s*;")
MANIFEST = "compat/releases.json"
DEPRECATION_MINORS, DEPRECATION_DAYS = 2, 60
FRAGMENT = re.compile(r"changelog\.d/[^/]+\.(?P<category>breaking|added|changed|fixed|performance|deprecated|removed)\.md")
NEEDS_TRAILER = ("breaking", "changed")
CONTRACT_VALUE = re.compile(r"(\d+)\.(\d+)")
RESET_FROM = "0.14"
TEST_REF = re.compile(r"(?P<path>[^:]+\.rs)::(?P<fn>[A-Za-z_][A-Za-z0-9_]*)")


def contract_tuple(value: str | None) -> tuple[int, int] | None:
    match = CONTRACT_VALUE.fullmatch(value or "")
    return (int(match[1]), int(match[2])) if match else None


# --------------------------------------------------------------------------
# The registry: whole struct literals, not any `name:` in the file.

def _matching(source: str, start: int, opener: str, closer: str) -> int:
    """Index of the bracket closing the one at `start`, skipping string literals."""
    depth, i = 0, start
    while i < len(source):
        char = source[i]
        if char == '"':
            i += 1
            while i < len(source) and source[i] != '"':
                i += 2 if source[i] == "\\" else 1
        elif char == opener:
            depth += 1
        elif char == closer:
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ValueError(f"unbalanced {opener}{closer} in the registry")


def _field(body: str, name: str, pattern: str) -> str | None:
    match = re.search(rf"\b{name}:\s*{pattern}", body)
    return match[1] if match else None


def parse_rows(source: str | None) -> tuple[dict[str, dict], list[str]]:
    """(rows by name, problems) of the `CAPABILITIES` registry; empty when absent."""
    if not source:
        return {}, []
    start = source.find("pub const CAPABILITIES")
    if start < 0:
        return {}, []
    equals = source.index("=", start)
    open_at = source.index("[", equals)
    close_at = _matching(source, open_at, "[", "]")
    body = source[open_at + 1:close_at]
    rows: dict[str, dict] = {}
    problems: list[str] = []
    order: list[str] = []
    cursor = 0
    while True:
        found = re.compile(r"\bCapability\s*\{").search(body, cursor)
        if not found:
            break
        end = _matching(body, found.end() - 1, "{", "}")
        literal = body[found.end():end]
        cursor = end + 1
        name = _field(literal, "name", r'"((?:[^"\\]|\\.)*)"')
        surface = _field(literal, "surface", r"Surface::(\w+)")
        status = _field(literal, "status", r"Status::(\w+)")
        summary = _field(literal, "summary", r'"((?:[^"\\]|\\.)*)"')
        test = _field(literal, "test", r'"((?:[^"\\]|\\.)*)"')
        if name is None:
            problems.append("a registry row has no `name`")
            continue
        missing = [f for f, v in (("surface", surface), ("status", status), ("summary", summary), ("test", test)) if v is None]
        if missing:
            problems.append(f"registry row `{name}` lacks {', '.join(missing)}")
            continue
        if surface not in SURFACE_VARIANTS:
            problems.append(f"registry row `{name}` has unknown surface `{surface}`")
            continue
        if status not in ("Active", "Retired"):
            problems.append(f"registry row `{name}` has unknown status `{status}`")
            continue
        if name in rows:
            problems.append(f"registry name `{name}` appears twice")
            continue
        holder = _field(literal, "holder", r"Holder::(\w+)")
        rows[name] = {"surface": SURFACE_VARIANTS[surface], "active": status == "Active", "summary": summary,
                      "test": test, "holder": holder}
        order.append(name)
    if order != sorted(order):
        problems.append("registry rows are not sorted by name")
    return rows, problems


def parse_api(table: str | None, lib: str | None = None) -> dict | None:
    """The envelope range a source pair declares, or None when it declares nothing.

    `{"min", "max", "deprecated", "legacy"}`: the table's `API_MIN`, `API_MAX`
    and `API_DEPRECATED`; before the table existed only the legacy
    `HTTP_API_CONTRACT` literal of `lib.rs` (`legacy`, no range)."""
    source = table or ""
    low, high = API_MIN.search(source), API_MAX.search(source)
    if low and high:
        listed = API_DEPRECATED.search(source)
        deprecated = sorted(int(v) for v in re.findall(r"\d+", listed[1])) if listed else []
        return {"min": int(low[1]), "max": int(high[1]), "deprecated": deprecated, "legacy": None}
    legacy = LEGACY_CONTRACT.search(lib or "") or LEGACY_CONTRACT.search(source)
    if legacy:
        return {"min": None, "max": None, "deprecated": [], "legacy": legacy["value"]}
    return None


def api_kind(base: dict | None, head: dict | None) -> tuple[str | None, str | None]:
    """(the move the diff makes, a reason it is not a legal move).

    `reset`, `add`, `retire` or `unchanged`; the reason is set when the diff is
    none of them."""
    if head is None and base is None:
        return "unchanged", None  # a tree with no declaration at all: nothing to move
    if head is None or head["max"] is None:
        return None, "the table declares no API_MIN and API_MAX"
    if head["min"] > head["max"] or head["min"] < 1:
        return None, f"the range {head['min']}..{head['max']} is empty or starts below 1"
    if not set(head["deprecated"]) <= set(range(head["min"], head["max"] + 1)):
        return None, f"API_DEPRECATED {head['deprecated']} is not inside the range {head['min']}..{head['max']}"
    if base is None or base["max"] is None:
        if base is not None and base["legacy"] == RESET_FROM and (head["min"], head["max"]) == (1, 1):
            return "reset", None
        was = "no declaration" if base is None else f"the legacy contract {base['legacy']!r}"
        return None, (f"the one fixed reset is the legacy contract {RESET_FROM!r} -> the range 1..1; "
                      f"this change is {was} -> {head['min']}..{head['max']}")
    grew, shrank = head["max"] > base["max"], head["min"] > base["min"]
    if head["max"] < base["max"] or head["min"] < base["min"]:
        return None, "the range only moves up: a version removed from it is retired, never reinstated"
    if grew and shrank:
        return None, "add a version (api=add) and retire one (api=retire) in separate changes"
    if grew:
        return "add", None
    if shrank:
        return "retire", None
    return "unchanged", None


def parse_table(source: str | None, lib: str | None = None) -> tuple[frozenset[str], dict | None]:
    """(active capability names, the declared envelope range)."""
    rows, _ = parse_rows(source)
    return frozenset(name for name, row in rows.items() if row["active"]), parse_api(source, lib)


def check_registry(base: dict[str, dict], head: dict[str, dict], parse_problems: list[str],
                   read_file) -> list[str]:
    """Durable identity: the rows' rules, against the base and on their own."""
    errors = list(parse_problems)
    for name, row in head.items():
        if not NAME.fullmatch(name):
            errors.append(f"registry name `{name}` is not dotted lowercase {NAME.pattern}")
        if not row["summary"].strip():
            errors.append(f"registry row `{name}` has an empty promise")
        if row["active"]:
            ref = TEST_REF.fullmatch(row["test"])
            if not ref:
                errors.append(f"active registry row `{name}` needs `test: \"path/to/file.rs::fn_name\"`, "
                              f"found {row['test']!r}")
            else:
                text = read_file(ref["path"])
                if text is None:
                    errors.append(f"registry row `{name}`: conformance test file {ref['path']} does not exist")
                elif not re.search(rf"\bfn\s+{re.escape(ref['fn'])}\b", text):
                    errors.append(f"registry row `{name}`: {ref['path']} has no `fn {ref['fn']}`")
    for name, was in base.items():
        now = head.get(name)
        if now is None:
            errors.append(f"registry row `{name}` was deleted; a name is never freed. Set `status: Status::Retired` instead")
            continue
        if now["surface"] != was["surface"]:
            errors.append(f"registry row `{name}` changed surface {was['surface']} -> {now['surface']}: a name's "
                          "promise never changes; retire it and register a new name")
        if now["summary"] != was["summary"]:
            errors.append(f"registry row `{name}` changed its promise: a name's meaning never changes; retire it "
                          "and register a new name (a retired name returns only with the identical promise)")
    return errors


# --------------------------------------------------------------------------
# Fragments.

def parse_trailer(path: str, text: str, required: bool) -> tuple[dict | None, list[str]]:
    """The trailer's fields, or the reasons it is missing or malformed. None and no
    errors for an optional trailer that is absent."""
    lines = [line for line in text.splitlines() if TRAILER.match(line)]
    if not lines and not required:
        return None, []
    if len(lines) != 1:
        return None, [f"{path}: needs exactly one `<!-- compat: surface=S api=A capabilities=D -->` "
                      f"trailer, found {len(lines)}"]
    fields = dict(part.split("=", 1) for part in TRAILER.match(lines[0])["fields"].split() if "=" in part)
    errors = []
    unknown = set(fields) - {"surface", "api", "capabilities"}
    if "contract" in unknown:
        errors.append(f"{path}: the trailer field `contract=` is now `api=` ({', '.join(APIS)})")
        unknown.discard("contract")
    if unknown:
        errors.append(f"{path}: unknown trailer field(s) {sorted(unknown)}")
    surfaces = [s for s in fields.get("surface", "").split(",") if s]
    if not surfaces or any(s not in SURFACES for s in surfaces) or len(set(surfaces)) != len(surfaces):
        errors.append(f"{path}: surface={fields.get('surface')!r} must be distinct names from {', '.join(SURFACES)}, "
                      "comma-separated")
    if "contract" not in fields and fields.get("api") not in APIS:
        errors.append(f"{path}: api={fields.get('api')!r} is not one of {', '.join(APIS)}")
    delta: set[str] = set()
    none_reason: str | None = None
    raw = fields.get("capabilities")
    if raw is None:
        errors.append(f"{path}: capabilities= is required (`none:<reason>` or `+name,-name`)")
    elif raw.startswith("none:") or raw == "none":
        none_reason = raw.removeprefix("none:").strip()
        if not none_reason or raw == "none":
            errors.append(f"{path}: capabilities=none needs a reason: `none:<reason>`")
    else:
        for item in raw.split(","):
            if len(item) < 2 or item[0] not in "+-" or not NAME.fullmatch(item[1:]):
                errors.append(f"{path}: capability delta item {item!r} is not `+name` or `-name` "
                              f"(dotted lowercase {NAME.pattern})")
            else:
                delta.add(item)
    if none_reason is not None and fields.get("api") in ("add", "retire", "reset"):
        errors.append(f"{path}: capabilities=none is allowed only with api=unchanged; an envelope move "
                      "names the capabilities it adds or removes")
    if fields.get("api") in ("add", "retire", "reset") and "http" not in surfaces:
        errors.append(f"{path}: api={fields.get('api')} moves the envelope range, so surface must include http")
    if errors:
        return None, errors
    return ({"surface": surfaces, "api": fields["api"], "delta": delta, "none": none_reason}, [])


def check_envelope(kind: str | None, reason: str | None, base: dict | None, head: dict | None,
                   parsed: list[tuple[str, dict]], fragments: dict[str, str], *,
                   released: set[tuple[int, int]], released_api_max: int | None, listing, now) -> list[str]:
    """The envelope range's rules: the trailer names the move the diff makes."""
    errors: list[str] = []
    if reason is not None:
        return [f"the envelope range: {reason}"]
    claims = [(path, f["api"]) for path, f in parsed if f["api"] != "unchanged"]
    if kind != "unchanged" and not any(claimed == kind for _, claimed in claims):
        errors.append(f"the envelope range moved ({kind}) but no fragment says api={kind}")
    for path, claimed in claims:
        if claimed != kind:
            errors.append(f"{path}: says api={claimed} but the diff makes the move {kind!r}"
                          if kind != "unchanged" else
                          f"{path}: says api={claimed} but the envelope range is unchanged")
    if kind == "add" and released_api_max is not None and head["max"] <= released_api_max:
        errors.append(f"envelope version {head['max']} is already released (newest released: {released_api_max}); "
                      "a break after a release adds the next version")
    if kind == "retire":
        for version in range(base["min"], head["min"]):
            if version not in base["deprecated"]:
                errors.append(f"envelope version {version} is retired without having been listed in API_DEPRECATED "
                              "for a release: announce it first (a `*.deprecated.md` fragment)")
                continue
            since = listing(version)
            if since is None:
                errors.append(f"envelope version {version} was never listed in API_DEPRECATED by a released "
                              "build: the deprecation window starts at the release that first lists it")
                continue
            (major, minor), date = since
            later = sum(1 for r in released if r > (major, minor))
            days = (now - date).days if date is not None else 0
            if later < DEPRECATION_MINORS or days < DEPRECATION_DAYS:
                errors.append(f"envelope version {version} is listed as deprecated since v{major}.{minor}: "
                              f"{later} released minor(s) and {days} day(s) since; the window is at least "
                              f"{DEPRECATION_MINORS} minors and {DEPRECATION_DAYS} days")
    if base is not None and base["max"] is not None and head is not None:
        gained = set(head["deprecated"]) - set(base["deprecated"])
        if gained and not any(path.endswith(".deprecated.md") for path in fragments):
            errors.append(f"API_DEPRECATED gained {sorted(gained)} but no `*.deprecated.md` fragment announces it")
    return errors


def check(base_table: str | None, head_table: str | None, fragments: dict[str, str],
          base_lib: str | None = None, head_lib: str | None = None, *,
          changed_paths: frozenset[str] | set[str] = frozenset(), released: set[tuple[int, int]] | None = None,
          released_api_max: int | None = None, listing=lambda version: None, now: datetime.datetime | None = None,
          read_file=lambda path: None) -> list[str]:
    """Every violation. `fragments` maps each changed `changelog.d` file to its text;
    `changed_paths` are all paths the pull request changed; `listing(v)` is the
    first stable release that listed envelope version `v` as deprecated, as
    `((major, minor), date)`."""
    now = now or datetime.datetime.now(datetime.timezone.utc)
    base_rows, _ = parse_rows(base_table)
    head_rows, head_problems = parse_rows(head_table)
    base_api = parse_api(base_table, base_lib)
    head_api = parse_api(head_table, head_lib)
    errors: list[str] = []
    parsed: list[tuple[str, dict]] = []
    for path, text in sorted(fragments.items()):
        category = FRAGMENT.fullmatch(path)
        if not category:
            continue
        fields, problems = parse_trailer(path, text, required=category["category"] in NEEDS_TRAILER)
        errors += problems
        if fields:
            parsed.append((path, fields))
    errors += check_registry(base_rows, head_rows, head_problems, read_file)
    if errors:
        return errors

    kind, reason = api_kind(base_api, head_api)
    public = {OPENAPI, TABLE} & set(changed_paths)
    if (public or kind not in (None, "unchanged")) and not parsed:
        what = ", ".join(sorted(public) or ["the envelope range"])
        errors.append(f"this pull request changes {what}, so it adds or changes a changelog.d fragment (any "
                      "category) whose compat trailer records the decision; neither the title nor the "
                      "`skip-changelog` label waives it")

    active = lambda rows: {name for name, row in rows.items() if row["active"]}  # noqa: E731
    table_delta = {f"+{n}" for n in active(head_rows) - active(base_rows)} | {f"-{n}" for n in active(base_rows) - active(head_rows)}
    claimed: dict[str, str] = {}
    for path, fields in parsed:
        for item in fields["delta"]:
            claimed[item] = path
            row = head_rows.get(item[1:])
            if row is not None and row["surface"] not in fields["surface"]:
                errors.append(f"{path}: `{item}` belongs to surface {row['surface']}, which the fragment's "
                              f"surface={','.join(fields['surface'])} omits")
    for item, path in sorted(claimed.items()):
        if item not in table_delta:
            errors.append(f"{path}: claims `{item}` but {TABLE} did not make that change")
    for item in sorted(table_delta - set(claimed)):
        errors.append(f"{TABLE} changed `{item}` but no fragment declares it"
                      if parsed else
                      f"{TABLE} changed `{item}` but the pull request adds no fragment declaring it")

    errors += check_envelope(kind, reason, base_api, head_api, parsed, fragments, released=released or set(),
                             released_api_max=released_api_max, listing=listing, now=now)
    return errors


def none_notices(fragments: dict[str, str]) -> list[str]:
    """Fragments that claim `capabilities=none`: the compat owner reviews each claim."""
    notices = []
    for path, text in sorted(fragments.items()):
        if not FRAGMENT.fullmatch(path):
            continue
        fields, _ = parse_trailer(path, text, required=False)
        if fields and fields["none"] is not None:
            notices.append(f"{path}: capabilities=none:{fields['none']} claims no client-visible rule; the compat "
                           "owner (CODEOWNERS) reviews that claim")
    return notices


# --------------------------------------------------------------------------
# Git and the working tree.

def git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-c", "core.quotePath=false", *args], capture_output=True, text=True)


def changed_files(base: str, prefix: str | None = None) -> list[str]:
    spec = ["--", prefix] if prefix else []
    result = git("diff", "--name-only", "--no-renames", "--diff-filter=AM", f"--merge-base={base}", *spec)
    if result.returncode != 0:
        result = git("diff", "--name-only", "--no-renames", "--diff-filter=AM", base, *spec)
    if result.returncode != 0:
        sys.exit(f"git diff against {base} failed: {result.stderr.strip()}")
    return [p for p in result.stdout.split("\n") if p]


def changed_fragments(base: str) -> list[str]:
    """Every changelog.d note added or changed since the base, in any category."""
    return [p for p in changed_files(base, "changelog.d/") if FRAGMENT.fullmatch(p)]


def base_source(base: str, path: str) -> str | None:
    merge_base = git("merge-base", base, "HEAD")
    ref = merge_base.stdout.strip() if merge_base.returncode == 0 else base
    shown = git("show", f"{ref}:{path}")
    return shown.stdout if shown.returncode == 0 else None


def head_source(path: str) -> str | None:
    return Path(path).read_text() if Path(path).is_file() else None


def released_minors(override: str | None = None) -> set[tuple[int, int]]:
    """Minors of the stable `vMAJOR.MINOR.PATCH` tags, or the `--released` override."""
    if override is not None:
        return {t for t in (contract_tuple(v.strip()) for v in override.split(",") if v.strip()) if t}
    found = set()
    for tag in git("tag", "--list", "v*").stdout.split():
        match = re.fullmatch(r"v(\d+)\.(\d+)\.\d+", tag)
        if match:
            found.add((int(match[1]), int(match[2])))
    return found


def released_api_max_of(manifest: str | None) -> int | None:
    """The newest envelope version a declared stable release serves, from `compat/releases.json`."""
    if not manifest:
        return None
    try:
        rows = json.loads(manifest).get("releases", [])
    except ValueError:
        return None
    highest = [row["api"]["max"] for row in rows
               if row.get("declared") and row.get("channel") == "stable" and isinstance(row.get("api"), dict)]
    return max(highest) if highest else None


def stable_tags() -> list[str]:
    tags = [t for t in git("tag", "--list", "v*").stdout.split() if re.fullmatch(r"v\d+\.\d+\.\d+", t)]
    return sorted(tags, key=lambda t: tuple(int(x) for x in t[1:].split(".")))


def listing_from_tags(version: int):
    """The first stable release whose table lists `version` in `API_DEPRECATED`."""
    for tag in stable_tags():
        shown = git("show", f"{tag}:{TABLE}")
        api = parse_api(shown.stdout, None) if shown.returncode == 0 else None
        if api and version in api["deprecated"]:
            major, minor = (int(x) for x in tag[1:].split(".")[:2])
            stamp = git("log", "-1", "--format=%cI", tag).stdout.strip()
            return (major, minor), (datetime.datetime.fromisoformat(stamp) if stamp else None)
    return None


def run(base: str, released: str | None, released_api_max: int | None) -> int:
    paths = changed_fragments(base)
    fragments = {p: Path(p).read_text() for p in paths if Path(p).is_file()}
    if released_api_max is None:
        released_api_max = released_api_max_of(base_source(base, MANIFEST))
    errors = check(base_source(base, TABLE), head_source(TABLE), fragments,
                   base_source(base, LIB), head_source(LIB),
                   changed_paths=frozenset(changed_files(base)), released=released_minors(released),
                   released_api_max=released_api_max, listing=listing_from_tags, read_file=head_source)
    for error in errors:
        print(f"error: {error}")
    if not errors:
        for notice in none_notices(fragments):
            print(f"notice: {notice}")
    return 1 if errors else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--released", help="comma-separated released minors, for tests")
    parser.add_argument("--released-api-max", type=int, help="newest released envelope version, for tests")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        import test_check_compat_fragments as tests  # noqa: PLC0415

        return tests.run_all()
    return run(args.base, args.released, args.released_api_max)


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))
    sys.exit(main())

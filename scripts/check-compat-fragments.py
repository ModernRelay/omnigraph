#!/usr/bin/env python3
"""Bookkeeping and evidence checks for the declared client contract.

The server declares what it speaks in one registry,
`crates/omnigraph-api-types/src/compat.rs` (`CAPABILITIES`), and one contract
literal, `HTTP_API_CONTRACT` in `crates/omnigraph-api-types/src/lib.rs`. This
check proves that registry, the contract literal and the `changelog.d`
fragments tell one story (docs/dev/ci.md, "Compatibility declaration"). It
proves bookkeeping consistency and that evidence exists; it does not decide
whether a change alters behaviour. A reviewer does.

Rules, all computed from the diff (the pull-request title and the
`skip-changelog` label play no part):

1. Every `changelog.d` fragment added or changed since the base that is a
   `*.breaking.md` or `*.changed.md` note ends with one trailer,
   `<!-- compat: surface=S[,S] contract=C capabilities=D -->`. `S` names
   surfaces, `C` is `unchanged`, `bump` or `reset`, and `D` is
   `none:<reason>` or a comma-separated list of `+name` / `-name`. Fragments
   of other categories may carry one; if they do it is validated.
2. A pull request that changes `openapi.json`, the registry or the contract
   literal adds or changes some fragment (any category) whose trailer records
   the decision.
3. The union of the fragments' deltas equals the registry's base-to-head diff of
   ACTIVE names; each delta item's registry surface is among the fragment's
   surfaces; `none:` is allowed only with `contract=unchanged`; `bump` and
   `reset` name `http`.
4. A registry row is never deleted or reworded: per name, `surface` and
   `summary` (the promise) never change, a retired name stays registered, and
   a retired name returns only with the identical promise. Names follow one
   grammar, rows are sorted, and an active row names a conformance test
   `path::fn` that exists.
5. The contract literal moves exactly when a fragment says `bump` or `reset`.
   `reset` is the single fixed transition 0.14 to 0.18. A `bump` must exceed
   the newest released minor.

`--base REF` (default `origin/main`) names the base; the head is the working
tree. `--released 0.17,0.18` overrides the released minors read from `v0.N.P`
tags. `--self-test` runs the in-memory cases.
"""

from __future__ import annotations

import argparse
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
CONTRACTS = ("unchanged", "bump", "reset")
TRAILER = re.compile(r"^<!--\s*compat:\s*(?P<fields>.*?)\s*-->\s*$")
# One grammar; crates/omnigraph-api-types/src/compat.rs checks the same expression.
NAME = re.compile(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+")
CONTRACT_CONSTANT = re.compile(r'\bHTTP_API_CONTRACT:\s*&str\s*=\s*"(?P<value>[^"]*)"')
FRAGMENT = re.compile(r"changelog\.d/[^/]+\.(?P<category>breaking|added|changed|fixed|performance|deprecated|removed)\.md")
NEEDS_TRAILER = ("breaking", "changed")
CONTRACT_VALUE = re.compile(r"(\d+)\.(\d+)")
RESET_FROM, RESET_TO = "0.14", "0.18"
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
        rows[name] = {"surface": SURFACE_VARIANTS[surface], "active": status == "Active", "summary": summary, "test": test}
        order.append(name)
    if order != sorted(order):
        problems.append("registry rows are not sorted by name")
    return rows, problems


def contract_of(table: str | None, lib: str | None = None) -> str | None:
    """HTTP_API_CONTRACT, read from `lib.rs`, falling back to the table source."""
    match = CONTRACT_CONSTANT.search(lib or table or "")
    return match["value"] if match else None


def parse_table(source: str | None, lib: str | None = None) -> tuple[frozenset[str], str | None]:
    """(active capability names, HTTP_API_CONTRACT)."""
    rows, _ = parse_rows(source)
    return frozenset(name for name, row in rows.items() if row["active"]), contract_of(source, lib)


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
        return None, [f"{path}: needs exactly one `<!-- compat: surface=S contract=C capabilities=D -->` "
                      f"trailer, found {len(lines)}"]
    fields = dict(part.split("=", 1) for part in TRAILER.match(lines[0])["fields"].split() if "=" in part)
    errors = []
    unknown = set(fields) - {"surface", "contract", "capabilities"}
    if unknown:
        errors.append(f"{path}: unknown trailer field(s) {sorted(unknown)}")
    surfaces = [s for s in fields.get("surface", "").split(",") if s]
    if not surfaces or any(s not in SURFACES for s in surfaces) or len(set(surfaces)) != len(surfaces):
        errors.append(f"{path}: surface={fields.get('surface')!r} must be distinct names from {', '.join(SURFACES)}, "
                      "comma-separated")
    if fields.get("contract") not in CONTRACTS:
        errors.append(f"{path}: contract={fields.get('contract')!r} is not one of {', '.join(CONTRACTS)}")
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
    if none_reason is not None and fields.get("contract") in ("bump", "reset"):
        errors.append(f"{path}: capabilities=none is allowed only with contract=unchanged; a contract move "
                      "names the capabilities it adds or removes")
    if fields.get("contract") in ("bump", "reset") and "http" not in surfaces:
        errors.append(f"{path}: contract={fields.get('contract')} moves the HTTP contract, so surface must include http")
    if errors:
        return None, errors
    return ({"surface": surfaces, "contract": fields["contract"], "delta": delta, "none": none_reason}, [])


def check(base_table: str | None, head_table: str | None, fragments: dict[str, str],
          base_lib: str | None = None, head_lib: str | None = None, *,
          changed_paths: frozenset[str] | set[str] = frozenset(), released: set[tuple[int, int]] | None = None,
          read_file=lambda path: None) -> list[str]:
    """Every violation. `fragments` maps each changed `changelog.d` file to its text;
    `changed_paths` are all paths the pull request changed."""
    base_rows, _ = parse_rows(base_table)
    head_rows, head_problems = parse_rows(head_table)
    base_contract = contract_of(base_table, base_lib)
    head_contract = contract_of(head_table, head_lib)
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

    moved_contract = head_contract != base_contract
    public = {OPENAPI, TABLE} & set(changed_paths)
    if (public or moved_contract) and not parsed:
        what = ", ".join(sorted(public) or ["HTTP_API_CONTRACT"])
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

    moves = [(path, f["contract"]) for path, f in parsed if f["contract"] != "unchanged"]
    if moved_contract and not moves:
        errors.append(f"HTTP_API_CONTRACT moved {base_contract!r} -> {head_contract!r} but no fragment says "
                      "contract=bump or contract=reset")
    if not moved_contract and moves:
        errors.append(f"{moves[0][0]}: says contract={moves[0][1]} but HTTP_API_CONTRACT is still {head_contract!r}")
    for path, kind in moves:
        if kind == "reset" and moved_contract and (base_contract, head_contract) != (RESET_FROM, RESET_TO):
            errors.append(f"{path}: contract=reset is the one fixed transition {RESET_FROM} -> {RESET_TO}; "
                          f"this change is {base_contract!r} -> {head_contract!r}. Use contract=bump for a shape break")
        if kind == "bump" and moved_contract:
            new, old = contract_tuple(head_contract), contract_tuple(base_contract)
            if new is None or old is None or new <= old:
                errors.append(f"{path}: a bump moves the contract up ({base_contract!r} -> {head_contract!r})")
            elif released and new <= max(released):
                errors.append(f"{path}: contract {head_contract} is already released; a break after a release "
                              "moves the contract to the next minor")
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


def run(base: str, released: str | None) -> int:
    paths = changed_fragments(base)
    fragments = {p: Path(p).read_text() for p in paths if Path(p).is_file()}
    errors = check(base_source(base, TABLE), head_source(TABLE), fragments,
                   base_source(base, LIB), head_source(LIB),
                   changed_paths=frozenset(changed_files(base)), released=released_minors(released),
                   read_file=head_source)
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
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        import test_check_compat_fragments as tests  # noqa: PLC0415

        return tests.run_all()
    return run(args.base, args.released)


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))
    sys.exit(main())

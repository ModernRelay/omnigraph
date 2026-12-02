#!/usr/bin/env python3
"""Every breaking changelog fragment names its compatibility surface and capability delta.

The server declares its capabilities in one table,
`crates/omnigraph-api-types/src/compat.rs` (`CAPABILITIES`, `HTTP_CONTRACT`).
This check proves the table and the `changelog.d/*.breaking.md` fragments tell
the same story (docs/dev/ci.md, "Compatibility declaration"):

1. Every breaking fragment added or changed since the base ends with a trailer
   `<!-- compat: surface=S contract=C capabilities=D -->`. `S` is one surface,
   `C` is `unchanged`, `bump` or `reset`, and `D` is `none:<reason>` or a
   comma-separated list of `+name` / `-name`.
2. The union of the fragments' deltas equals the table's base-to-head diff: a
   claimed `+x` the table did not gain, or a table change no fragment
   declares, fails. A table change with no fragment at all fails.
3. `HTTP_CONTRACT` changed since the base exactly when some fragment says
   `bump` or `reset`. `reset` is the one-time baseline declaration, accepted
   only while the base has no declaration table.

`--base REF` (default `origin/main`) names the base; the head is the working
tree. `--self-test` runs the in-memory cases.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

TABLE = "crates/omnigraph-api-types/src/compat.rs"
SURFACES = ("http", "cli", "gq", "pg", "cluster_yaml", "policy", "storage_format")
CONTRACTS = ("unchanged", "bump", "reset")
TRAILER = re.compile(r"^<!--\s*compat:\s*(?P<fields>.*?)\s*-->\s*$")
CAPABILITY_ROW = re.compile(r'\bname:\s*"(?P<name>[^"]*)"')
NAME = re.compile(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+")
LIB = "crates/omnigraph-api-types/src/lib.rs"
CONTRACT_CONSTANT = re.compile(r'\bHTTP_API_CONTRACT:\s*&str\s*=\s*"(?P<value>[^"]*)"')
FRAGMENT = re.compile(r"changelog\.d/[^/]+\.breaking\.md")


def parse_table(source: str | None, lib: str | None = None) -> tuple[frozenset[str], str | None]:
    """(capability names, HTTP_API_CONTRACT) of the table source and `lib.rs`.

    The contract literal lives in `lib.rs`, where release tooling and the docs
    check read it; `compat.rs` names it as `HTTP_CONTRACT`. Either source may
    be absent.
    """
    names = frozenset(row["name"] for row in CAPABILITY_ROW.finditer(source)) if source else frozenset()
    contract = CONTRACT_CONSTANT.search(lib or source or "")
    return names, contract["value"] if contract else None


def parse_trailer(path: str, text: str) -> tuple[dict | None, list[str]]:
    """The trailer's fields, or the reasons it is missing or malformed."""
    lines = [line for line in text.splitlines() if TRAILER.match(line)]
    if len(lines) != 1:
        return None, [f"{path}: needs exactly one `<!-- compat: surface=S contract=C capabilities=D -->` "
                      f"trailer, found {len(lines)}"]
    fields = dict(part.split("=", 1) for part in TRAILER.match(lines[0])["fields"].split() if "=" in part)
    errors = []
    unknown = set(fields) - {"surface", "contract", "capabilities"}
    if unknown:
        errors.append(f"{path}: unknown trailer field(s) {sorted(unknown)}")
    if fields.get("surface") not in SURFACES:
        errors.append(f"{path}: surface={fields.get('surface')!r} is not one of {', '.join(SURFACES)}")
    if fields.get("contract") not in CONTRACTS:
        errors.append(f"{path}: contract={fields.get('contract')!r} is not one of {', '.join(CONTRACTS)}")
    delta: set[str] = set()
    raw = fields.get("capabilities")
    if raw is None:
        errors.append(f"{path}: capabilities= is required (`none:<reason>` or `+name,-name`)")
    elif raw.startswith("none:") or raw == "none":
        if not raw.removeprefix("none:").strip() or raw == "none":
            errors.append(f"{path}: capabilities=none needs a reason: `none:<reason>`")
    else:
        for item in raw.split(","):
            if len(item) < 2 or item[0] not in "+-" or not NAME.fullmatch(item[1:]):
                errors.append(f"{path}: capability delta item {item!r} is not `+name` or `-name` "
                              "(dotted lowercase)")
            else:
                delta.add(item)
    if errors:
        return None, errors
    return {"surface": fields["surface"], "contract": fields["contract"], "delta": delta}, []


def check(base_table: str | None, head_table: str | None, fragments: dict[str, str],
          base_lib: str | None = None, head_lib: str | None = None) -> list[str]:
    """Every violation, given both table sources and the changed breaking fragments."""
    base_names, base_contract = parse_table(base_table, base_lib)
    head_names, head_contract = parse_table(head_table, head_lib)
    errors: list[str] = []
    parsed = []
    for path, text in sorted(fragments.items()):
        fields, problems = parse_trailer(path, text)
        errors += problems
        if fields:
            parsed.append((path, fields))
    if errors:
        return errors
    table_delta = {f"+{n}" for n in head_names - base_names} | {f"-{n}" for n in base_names - head_names}
    claimed: dict[str, str] = {}
    for path, fields in parsed:
        for item in fields["delta"]:
            claimed[item] = path
    for item, path in sorted(claimed.items()):
        if item not in table_delta:
            errors.append(f"{path}: claims `{item}` but {TABLE} did not make that change")
    for item in sorted(table_delta - set(claimed)):
        errors.append(f"{TABLE} changed `{item}` but no breaking fragment declares it"
                      if parsed else
                      f"{TABLE} changed `{item}` but the pull request adds no breaking fragment declaring it")
    moved = [(path, f["contract"]) for path, f in parsed if f["contract"] != "unchanged"]
    if head_contract != base_contract and not moved:
        errors.append(f"HTTP_CONTRACT moved {base_contract!r} -> {head_contract!r} but no fragment says "
                      "contract=bump or contract=reset")
    if head_contract == base_contract and moved:
        errors.append(f"{moved[0][0]}: says contract={moved[0][1]} but HTTP_CONTRACT is still {head_contract!r}")
    for path, kind in moved:
        if kind == "reset" and base_table is not None:
            errors.append(f"{path}: contract=reset is the one-time baseline declaration; the base already "
                          "declares a table, so use contract=bump for a shape break")
    return errors


def git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-c", "core.quotePath=false", *args], capture_output=True, text=True)


def changed_fragments(base: str) -> list[str]:
    result = git("diff", "--name-only", "--no-renames", "--diff-filter=AM", f"--merge-base={base}", "--", "changelog.d/")
    if result.returncode != 0:
        result = git("diff", "--name-only", "--no-renames", "--diff-filter=AM", base, "--", "changelog.d/")
    if result.returncode != 0:
        sys.exit(f"git diff against {base} failed: {result.stderr.strip()}")
    return [p for p in result.stdout.split("\n") if FRAGMENT.fullmatch(p)]


def base_source(base: str, path: str) -> str | None:
    merge_base = git("merge-base", base, "HEAD")
    ref = merge_base.stdout.strip() if merge_base.returncode == 0 else base
    shown = git("show", f"{ref}:{path}")
    return shown.stdout if shown.returncode == 0 else None


def head_source(path: str) -> str | None:
    return Path(path).read_text() if Path(path).is_file() else None


def run(base: str) -> int:
    fragments = {p: Path(p).read_text() for p in changed_fragments(base) if Path(p).is_file()}
    errors = check(base_source(base, TABLE), head_source(TABLE), fragments,
                   base_source(base, LIB), head_source(LIB))
    for error in errors:
        print(f"error: {error}")
    return 1 if errors else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        import test_check_compat_fragments as tests  # noqa: PLC0415

        return tests.run_all()
    return run(args.base)


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))
    sys.exit(main())

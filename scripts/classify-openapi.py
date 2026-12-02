#!/usr/bin/env python3
"""Classify an `openapi.json` change for the `openapi-classify` job.

Reads `oasdiff changelog --format json` output and the base and head
declaration tables (`crates/omnigraph-api-types/src/compat.rs`, or `lib.rs`
for the contract constant before the table existed), prints the markdown for
the sticky pull-request comment and exits 1 when the change is a shape break
under an unmoved `HTTP_CONTRACT` (docs/dev/ci.md, "Compatibility
declaration"):

- an ERR-level change (severities: `.github/oasdiff-severity.txt`) with the
  contract unchanged fails;
- a moved contract needs some ERR-level change, or the one-time baseline
  reset (the base has no declaration table); otherwise it fails;
- an added operation or parameter with an empty capability diff is a
  non-blocking note: add a capability if a client must detect it.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

MARKER = "<!-- openapi-classify -->"
ERR = 3
ADDITIVE = {"new-endpoint", "endpoint-added", "new-optional-request-parameter", "new-optional-request-property",
            "new-request-path-parameter", "api-path-added"}
LEGACY_CONTRACT = re.compile(r'\bHTTP_API_CONTRACT:\s*&str\s*=\s*"(?P<value>[^"]*)"')

_SPEC = importlib.util.spec_from_file_location("check_compat_fragments", Path(__file__).with_name("check-compat-fragments.py"))
assert _SPEC is not None and _SPEC.loader is not None
compat = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = compat
_SPEC.loader.exec_module(compat)


def contract_of(table: str | None, lib: str | None) -> str | None:
    _, value = compat.parse_table(table)
    if value is None and lib is not None:
        match = LEGACY_CONTRACT.search(lib)
        value = match["value"] if match else None
    return value


def classify(changes: list[dict], base_contract: str | None, head_contract: str | None,
             base_table: str | None, head_table: str | None) -> tuple[str, bool]:
    """(markdown comment, whether the change is acceptable)."""
    errs = [c for c in changes if c.get("level") == ERR]
    added = [c for c in changes if c.get("id") in ADDITIVE]
    base_caps, _ = compat.parse_table(base_table)
    head_caps, _ = compat.parse_table(head_table)
    moved = base_contract != head_contract
    problems, notes = [], []
    if errs and not moved:
        problems.append(f"{len(errs)} ERR-level change(s) while `HTTP_CONTRACT` is still `{head_contract}`: "
                        "a shape break moves the contract to the release minor in development.")
    if moved and not errs and base_table is not None:
        problems.append(f"`HTTP_CONTRACT` moved `{base_contract}` -> `{head_contract}` with no ERR-level change "
                        "and no baseline reset: the contract moves only for a shape break.")
    if added and base_caps == head_caps:
        notes.append(f"{len(added)} added operation(s) or parameter(s) with an empty capability diff: "
                     "add a capability if a client must detect them before sending.")
    lines = [MARKER, "### OpenAPI classification", "",
             f"Contract `{base_contract}` -> `{head_contract}`; {len(changes)} change(s), "
             f"{len(errs)} ERR, {len(added)} additive operation/parameter."]
    lines += ["", *[f"- **Fails:** {p}" for p in problems], *[f"- Note: {n}" for n in notes]]
    for change in errs[:30]:
        lines.append(f"- ERR `{change.get('operation', '')} {change.get('path', '')}`: {change.get('text', '')}")
    if len(errs) > 30:
        lines.append(f"- ... and {len(errs) - 30} more ERR-level change(s)")
    return "\n".join(lines) + "\n", not problems


def show(ref: str, path: str) -> str | None:
    result = subprocess.run(["git", "show", f"{ref}:{path}"], capture_output=True, text=True)
    return result.stdout if result.returncode == 0 else None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--changelog", help="oasdiff changelog --format json output")
    parser.add_argument("--base", help="base commit")
    parser.add_argument("--out", help="write the markdown here")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        import test_check_compat_fragments as tests  # noqa: PLC0415

        return tests.run_all()
    table, lib = "crates/omnigraph-api-types/src/compat.rs", "crates/omnigraph-api-types/src/lib.rs"
    head_table = Path(table).read_text() if Path(table).is_file() else None
    head_lib = Path(lib).read_text()
    base_table = show(args.base, table)
    changes = json.loads(Path(args.changelog).read_text() or "[]") or []
    markdown, ok = classify(changes, contract_of(base_table, show(args.base, lib)),
                            contract_of(head_table, head_lib), base_table, head_table)
    Path(args.out).write_text(markdown)
    print(markdown)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))
    sys.exit(main())

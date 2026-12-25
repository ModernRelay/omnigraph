#!/usr/bin/env python3
"""The compiler error matcher reads the pinned toolchain's diagnostics.

`.github/actions/build-deps/rustc-error-matcher.json` is a GitHub problem
matcher: the runner applies its two patterns to the lines a step prints, and a
pair of lines that fits becomes an error annotation on the job, with the
error's code, message, file, line and column. The cargo jobs build under
`CARGO_TERM_COLOR: always`, so the patterns accept a line with and without
terminal color codes.

This check applies the file's patterns to the shapes rustc prints for an error
(one with a code and a denied lint, each plain and colored, and one with the
color codes and the indentation interleaved) and to the shapes that must make
no annotation: a warning, a note, the closing `error: aborting` line, cargo's
`could not compile` line, and the CLI's own rendering of a refused query, an
`error[code]:` line over `--> line N, column M` or `--> stage: expression`
(crates/omnigraph-cli/src/app.rs, `render_diagnostic`), which a test prints
and only the arrow line tells from rustc's, an expression that ends like a
line and column included. The rustc samples are the lines of rustc 1.97.1 with
the path replaced; nothing here reads the pinned toolchain.

The runner gives a pattern one second a line and removes a matcher that runs
over it three times, so the check also times the arrow pattern on a line of
20,000 spaces, where a pattern that backtracks takes about a second. Run from
the repository root.
"""

from __future__ import annotations

import json
import re
import sys
import time
from pathlib import Path

MATCHER = Path(".github/actions/build-deps/rustc-error-matcher.json")

RED = "\x1b[1m\x1b[91m"
YELLOW = "\x1b[1m\x1b[33m"
GREEN = "\x1b[1m\x1b[92m"
BLUE = "\x1b[1m\x1b[94m"
BOLD = "\x1b[1m"
RESET = "\x1b[0m"

LONG_LINE = " -->" + " " * 20_000 + "x"
LONG_LINE_SECONDS = 0.25

# (first line, second line, the annotation's code, message, file, line, column)
ANNOTATED: list[tuple[str, str, tuple[str | None, str, str, str, str]]] = [
    (
        "error[E0308]: mismatched types",
        " --> crates/omnigraph/src/lib.rs:7:5",
        ("E0308", "mismatched types", "crates/omnigraph/src/lib.rs", "7", "5"),
    ),
    (
        f"{RED}error[E0308]{RESET}{BOLD}: mismatched types{RESET}",
        f" {BLUE}--> {RESET}crates/omnigraph/src/lib.rs:7:5",
        ("E0308", "mismatched types", "crates/omnigraph/src/lib.rs", "7", "5"),
    ),
    (
        "error: unused variable: `unused`",
        "  --> crates/omnigraph/src/lib.rs:10:9",
        (None, "unused variable: `unused`", "crates/omnigraph/src/lib.rs", "10", "9"),
    ),
    (
        f"{RED}error{RESET}{BOLD}: unused variable: `unused`{RESET}",
        f"  {BLUE}--> {RESET}crates/omnigraph/src/lib.rs:10:9",
        (None, "unused variable: `unused`", "crates/omnigraph/src/lib.rs", "10", "9"),
    ),
    (
        f"{RESET}{RED}error[E0308]{RESET}{RESET}{BOLD}: mismatched types{RESET}",
        f"{RESET} {RESET}{BLUE}--> {RESET}{RESET}crates/omnigraph/src/lib.rs:7:5{RESET}",
        ("E0308", "mismatched types", "crates/omnigraph/src/lib.rs", "7", "5"),
    ),
]

# (first line, second line): pairs that must make no annotation
SILENT: list[tuple[str, str]] = [
    ("warning: function `never_called` is never used", " --> crates/omnigraph/src/lib.rs:3:4"),
    (
        f"{YELLOW}warning{RESET}{BOLD}: function `never_called` is never used{RESET}",
        f" {BLUE}--> {RESET}crates/omnigraph/src/lib.rs:3:4",
    ),
    ("note: the lint level is defined here", "  --> crates/omnigraph/src/lib.rs:1:9"),
    (f"{GREEN}note{RESET}: the lint level is defined here", f"  {BLUE}--> {RESET}crates/omnigraph/src/lib.rs:1:9"),
    ("error: aborting due to 1 previous error", ""),
    (f"{RED}error{RESET}{BOLD}: aborting due to 1 previous error; 1 warning emitted{RESET}", ""),
    (
        "error: could not compile `omnigraph-engine` (lib) due to 1 previous error",
        "warning: build failed, waiting for other jobs to finish...",
    ),
    ("error[T59]: the query is refused", "  --> line 3, column 5"),
    ("error[T59]: the query is refused", "  --> typecheck: $a.name"),
    ("error[T59]: the query is refused", "  --> filter: $e.slot == 10:30:45"),
    ("error[E0308]: mismatched types", LONG_LINE),
]


def load_patterns(text: str) -> tuple[dict, dict]:
    matchers = json.loads(text)["problemMatcher"]
    if len(matchers) != 1:
        raise SystemExit(f"::error::{MATCHER} holds {len(matchers)} matchers; this check reads one")
    patterns = matchers[0]["pattern"]
    if len(patterns) != 2:
        raise SystemExit(f"::error::{MATCHER} holds {len(patterns)} patterns; an error is two lines")
    return patterns[0], patterns[1]


def annotate(head: dict, arrow: dict, first_line: str, second_line: str) -> tuple[str | None, str, str, str, str] | None:
    """What the runner reads from two consecutive lines, or None when they make no annotation."""
    first = re.search(head["regexp"], first_line)
    second = re.search(arrow["regexp"], second_line)
    if first is None or second is None:
        return None
    return (
        first.group(head["code"]),
        first.group(head["message"]),
        second.group(arrow["file"]),
        second.group(arrow["line"]),
        second.group(arrow["column"]),
    )


def long_line_seconds(arrow: dict) -> float:
    """The fastest of three runs of the arrow pattern over the long line."""
    pattern = re.compile(arrow["regexp"])
    runs = []
    for _ in range(3):
        start = time.perf_counter()
        pattern.search(LONG_LINE)
        runs.append(time.perf_counter() - start)
    return min(runs)


def check(head: dict, arrow: dict) -> list[str]:
    errors: list[str] = []
    for first_line, second_line, expected in ANNOTATED:
        found = annotate(head, arrow, first_line, second_line)
        if found != expected:
            errors.append(f"::error::{first_line!r} then {second_line!r} reads {found!r}, expected {expected!r}")
    for first_line, second_line in SILENT:
        found = annotate(head, arrow, first_line, second_line)
        if found is not None:
            errors.append(f"::error::{first_line[:80]!r} then {second_line[:80]!r} makes an annotation: {found!r}")
    seconds = long_line_seconds(arrow)
    if seconds > LONG_LINE_SECONDS:
        errors.append(
            f"::error::the arrow pattern took {seconds:.2f} s on a line of {len(LONG_LINE)} characters;"
            f" the runner allows one second a line, and {LONG_LINE_SECONDS} s is this check's bound"
        )
    return errors


def main() -> int:
    if not MATCHER.is_file():
        print(f"::error::no matcher at {MATCHER}; run from the repository root", file=sys.stderr)
        return 1
    head, arrow = load_patterns(MATCHER.read_text())
    errors = check(head, arrow)
    for error in errors:
        print(error, file=sys.stderr)
    if errors:
        return 1
    print(f"compiler error matcher OK ({len(ANNOTATED)} annotated, {len(SILENT)} silent)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

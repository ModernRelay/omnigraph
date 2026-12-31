#!/usr/bin/env python3
"""Each failed test of a nextest JUnit report as one GitHub error annotation.

`Test Workspace` runs under `cargo nextest run --profile ci`, which writes
`target/nextest/ci/junit.xml` with every test's verdict and captured output
(.config/nextest.toml). When the job has failed, the step after the tests runs
this script, and it prints one `::error` workflow command per failed test: the
binary and the test as the title, the failure message and the end of the
captured output as the text. GitHub attaches each to the job as an annotation,
so a failed test is named on the run page and in the checks API without the
log being opened.

GitHub keeps ten error annotations a step, so past ten failures the tenth
annotation lists the names of the rest. It holds 64 KB of text an annotation:
the failure message is cut to its first 2,000 characters, the captured output
to its last 40 lines and 6,000 characters, and any longer text to 60,000
bytes. A missing report prints one plain line and exits 0: nextest ended
before it wrote one. `--self-test` runs the in-memory cases first. Run from
the repository root.
"""

from __future__ import annotations

import argparse
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ANNOTATION_LIMIT = 10
MESSAGE_CHARS = 2000
TAIL_LINES = 40
TAIL_CHARS = 6000
TEXT_BYTES = 60_000
TITLE_CHARS = 255

TERMINAL_ESCAPE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


class Failure:
    def __init__(self, classname: str, name: str, message: str, output: str) -> None:
        self.classname = classname
        self.name = name
        self.message = message
        self.output = output

    def title(self) -> str:
        return f"{self.classname} {self.name}".strip()


def parse_failures(text: str) -> list[Failure]:
    failures: list[Failure] = []
    for element in ET.fromstring(text).iter("testcase"):
        verdict = element.find("failure")
        if verdict is None:
            verdict = element.find("error")
        if verdict is None:
            continue
        streams = [(child.text or "") for tag in ("system-out", "system-err") for child in element.findall(tag)]
        excerpt = verdict.text or ""
        if any(excerpt.strip() in stream for stream in streams):
            excerpt = ""
        output = "\n".join(part.strip("\n") for part in [excerpt, *streams] if part.strip())
        failures.append(Failure(element.get("classname", ""), element.get("name", ""), verdict.get("message", ""), output))
    return failures


def plain(text: str) -> str:
    """The text without CSI sequences such as colors, and without C0 controls other than tab and line feed."""
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    return CONTROL.sub("", TERMINAL_ESCAPE.sub("", text))


def tail(text: str) -> str:
    lines = plain(text).strip("\n").split("\n")
    cut = len(lines) > TAIL_LINES
    kept = "\n".join(lines[-TAIL_LINES:])
    if len(kept) > TAIL_CHARS:
        kept = kept[-TAIL_CHARS:]
        cut = True
    return f"[earlier output cut]\n{kept}" if cut else kept


def escape_data(text: str) -> str:
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def escape_property(text: str) -> str:
    return escape_data(text).replace(":", "%3A").replace(",", "%2C")


def bounded(text: str) -> str:
    """The text cut, at a line end where it has one, to what GitHub holds for one annotation."""
    raw = text.encode("utf-8")
    if len(raw) <= TEXT_BYTES:
        return text
    kept = raw[:TEXT_BYTES].decode("utf-8", errors="ignore")
    if "\n" in kept:
        kept = kept[: kept.rfind("\n")]
    return f"{kept}\n[cut]"


def annotation(title: str, text: str) -> str:
    """One workflow command on one line: a line break in `text` would end it."""
    return f"::error title={escape_property(title[:TITLE_CHARS])}::{escape_data(bounded(text))}"


def annotations(failures: list[Failure]) -> list[str]:
    named = failures if len(failures) <= ANNOTATION_LIMIT else failures[: ANNOTATION_LIMIT - 1]
    lines: list[str] = []
    for failure in named:
        headline = plain(failure.message).strip() or "test failed"
        if len(headline) > MESSAGE_CHARS:
            headline = headline[:MESSAGE_CHARS] + " [cut]"
        detail = tail(failure.output)
        lines.append(annotation(failure.title(), f"{headline}\n\n{detail}" if detail else headline))
    rest = failures[len(named) :]
    if rest:
        lines.append(annotation(f"{len(rest)} more failed tests", "\n".join(failure.title() for failure in rest)))
    return lines


def self_test() -> None:
    noisy = "".join(f"line {number}\n" for number in range(1, 51))
    report = f"""<?xml version="1.0" encoding="UTF-8"?>
<testsuites name="test-workspace" tests="5" failures="2" errors="1">
  <testsuite name="omnigraph-engine::integration" tests="5" failures="2" errors="1">
    <testcase name="reads::passes" classname="omnigraph-engine::integration">
      <system-err>error: printed by a test that passed</system-err>
    </testcase>
    <testcase name="reads::fails, twice" classname="omnigraph-engine::integration">
      <failure message="assertion `left == right` failed: 50% of rows" type="test failure with exit code 101">line 50</failure>
      <system-out>stdout line</system-out>
      <system-err>{noisy}panicked at reads.rs:7:5</system-err>
    </testcase>
    <testcase name="writes::fails" classname="omnigraph-engine::integration">
      <failure type="test failure with exit code 101">thread panicked at writes.rs:3:9</failure>
    </testcase>
    <testcase name="writes::errors" classname="omnigraph-engine::integration">
      <error message="timed out"/>
    </testcase>
    <testcase name="writes::ignored" classname="omnigraph-engine::integration">
      <skipped/>
    </testcase>
  </testsuite>
</testsuites>
"""
    failures = parse_failures(report)
    assert [failure.name for failure in failures] == ["reads::fails, twice", "writes::fails", "writes::errors"], failures
    first, second, third = annotations(failures)
    assert second == (
        "::error title=omnigraph-engine%3A%3Aintegration writes%3A%3Afails::"
        "test failed%0A%0Athread panicked at writes.rs:3:9"
    ), second
    assert third == "::error title=omnigraph-engine%3A%3Aintegration writes%3A%3Aerrors::timed out", third
    assert first.startswith(
        "::error title=omnigraph-engine%3A%3Aintegration reads%3A%3Afails%2C twice::"
        "assertion `left == right` failed: 50%25 of rows%0A%0A[earlier output cut]%0A"
    ), first
    assert first.endswith("%0Aline 50%0Apanicked at reads.rs:7:5"), first
    assert "[earlier output cut]%0Aline 12%0A" in first and "line 11%0A" not in first, first
    assert "\n" not in first, first

    colored = annotations([Failure("binary", "test", "\x1b[1m\x1b[91mpanicked\x1b[0m", "one\r\ntwo\rthree\x07")])
    assert colored == ["::error title=binary test::panicked%0A%0Aone%0Atwo%0Athree"], colored
    forged = annotations([Failure("binary", "test", "", "::add-mask::value\n::error::forged")])
    assert forged == ["::error title=binary test::test failed%0A%0A::add-mask::value%0A::error::forged"], forged

    many = [Failure("binary", f"test_{number}", "", "") for number in range(12)]
    lines = annotations(many)
    assert len(lines) == ANNOTATION_LIMIT, lines
    assert lines[8] == "::error title=binary test_8::test failed", lines
    assert lines[9] == "::error title=3 more failed tests::binary test_9%0Abinary test_10%0Abinary test_11", lines
    assert len(annotations(many[:ANNOTATION_LIMIT])) == ANNOTATION_LIMIT
    assert annotations(many[:ANNOTATION_LIMIT])[9] == "::error title=binary test_9::test failed"
    assert annotations([]) == []

    wide = annotations([Failure("binary", "x" * 400, "", "y" * 9000)])[0]
    assert wide.startswith("::error title=" + "binary " + "x" * (TITLE_CHARS - len("binary ")) + "::"), wide[:300]
    assert wide.endswith("[earlier output cut]%0A" + "y" * TAIL_CHARS), wide[-80:]

    long_message = annotations([Failure("binary", "test", "m" * 70_000, "")])[0]
    assert long_message == "::error title=binary test::" + "m" * MESSAGE_CHARS + " [cut]", long_message[-40:]
    crowd = annotations([Failure("binary", f"test_{number:04d}" + "x" * 80, "", "") for number in range(2000)])
    assert len(crowd) == ANNOTATION_LIMIT, len(crowd)
    assert crowd[9].startswith("::error title=1991 more failed tests::binary test_0009"), crowd[9][:80]
    assert len(crowd[9].encode()) < 64 * 1024 and crowd[9].endswith("%0A[cut]"), (len(crowd[9]), crowd[9][-40:])
    print("self-test OK (13 shapes)")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("report", nargs="?", type=Path, help="nextest JUnit report")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        self_test()
        if args.report is None:
            return 0
    if args.report is None:
        parser.error("a JUnit report path is required unless --self-test runs alone")
    if not args.report.is_file():
        print(f"no JUnit report at {args.report}: nextest ended before it wrote one")
        return 0
    try:
        failures = parse_failures(args.report.read_text())
    except ET.ParseError as error:
        print(f"::error::the JUnit report at {args.report} does not parse: {error}", file=sys.stderr)
        return 1
    for line in annotations(failures):
        print(line)
    print(f"{len(failures)} failed test(s) in {args.report}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

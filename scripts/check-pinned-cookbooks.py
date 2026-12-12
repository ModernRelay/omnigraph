#!/usr/bin/env python3
"""Run every cookbook at the commit a built omnigraph CLI pins through
`init --cookbook`, a lint of its queries and its featured questions.

The cookbooks live in ModernRelay/omnigraph-cookbooks; the CLI reads them at
the one commit it pins (`omnigraph cookbook list --json` reports it). A pin
bump that breaks a cookbook fails here: one that no longer initializes, keeps
its admission lock, has a query the applied schema refuses, or has a featured
question that finds nothing in its seed. Each cookbook is initialized into a
fresh temporary directory; nothing outside it is written.

    python3 scripts/check-pinned-cookbooks.py --binary target/debug/omnigraph
    python3 scripts/check-pinned-cookbooks.py --binary target/debug/omnigraph second-brain
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import subprocess
import sys
import tempfile


def run(binary: pathlib.Path, env: dict, *args: str) -> dict:
    """Run one CLI command with --json and return its result, or fail with
    everything it printed."""
    result = subprocess.run(
        [str(binary), *args, "--json"],
        capture_output=True,
        text=True,
        env=env,
        check=False,
        timeout=600,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"omnigraph {' '.join(args)} exited {result.returncode}\n"
            f"stdout:\n{result.stdout[-4000:]}\nstderr:\n{result.stderr[-4000:]}"
        )
    return json.loads(result.stdout)


def check(binary: pathlib.Path, env: dict, name: str, workspace: pathlib.Path) -> None:
    directory = workspace / name
    report = run(binary, env, "init", "--cookbook", name, str(directory))
    graph = report["graph"]
    scope = ["--target", report["directory"], "--graph", graph]
    assert report["load"]["status"] == "published", report["load"]
    status = run(binary, env, "cluster", "status", "--target", report["directory"])
    assert status["lock_id"] is None, f"{name}: init left admission lock {status['lock_id']}"
    queries = sorted({question["file"] for question in report["next"]["questions"]}
                     | {str(path) for path in (directory / "queries").glob("*.gq")})
    for query in queries:
        run(binary, env, "lint", "--query", query, *scope)
    for question in report["next"]["questions"]:
        args = ["query", question["query"], "--query", question["file"], *scope]
        if "params" in question:
            args += ["--params", json.dumps(question["params"])]
        rows = run(binary, env, *args)["rows"]
        assert rows, f"{name}: {question['question']!r} ({question['query']}) finds nothing in the seed"
    print(f"ok {name}: graph {graph}, {report['load']['total_entities']} entities, "
          f"{len(queries)} query files, {len(report['next']['questions'])} questions")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--binary", type=pathlib.Path, required=True)
    parser.add_argument("cookbooks", nargs="*", help="names to check; default every cookbook")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="pinned-cookbooks-") as workspace:
        workspace = pathlib.Path(workspace)
        # An operator home of its own: no configured target or credential
        # reaches these commands.
        env = {**os.environ, "OMNIGRAPH_HOME": str(workspace / "home")}
        listing = run(args.binary, env, "cookbook", "list")
        names = [cookbook["name"] for cookbook in listing["cookbooks"]]
        print(f"{len(names)} cookbooks in {listing['repository']} at {listing['commit']}")
        unknown = sorted(set(args.cookbooks) - set(names))
        if unknown:
            print(f"not at the pinned commit: {', '.join(unknown)}", file=sys.stderr)
            return 1
        failures = []
        for name in args.cookbooks or names:
            try:
                check(args.binary, env, name, workspace)
            except AssertionError as error:
                failures.append(name)
                print(f"FAIL {name}: {error}", file=sys.stderr)
        if failures:
            print(f"{len(failures)} cookbook(s) failed: {', '.join(failures)}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

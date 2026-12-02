"""Manual release qualification owner, invoked by cli_cluster_e2e::native_aws_s3_takeover."""

import argparse
import json
from pathlib import Path
import subprocess

from aws import NativeAws
from crashes import CRASH_CASES
import iam
from journey import Journey


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("cli", "server", "commit", "version", "run-id", "deployments", "contract-header", "contract"):
        parser.add_argument("--" + arg, required=True)
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("Python assertions are required")
    for name, binary, flag in (("omnigraph", args.cli, "version"), ("omnigraph-server", args.server, "--version")):
        report = subprocess.check_output([binary, flag], text=True, timeout=30).splitlines()
        if not report or report[0] != f"{name} {args.version}" or f"commit {args.commit}" not in report:
            raise RuntimeError(f"{name} does not identify candidate {args.commit}")
    deployments = json.loads(Path(args.deployments).read_text())
    aws = NativeAws.from_env(args.run_id)
    print(f"Candidate {args.commit}, region {aws.region}, endpoint {aws.endpoint}, "
          f"fixture s3://{aws.bucket}/{aws.prefix}", flush=True)

    def journey(name):
        return Journey(aws, name, args.cli, args.server,
                       (args.contract_header, args.contract), deployments)

    passed = []
    for case, exercise in CRASH_CASES.items():
        for order in ("before", "after"):
            name = f"{case}-{order}"
            print(f"Running {name}", flush=True)
            with journey(name) as j:
                exercise(j, order == "before")
            passed.append(name)
            print(f"PASS {name}", flush=True)
    passed.extend(iam.run(aws, journey))
    expected = {
        "between-stamps-before", "between-stamps-after", "branch-publication-before",
        "branch-publication-after", "deployment-acceptance-before", "deployment-acceptance-after",
        "iam-boot", "iam-deny-lease-delete", "iam-deny-supersede", "iam-deny-operation-stamp",
    }
    if len(passed) != len(expected) or set(passed) != expected:
        raise AssertionError(f"incomplete native AWS qualification: {passed}")
    print(f"Qualified {args.commit} with {len(passed)} cases on {aws.endpoint}", flush=True)


if __name__ == "__main__":
    main()

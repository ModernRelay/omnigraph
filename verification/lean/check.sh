#!/bin/sh
# Run from any directory. Elan resolves lean-toolchain beside this script.
set -eu
cd "$(dirname "$0")"
if [ "$#" -gt 2 ]; then
    echo "usage: $0 [SEED [COUNT]]" >&2
    exit 2
fi
seed=${1-20261213}
count=${2-500}
pin=$(cat lean-toolchain)
if [ "leanprover/lean4:v$(lean --short-version)" != "$pin" ]; then
    echo "expected $pin (see verification/lean/lean-toolchain)" >&2
    exit 1
fi

out=$(mktemp -d "${TMPDIR:-/tmp}/omnigraph-lean.XXXXXXXX")
trap 'rm -rf "$out"' EXIT
export LEAN_PATH="$out"
echo "Checking policy proofs with $pin"
checker="$(lean --print-prefix)/bin/leanchecker"
for module in Model Decisions Policy Branches Operations Temporal Feed Transitions Invariants; do
    echo "Compiling $module"
    lean -DwarningAsError=true -o "$out/$module.olean" "$module.lean"
    # Lean 4.36 can crash when replaying several modules in one process on
    # Linux (leanprover/lean4#17082). Replay each module in a fresh process.
    "$checker" --verbose "$module"
done
lean -DwarningAsError=true Check.lean

# Lean reports elaboration failures to stdout, which normally holds the table.
emit_table() {
    destination=$1
    shift
    if ! lean -DwarningAsError=true --run "$@" > "$destination"; then
        cat "$destination" >&2
        exit 1
    fi
}

emit_table "$out/lean.txt" DecisionTable.lean
cargo run --locked --quiet -p omnigraph-policy --example decision_table > "$out/rust.txt"
diff -u "$out/lean.txt" "$out/rust.txt"
awk '$4 == "rejected" { refused++ ; next }
     { accepted++ ; decisions += length($4) }
     END { printf "Fixed policies: %d accepted, %d refused, %d decisions.\n",
                  accepted, refused, decisions
           if (!accepted || !refused || !decisions) exit 1 }' "$out/lean.txt"

echo "Generating $count multi-rule policies with seed $seed"
emit_table "$out/generated.tsv" Generate.lean "$seed" "$count"
cargo run --locked --quiet -p omnigraph-policy --example decision_table -- "$out/generated.tsv"

emit_table "$out/transitions.txt" TransitionTable.lean
cargo run --locked --quiet -p omnigraph-policy --example decision_table -- --transitions > "$out/changes.txt"
diff -u "$out/transitions.txt" "$out/changes.txt"
awk 'END { print "Permission and fork changes matched:", NR; if (!NR) exit 1 }' "$out/changes.txt"

emit_table "$out/invariants.txt" InvariantTable.lean
cargo run --locked --quiet -p omnigraph-policy --example decision_table -- --invariants > "$out/violations.txt"
diff -u "$out/invariants.txt" "$out/violations.txt"
awk 'END { print "Deployment invariant checks matched:", NR; if (!NR) exit 1 }' "$out/violations.txt"

# Use the same test build as CI. A renamed or skipped test must not pass.
emit_table "$out/operations.txt" OperationTable.lean
observe() {
    echo "Comparing $2"
    if ! cargo dev-test --quiet --test "$1" "$2" -- --exact --show-output > "$out/server.log"; then
        cat "$out/server.log" >&2
        exit 1
    fi
    if ! grep '^OMNIGRAPH_TRACE ' "$out/server.log" > "$out/trace"; then
        echo "$2 produced no observations" >&2
        cat "$out/server.log" >&2
        exit 1
    fi
    sed 's/^OMNIGRAPH_TRACE //' "$out/trace" >> "$out/server.txt"
}
observe integration auth_policy::lean_operation_table
observe boot_settings lean_policy_changes_over_time
observe integration auth_policy::change_feed_checks_read_on_the_branch_that_wrote_each_commit
diff -u "$out/operations.txt" "$out/server.txt"
awk 'END { print "HTTP observations matched:", NR }' "$out/server.txt"

lean -DwarningAsError=true --run Mutations.lean "$out"

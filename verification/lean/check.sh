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
for module in Model Decisions Policy Branches Operations; do
    lean -DwarningAsError=true -o "$out/$module.olean" "$module.lean"
done
"$(lean --print-prefix)/bin/leanchecker" --verbose Model Policy Branches Operations Decisions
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

# Use the same test build as CI. A renamed or skipped test must not pass.
emit_table "$out/operations.txt" OperationTable.lean
if ! cargo dev-test --quiet --test integration auth_policy::lean_operation_table \
        -- --exact --show-output > "$out/server.log"; then
    cat "$out/server.log" >&2
    exit 1
fi
sed -n 's/^OMNIGRAPH_TRACE //p' "$out/server.log" > "$out/server.txt"
if [ ! -s "$out/server.txt" ]; then
    echo "auth_policy::lean_operation_table produced no observations" >&2
    cat "$out/server.log" >&2
    exit 1
fi
diff -u "$out/operations.txt" "$out/server.txt"
awk 'END { print "HTTP observations matched:", NR }' "$out/server.txt"

lean -DwarningAsError=true --run Mutations.lean "$out"

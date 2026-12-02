#!/usr/bin/env bash
# Run every model configuration in this directory and compare the exit status with the
# `\* expect: N` line in its .cfg (0 = holds, 12 = invariant violated, 13 = liveness violated).
# A `\* run: simulate num=N seed=S depth=D` line selects random simulation (the seed is logged).
# A `\* ci: skip` line leaves the configuration out unless --full is given.
# Needs `everystate` (npm install -g everystate); see README.md.
set -u
cd "$(dirname "$0")"
full=0; [ "${1:-}" = "--full" ] && full=1
fail=0
for cfg in *.cfg; do
  mod=${cfg%%_*}
  expect=$(sed -n 's/^\\\* expect: *\([0-9]*\).*/\1/p' "$cfg" | head -1)
  [ -z "$expect" ] && { echo "SKIP $cfg (no expect line)"; continue; }
  if grep -q '^\\\* ci: skip' "$cfg" && [ $full = 0 ]; then echo "SKIP $cfg (ci: skip)"; continue; fi
  sim=$(sed -n 's/^\\\* run: simulate *//p' "$cfg" | head -1)
  start=$(date +%s)
  if [ -n "$sim" ]; then
    num=$(echo "$sim" | sed -n 's/.*num=\([0-9]*\).*/\1/p'); seed=$(echo "$sim" | sed -n 's/.*seed=\([0-9]*\).*/\1/p'); depth=$(echo "$sim" | sed -n 's/.*depth=\([0-9]*\).*/\1/p')
    out=$(everystate -simulate "num=$num" -seed "$seed" -depth "$depth" -config "$cfg" "$mod.tla" 2>&1); code=$?
  else
    out=$(everystate -workers auto -config "$cfg" "$mod.tla" 2>&1); code=$?
  fi
  secs=$(( $(date +%s) - start ))
  summary=$(echo "$out" | grep -E "distinct states found|Simulation using seed|Error: (Invariant|Action|Temporal)" | head -2 | tr '\n' ' ')
  if [ "$code" = "$expect" ]; then echo "ok   $cfg exit=$code ${secs}s $summary"
  else echo "FAIL $cfg exit=$code expected=$expect"; echo "$out" | tail -25; fail=1; fi
done
exit $fail

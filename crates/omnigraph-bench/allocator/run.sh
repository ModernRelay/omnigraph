#!/usr/bin/env bash
# The allocator measurements: a bulk load, then a read matrix, each for the
# shipped allocator (jemalloc, the default) and the platform allocator.
#
#   crates/omnigraph-bench/allocator/run.sh WORKDIR [N] [DEGREE]
#
# Builds the CLI and the read loop twice (the shipped allocator, then
# `--no-default-features`), keeps both under WORKDIR/bin, generates the graph,
# and writes JSON lines to WORKDIR/results.jsonl. Needs python3 and a release-capable toolchain.
# Compare runs on one machine: the numbers are not portable.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../../.." && pwd)"
work="${1:?usage: run.sh WORKDIR [N] [DEGREE]}"
n="${2:-100000}"
deg="${3:-10}"
mkdir -p "$work"
export OMNIGRAPH_QUERY_MEMORY_BYTES=$((24 << 30))
export OMNIGRAPH_LOAD_SOURCE_MAX_BYTES=$((1 << 30)) OMNIGRAPH_WRITE_MAX_BYTES=$((1 << 30))

build() { # NAME [cargo flags]
  local name="$1"; shift
  cargo build --release -p omnigraph-cli "$@" --manifest-path "$repo/Cargo.toml"
  cargo build --release -p omnigraph-bench --example read_loop "$@" \
    --manifest-path "$repo/Cargo.toml"
  mkdir -p "$work/bin"
  cp "$repo/target/release/omnigraph" "$work/bin/omnigraph-$name"
  cp "$repo/target/release/examples/read_loop" "$work/bin/read_loop-$name"
}
build jemalloc
build system --no-default-features

python3 "$here/gen.py" "$work/data" "$n" "$deg"
results="$work/results.jsonl"
: > "$results"

rss_run() { # LABEL COMMAND... : wall seconds and peak RSS of one process
  python3 - "$@" <<'PY'
import json, resource, subprocess, sys, time
label, cmd = sys.argv[1], sys.argv[2:]
t = time.time(); rc = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode
r = resource.getrusage(resource.RUSAGE_CHILDREN)
print(json.dumps({"label": label, "rc": rc, "wall_s": round(time.time() - t, 2),
                  "peak_rss_mb": r.ru_maxrss // 1024}))
PY
}

for round in 1 2 3; do
  for name in jemalloc system; do
    cli="$work/bin/omnigraph-$name"
    g="$work/load-$name"; rm -rf "$g"
    "$cli" init "$g" --schema "$here/schema.pg" >/dev/null
    rss_run "bulk-load $name" "$cli" load --target "$g" --data "$work/data/all.jsonl" --mode overwrite >> "$results"
  done
done

for name in jemalloc system; do
  cli="$work/bin/omnigraph-$name"
  g="$work/graph-$name"; rm -rf "$g"
  "$cli" init "$g" --schema "$here/schema.pg" >/dev/null
  "$cli" load --target "$g" --data "$work/data/all.jsonl" --mode overwrite >/dev/null
  "$cli" index build --target "$g" >/dev/null
done

for q in point hop1 hop2; do
  name=hop; [ "$q" = point ] && name=point
  for threads in 1 2 4 8 16; do
    reps=$((1500 * threads)); [ "$q" = hop1 ] && reps=$((500 * threads)); [ "$q" = hop2 ] && reps=$((200 * threads))
    for round in 1 2 3; do
      for a in jemalloc system; do
        "$work/bin/read_loop-$a" "$work/graph-$a" "$here/$q.gq" "$name" \
          "$work/data/keys.txt" "$reps" "$threads" >> "$results"
      done
    done
  done
done
echo "wrote $results"

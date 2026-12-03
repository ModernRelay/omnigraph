#!/usr/bin/env bash
# The memory cost of 64 KiB jemalloc pages on a host with 4 KiB pages: the arm64
# Linux setting, measured on x86-64 by building with the prefixed variable.
#
#   crates/omnigraph-bench/allocator/pagesize.sh WORKDIR
#
# Run after run.sh with the same WORKDIR (it reuses the graph and the shipped
# `bin/*-jemalloc` binaries). Builds `bin/*-lg16` with
# X86_64_UNKNOWN_LINUX_GNU_JEMALLOC_SYS_WITH_LG_PAGE=16, then alternates the two.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../../.." && pwd)"
work="${1:?usage: pagesize.sh WORKDIR}"
export OMNIGRAPH_QUERY_MEMORY_BYTES=$((24 << 30))
export OMNIGRAPH_LOAD_SOURCE_MAX_BYTES=$((1 << 30)) OMNIGRAPH_WRITE_MAX_BYTES=$((1 << 30))
export X86_64_UNKNOWN_LINUX_GNU_JEMALLOC_SYS_WITH_LG_PAGE=16
cargo build --release -p omnigraph-cli --manifest-path "$repo/Cargo.toml"
cargo build --release -p omnigraph-bench --example read_loop --manifest-path "$repo/Cargo.toml"
cp "$repo/target/release/omnigraph" "$work/bin/omnigraph-lg16"
cp "$repo/target/release/examples/read_loop" "$work/bin/read_loop-lg16"
unset X86_64_UNKNOWN_LINUX_GNU_JEMALLOC_SYS_WITH_LG_PAGE
"$work/bin/omnigraph-lg16" version | tail -n 1
out="$work/pagesize.jsonl"; : > "$out"
for round in 1 2 3; do
  for v in jemalloc lg16; do
    g="$work/load-$v"; rm -rf "$g"
    "$work/bin/omnigraph-$v" init "$g" --schema "$here/schema.pg" >/dev/null
    python3 - "$v" "$work/bin/omnigraph-$v" load --target "$g" --data "$work/data/all.jsonl" --mode overwrite >> "$out" <<'PY'
import json, resource, subprocess, sys, time
label, cmd = "bulk-load " + sys.argv[1], sys.argv[2:]
t = time.time(); rc = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode
r = resource.getrusage(resource.RUSAGE_CHILDREN)
print(json.dumps({"label": label, "rc": rc, "wall_s": round(time.time() - t, 2), "peak_rss_mb": r.ru_maxrss // 1024}))
PY
  done
done
for q in point hop2; do
  name=hop; [ "$q" = point ] && name=point
  for threads in 1 16; do
    reps=$((1500 * threads)); [ "$q" = hop2 ] && reps=$((200 * threads))
    for round in 1 2 3; do
      for v in jemalloc lg16; do
        "$work/bin/read_loop-$v" "$work/graph-jemalloc" "$here/$q.gq" "$name" "$work/data/keys.txt" "$reps" "$threads" \
          | sed "s/\"allocator\":\"jemalloc page-size [0-9]*\"/\"allocator\":\"jemalloc-$v\"/" >> "$out"
      done
    done
  done
done
python3 - "$out" <<'PY'
import collections, json, statistics, sys
d = collections.defaultdict(list)
for line in open(sys.argv[1]):
    r = json.loads(line)
    key = r["label"] if "label" in r else (r["query"], r["threads"], r["allocator"])
    d[key].append(r)
for key, v in sorted(d.items(), key=str):
    m = lambda k: statistics.median(x[k] for x in v)
    if "label" in v[0]:
        print(f"{key}: wall {m('wall_s'):.2f}s peak RSS {int(m('peak_rss_mb'))} MB")
    else:
        print(f"{key}: {int(m('qps'))} q/s, p99 {int(m('p99_us'))} us, peak RSS {int(m('peak_rss_mb'))} MB")
PY

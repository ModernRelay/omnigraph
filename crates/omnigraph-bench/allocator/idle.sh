#!/usr/bin/env bash
# Resident memory a few seconds after a read burst, for the platform allocator,
# jemalloc without background purging and jemalloc as shipped.
#
#   crates/omnigraph-bench/allocator/idle.sh WORKDIR [LINGER_SECONDS]
#
# Run after run.sh with the same WORKDIR. Prints the JSON lines of
# `read_loop` with a linger: the second line of each pair is the resident set
# after the linger, the first the peak during the burst.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="${1:?usage: idle.sh WORKDIR [LINGER_SECONDS]}"
linger="${2:-10}"
export OMNIGRAPH_QUERY_MEMORY_BYTES=$((24 << 30))
for q in point hop2; do
  name=hop; [ "$q" = point ] && name=point
  reps=24000; [ "$q" = hop2 ] && reps=3200
  echo "# $q, 16 readers, system allocator"
  "$work/bin/read_loop-system" "$work/graph-system" "$here/$q.gq" "$name" "$work/data/keys.txt" "$reps" 16 "$linger"
  echo "# $q, 16 readers, jemalloc, background_thread:false"
  _RJEM_MALLOC_CONF=background_thread:false "$work/bin/read_loop-jemalloc" "$work/graph-jemalloc" "$here/$q.gq" "$name" "$work/data/keys.txt" "$reps" 16 "$linger"
  echo "# $q, 16 readers, jemalloc as shipped"
  "$work/bin/read_loop-jemalloc" "$work/graph-jemalloc" "$here/$q.gq" "$name" "$work/data/keys.txt" "$reps" 16 "$linger"
done

#!/usr/bin/env python3
"""Tabulate run.sh's results.jsonl: medians per cell, jemalloc against the platform allocator.

usage: summary.py results.jsonl
"""
import collections, json, statistics, sys

rows = [json.loads(line) for line in open(sys.argv[1])]
loads = collections.defaultdict(list)
reads = collections.defaultdict(list)
for r in rows:
    if "label" in r:
        loads[r["label"]].append(r)
    else:
        kind = "point" if r["query"] == "point" else ("hop1" if r["n"] // r["threads"] == 500 else "hop2")
        reads[(kind, r["threads"], r["allocator"].split()[0])].append(r)
med = lambda xs: statistics.median(xs)
print("| bulk load | wall s | peak RSS MB |\n|---|---|---|")
for label, v in sorted(loads.items()):
    print(f"| {label} | {med([x['wall_s'] for x in v]):.2f} | {int(med([x['peak_rss_mb'] for x in v]))} |")
print("\n| query | readers | q/s system | q/s jemalloc | ratio | p99 us system | p99 us jemalloc | peak RSS MB system | peak RSS MB jemalloc |\n|---|---|---|---|---|---|---|---|---|")
for kind in ("point", "hop1", "hop2"):
    for t in (1, 2, 4, 8, 16):
        s, j = reads[(kind, t, "system")], reads[(kind, t, "jemalloc")]
        if not s or not j:
            continue
        q = lambda v, k: int(med([x[k] for x in v]))
        print(f"| {kind} | {t} | {q(s,'qps')} | {q(j,'qps')} | {q(j,'qps')/q(s,'qps'):.2f}x | {q(s,'p99_us')} | {q(j,'p99_us')} | {q(s,'peak_rss_mb')} | {q(j,'peak_rss_mb')} |")

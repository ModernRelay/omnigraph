#!/usr/bin/env python3
"""Deterministic social graph for the allocator measurements (seed 42).

usage: gen.py OUTDIR N DEG

Writes OUTDIR/all.jsonl (N Person nodes, about N*DEG Knows edges, the load
format of `omnigraph load`) and OUTDIR/keys.txt (2,000 random keys). A node's
`pid` is its key; an edge's destination is skewed towards low ids, so a few
nodes are hubs.
"""
import json, os, random, sys

out, n, deg = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
os.makedirs(out, exist_ok=True)
rng = random.Random(42)
with open(f"{out}/all.jsonl", "w") as f:
    for pid in range(n):
        node = {"pid": pid, "name": f"p{pid}", "age": rng.randint(18, 80),
                "city": f"c{rng.randrange(100)}", "score": round(rng.random() * 100, 3)}
        f.write(json.dumps({"type": "Person", "data": node}) + "\n")
    edges = set()
    for src in range(n):
        for _ in range(deg):
            dst = int(n * rng.random() ** 2)
            if dst == src:
                dst = (dst + 1) % n
            edges.add((src, dst))
    for src, dst in sorted(edges):
        edge = {"edge": "Knows", "from": str(src), "to": str(dst),
                "data": {"since": rng.randint(2000, 2024)}}
        f.write(json.dumps(edge) + "\n")
with open(f"{out}/keys.txt", "w") as f:
    f.write("\n".join(str(k) for k in rng.sample(range(n), min(2000, n))) + "\n")
print(n, len(edges))

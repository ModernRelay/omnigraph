# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = [
#   "numpy==2.5.5",
#   "pyarrow==26.0.1",
#   "pylance==15.0.0",
# ]
# ///
"""Benchmark Lance IVF_FLAT partition choices on synthetic normalized vectors.

Run `uv run scripts/measure-lance-ivf.py > ann_ivf.csv` from the repository
root. Pass --smoke to check the setup on a small dataset.
The full suite needs about 10 GiB free temporary storage and 6 GiB free RAM.
Measure each build and each query series in its own process. The reported
physical memory is the peak RSS for that whole process. For each query a
fresh Lance session prevents cross-query index reuse. The OS page cache is
uncontrolled. Timers and Lance byte counters start after opening the dataset.
Discard one warm-up vector per series, then compare top-ten row IDs against
a flat scan for the same new vectors. Every dataset and query vector is
generated from seed 485. Lance can initialize k-means randomly, so results
vary. The CSV reports medians across builds of each per-build statistic.
"""

import csv
import json
import math
import os
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

CASES = [
    # Vectors, dimensions, measured non-self queries, topic signal, layouts.
    (131072, 768, 50, 0.35, "one native sqrt 256 sqrt native native sqrt"),
    (131072, 768, 50, 0.07, "one native sqrt 256 sqrt native native sqrt"),
    (131072, 3072, 25, 0.35, "one native sqrt 256"),
    (1048576, 384, 32, 0.35, "one native sqrt"),
]


def summarize(records, base):
    grouped = {}
    last_build = {}
    for record in records:
        if record["mode"] == "build":
            last_build = record
        elif record["mode"] == "query":
            row = {
                "partitions": record["total"],
                "searched_mean": record["searched"],
                "recall_at_10": record["recall"],
                "read_MiB_mean": record["MiB"],
                "ms_p50": record["median_ms"],
                "ms_p95": record["p95_ms"],
                "query_peak_MiB": record["rss_MiB"],
                "build_seconds": last_build.get("build_sec"),
                "build_peak_MiB": last_build.get("rss_MiB"),
            }
            grouped.setdefault(record["layout"], []).append(row)
    for layout, rows in grouped.items():
        yield dict(
            zip(["vectors", "dimensions", "queries", "signal"], base),
            layout=layout,
            runs=len(rows),
            **{
                key: statistics.median(r[key] for r in rows)
                if value is not None
                else None
                for key, value in rows[0].items()
            },
            recall_min=min(r["recall_at_10"] for r in rows),
            recall_max=max(r["recall_at_10"] for r in rows),
        )


def write_csv(rows):
    writer = None
    for row in rows:
        if writer is None:
            writer = csv.DictWriter(
                sys.stdout, fieldnames=row.keys(), lineterminator="\n"
            )
            writer.writeheader()
        writer.writerow(row)
        sys.stdout.flush()


def run(cases):
    for n, dimensions, queries, signal, layouts in cases:
        base = n, dimensions, queries, signal
        with tempfile.TemporaryDirectory(prefix="lance-ivf-") as tmp:

            def measure(action, layout, base=base):
                command = [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--worker",
                    action,
                    layout,
                    *map(str, base),
                ]
                return json.loads(subprocess.check_output(command, cwd=tmp))

            measure("generate", "")
            results = [measure("query", "flat")]
            for layout in layouts.split():
                results.extend([measure("build", layout), measure("query", layout)])
            yield from summarize(results, base)


def worker(action, layout, n, dim, queries, signal):
    os.environ.update(
        LANCE_CPU_THREADS="6",
        LANCE_INCLUDE_VECTOR_CENTROIDS="false",
        RAYON_NUM_THREADS="6",
        VECLIB_MAXIMUM_THREADS="2",
        OPENBLAS_NUM_THREADS="1",
        RUST_LOG="error",
        TOKIO_WORKER_THREADS="4",
    )
    import lance
    import numpy as np
    import pyarrow as pa

    assert lance.__version__ == "15.0.0"
    data = "vectors.lance"
    rng = np.random.default_rng(485)

    def units(count):
        x = rng.standard_normal((count, dim), dtype=np.float32)
        x /= np.linalg.norm(x, axis=1)[:, None]
        return x

    if action == "generate":
        centers = units(1024)

        def generate(count):
            topics = rng.integers(len(centers), size=count)
            x = np.float32(math.sqrt(signal)) * centers[topics] + np.float32(
                math.sqrt(1 - signal)
            ) * units(count)
            x /= np.linalg.norm(x, axis=1)[:, None]
            return x

        def batches():
            for i in range(0, n, 8192):
                x = generate(min(8192, n - i))
                yield pa.record_batch(
                    {"vec": pa.FixedSizeListArray.from_arrays(x.ravel(), dim)}
                )

        schema = pa.schema([("vec", pa.list_(pa.float32(), dim))])
        lance.write_dataset(
            batches(), data, schema=schema, mode="create", data_storage_version="2.2"
        )
        np.save("queries.npy", generate(queries + 1))
        result = {}
    elif action == "build":
        params = {
            "one": 1,
            "native": None,
            "sqrt": min(4096, math.isqrt(n)),
            "256": 256,
        }
        ds = lance.dataset(data)
        start = time.perf_counter()
        ds.create_index(
            "vec",
            index_type="IVF_FLAT",
            num_partitions=params[layout],
            metric="L2",
            replace=True,
        )
        elapsed = time.perf_counter() - start
        size = ds.stats.index_stats("vec_idx")["indices"][0]["num_partitions"]
        result = {"build_sec": round(elapsed, 3), "partitions": size}
    else:
        flat = layout == "flat"
        truth = Path("exact.json")
        gt = [] if flat else json.loads(truth.read_text())
        rows = []
        for i, q in enumerate(np.load("queries.npy")):
            ds = lance.dataset(data, session=lance.Session())
            summary = []
            start_bytes = lance.bytes_read_counter()
            start = time.perf_counter()
            table = ds.scanner(
                columns=["_distance"],
                with_row_id=True,
                nearest={
                    "column": "vec",
                    "q": q,
                    "k": 10,
                    "metric": "L2",
                    "minimum_nprobes": 1,
                    "maximum_nprobes": 20,
                    "use_index": not flat,
                },
                scan_stats_callback=summary.append,
            ).to_table()
            ms = (time.perf_counter() - start) * 1e3
            delta = lance.bytes_read_counter() - start_bytes
            ids = table["_rowid"].to_pylist()
            assert len(set(ids)) == 10 and len(summary) == 1
            if flat:
                gt.append(ids)
            recall = len(set(ids) & set(gt[i])) / 10
            counts = summary[0].all_counts
            assert flat or (
                counts["partitions_ranked"] >= 1
                and 0 < counts["partitions_searched"] <= 20
            )
            if i:
                rows.append(
                    {
                        "recall": recall,
                        "ms": ms,
                        "bytes": delta,
                        "searched": counts.get("partitions_searched", 0),
                        "total": counts.get("partitions_ranked", 0),
                    }
                )
        if flat:
            truth.write_text(json.dumps(gt))

        def values(key):
            return [row[key] for row in rows]

        result = {
            "recall": round(statistics.mean(values("recall")), 4),
            "median_ms": round(statistics.median(values("ms")), 2),
            "p95_ms": round(np.percentile(values("ms"), 95), 2),
            "MiB": round(statistics.mean(values("bytes")) / 2**20, 2),
            "searched": round(statistics.mean(values("searched")), 2),
            "total": statistics.mean(values("total")),
        }

    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    mib = rss / (2**20 if sys.platform == "darwin" else 1024)
    print(json.dumps(dict(mode=action, layout=layout, rss_MiB=round(mib, 1), **result)))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        _, _, action, layout, n, d, q, signal = sys.argv
        worker(action, layout, int(n), int(d), int(q), float(signal))
    elif sys.argv[1:] == ["--smoke"]:
        write_csv(run([(8192, 32, 4, 0.35, "one native sqrt 256")]))
    elif len(sys.argv) == 1:
        write_csv(run(CASES))
    else:
        raise SystemExit("Usage: uv run scripts/measure-lance-ivf.py [--smoke]")

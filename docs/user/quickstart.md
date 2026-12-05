# Quickstart

Build a local graph to answer “Which sources support this claim?” You’ll load
two sources, add a third on a branch, then merge it into `main`.
[Install the CLI](install.md) and run the commands in a new directory.

## 1. Write a schema

Save this schema as `schema.pg`. Each `Supports` edge connects a source to a claim.

```pg
node Source {
  slug: String @key
  title: String
}

node Claim {
  slug: String @key
  statement: String
}

edge Supports: Source -> Claim
```

See the [schema language](schema/index.md) for types, constraints, and edges.

## 2. Initialize the graph

```bash
omnigraph init --schema schema.pg graph.omni
```

`graph.omni` is the directory that holds the graph.

## 3. Load data

Save these five records as `evidence.jsonl`, one per line.

```jsonl
{"type":"Claim","data":{"slug":"lower-latency","statement":"The migration reduced request latency."}}
{"type":"Source","data":{"slug":"load-test","title":"Load test report"}}
{"type":"Source","data":{"slug":"production-metrics","title":"Production metrics"}}
{"edge":"Supports","from":"load-test","to":"lower-latency"}
{"edge":"Supports","from":"production-metrics","to":"lower-latency"}
```

The schema marks `slug` as the key, so each edge can refer to a source and
claim by slug. Load the nodes and edges together into the empty graph.

```bash
omnigraph load --data evidence.jsonl --mode overwrite --target ./graph.omni
```

For finer-grained writes and the node/edge JSONL shapes, see
[mutations and loading](mutations/index.md).

## 4. Query

Save this query as `queries.gq`.

```gq
query sources_for_claim($claim: String) {
  match {
    $source: Source
    $claim_node: Claim { slug: $claim }
    $source supports $claim_node
  }
  return { $source.title as source }
  order { source asc }
}
```

Run it for the claim with slug `lower-latency`.

```bash
omnigraph query sources_for_claim --query queries.gq \
  --params '{"claim":"lower-latency"}' --format table --target ./graph.omni
```

This returns `Load test report` and `Production metrics`.

## 5. Work on a branch

Save the third source and its link to the claim as `benchmark.jsonl`.

```jsonl
{"type":"Source","data":{"slug":"independent-benchmark","title":"Independent benchmark"}}
{"edge":"Supports","from":"independent-benchmark","to":"lower-latency"}
```

Create a branch, append the new source there, and run the same query on that branch.

```bash
omnigraph branch create review/add-benchmark --target ./graph.omni
omnigraph load --data benchmark.jsonl --mode append \
  --branch review/add-benchmark --target ./graph.omni
omnigraph query sources_for_claim --query queries.gq \
  --params '{"claim":"lower-latency"}' \
  --branch review/add-benchmark --target ./graph.omni
```

The branch now returns three sources, including `Independent benchmark`.
The query from step 4 still returns two on `main`. Merge the branch, then
run the query on `main` to see all three.

```bash
omnigraph branch merge review/add-benchmark --into main --target ./graph.omni
omnigraph query sources_for_claim --query queries.gq \
  --params '{"claim":"lower-latency"}' --format table --target ./graph.omni
```

See [branches & commits](branching/index.md) and [merging](branching/merge.md).

## Next steps

- [CLI reference](cli/reference.md) — every command and flag.
- [Schema language](schema/index.md) and [query language](queries/index.md).
- [Operating a cluster](clusters/index.md) and [running the server](operations/server.md)
  for multi-graph, multi-user deployments.

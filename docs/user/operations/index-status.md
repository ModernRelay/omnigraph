# Index status

**Audience:** operators and agents that load data

**Authority:** index coverage at a published graph version

A load can succeed before an index exists. A key lookup then scans the table.
Use `omnigraph index status` to see which indexes exist, how many entities they
cover, and whether a particular search needs a repair.

## Inspect a branch or a commit

```bash
omnigraph index status --target ./graph.omni --branch main
omnigraph index status --target ./graph.omni --snapshot "$GRAPH_COMMIT_ID" --json
```

The command works directly or through a server. The default branch is `main`.
Choose either `--branch` or `--snapshot`. To inspect an import after the branch
has moved, use the full graph commit ID from its receipt. The report identifies
the snapshot and describes the indexes declared by its schema against the table
versions it published. Before acting on a historical report, inspect the
current head of the branch you intend to repair. Maintenance publishes a new
commit on that branch.

The equivalent HTTP read is `GET /graphs/{graph_id}/index-status`, with either
`branch` or `snapshot` as a query parameter. The usual graph read authorization
and snapshot availability rules apply. A successful report exits 0 even when
a repair is needed. Inspection starts no maintenance.

## Read the results

Each row names a logical type, property and index kind. Identity and endpoint
indexes use `@id`, `@src` and `@dst`. Counts exclude deleted entities. An
absent count means the value is unknown. An empty type has nothing to cover,
though an incompatible full-text analyzer can still cause a search to fail.

| State | Effect | Action |
|---|---|---|
| `current` | The index covers the current entities. | None. |
| `missing` | The index has yet to be built. Scalar and vector lookups can scan. Full-text search can scan if the property has a recorded analyzer. | Build an eligible index. A legacy full-text property with no recorded analyzer needs its first build before searches can run. For a vector marked `trainability_unchecked`, inspect the receipt's commit. |
| `lagging` | Some entities may be scanned, coverage may be unknown, or a fully covered vector index may have multiple segments. Read the reason and counts. | For a scalar or vector index with uncovered entities or a split vector index, run index maintenance. A compatible full-text index still searches the uncovered tail. An operator can rebuild it if scanning that tail is costly. For legacy unknown scalar or vector coverage, no repair command is available. |
| `incompatible` | Full-text search refuses this index because its analyzer cannot be verified by this binary. | An operator with direct storage access must run `index rebuild --kind full-text` on the affected branch. |
| `unbuildable` | The declared vector index has no usable vectors to train on. | Populate the vector property, then build. |
| `unsupported` | The declaration names an index Omnigraph cannot build, such as an edge-property or composite index. | Review the schema declaration. |

A row may include a machine-readable `reason`, a `remedy` and a human-readable
`message`. The remedy tokens are `index_build`, `full_text_rebuild`,
`load_vectors`, `schema_change` and `none`. Use [maintenance](maintenance.md)
to choose a command for the target. Use direct `index build` on the affected
branch. On `main`, a server with `optimize` enabled can build missing indexes.
For a full-text rebuild, an operator with direct storage access stops
overlapping writers and runs `index rebuild --kind full-text` on that branch.

## Load receipts and upgrade checks

A published load checks metadata for the types it touched at its own commit.
Its `indexes_not_current` includes actionable conditions and absent vector
indexes whose trainability was not checked. An explicit snapshot inspection
checks for a non-null vector on each nonempty type with an absent vector index. A routine full-text tail appears in the
detailed report and is omitted from the receipt. If the check fails after the
load publishes, the receipt carries `index_check_error`.

`upgrade --check` reports index-state counts and incompatible full-text indexes
for each branch. A branch the candidate binary cannot inspect has
`checked: false` and a reason. Use this report to plan required full-text
rebuilds before upgrading.

Server readiness reports whether the process can accept traffic. The optional
`index_counts` field from earlier builds is deprecated and omitted. Use the
authenticated index-status route for coverage.

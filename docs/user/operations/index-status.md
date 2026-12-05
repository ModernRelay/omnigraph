# Index status

After a load, check which indexes need work on the branch you will query.
A successful load publishes the data even when an index still needs to be
built or refreshed.

```bash
omnigraph index status --target ./graph.omni --branch main --json
```

The command reads one snapshot and exits successfully when it produces a report.
In a script, inspect each index's `state` and `remedy` to decide what to do.

## The states

| State | What it means | Next step |
|---|---|---|
| `current` | The index covers every entity, or the type is empty and the declaration is supported and compatible. | None. |
| `missing` | Omnigraph can build the index. Until then, a lookup scans the data. | Run `index build` on the branch. For a running cluster's `main`, submit `optimize`. |
| `lagging` | Coverage is incomplete or unknown, or a vector index has multiple segments. Reads can scan uncovered rows. | For B-tree and vector indexes, run `index build` (or served `optimize` on `main`). For full text, run `index rebuild --kind full-text`. See the exception for unknown coverage below. |
| `incompatible` | A full-text index's analyzer differs from the one this binary uses. Full-text search on that property fails, even on an empty type. | Run `index rebuild --kind full-text` on the branch. |
| `unbuildable` | The vector property has no usable vectors to train an index. | Load or generate vectors, then run `index build`. |
| `unsupported` | The schema declares an index Omnigraph cannot build, such as a multi-property `@index`, an edge-property index, or an index on a list. | Review the declaration. Retrying a build has no effect. |

When `reason` is `coverage_unknown`, an ordinary build skips the index.
A full-text rebuild can restore coverage information. B-tree and vector
indexes with unknown coverage currently have no repair command.

A `String` key has a full-text index. After the first build, appending rows
can leave it `lagging`. Searches still include uncovered rows. Rebuild
when the extra scan matters for your workload.

Rows use schema property names, including `@id`, `@src` and `@dst`.
A composite `@key` has no separate composite index entry. When available,
`entities_indexed` and `entities_unindexed` give the row counts.
Use `message` for display and `remedy` for automation. A current index omits
`reason`, `remedy` and `message`. Other entries report a remedy of
`index_build`, `full_text_rebuild`, `load_vectors`, `schema_change` or `none`.
Additional `reason` values may appear in future releases.

## Where it is reported

- **CLI and HTTP.** `omnigraph index status` works directly or through a server.
  `GET /graphs/{graph_id}/index-status?branch=<branch>` returns the same report
  and requires `read` on that branch.
- **After a load.** The receipt's `indexes_not_current` lists the touched types'
  indexes that need attention at the published commit. It excludes `current` and
  `unsupported`. This check uses metadata, so it can report a missing vector
  index as `missing` where an explicit status check finds `unbuildable`.
  If the check fails, the data is already committed. The receipt reports
  `index_check_error` and omits the list. Run `index status` to inspect it.
- **Server monitoring.** `GET /readyz` reports `index_counts` summed over
  the ready graphs' `main` branches. The public endpoint exposes counts only.
  For alerts about index work, exclude `current` and `unsupported`. An absent
  count means coverage is unknown. Refresh attempts are at least a minute
  apart, time out after 30 seconds, and omit the figure if any graph could
  not be read. Counts older than three minutes are omitted.
- **Before an upgrade.** `omnigraph upgrade --check` reports counts and
  incompatible indexes for each branch, starting with `main`. A graph this
  binary cannot open reports `checked: false`. If a branch is unreadable,
  its entry identifies the failure.

## What it does not do

Status reports the last published state. Run [index maintenance](maintenance.md#build-indexes)
or submit a [recorded optimize operation](recorded-operations.md) to change it.
Each build publishes atomically, so readers see the result when it commits.

# Load: check, skip and the report

Use `omnigraph load --check` to validate a JSONL file before importing it.
For an append or merge, you can skip a limited number of bad records and see
which lines to fix.

## Check a load without writing

```bash
omnigraph load --mode merge --check --data people.jsonl --target ./graph.omni
```

The check parses the records, resolves keys and edge endpoints against the
target branch, and checks the batch against the schema, including uniqueness
and cardinality. HTTP accepts `check=true` on both load routes. The MCP
`load` tool accepts `check`.

A successful check reports `status: checked`, the counts it would load, and
`commit: null`. It stages no data, creates no branch, and reports no index
coverage. If the target branch does not exist, it checks against the branch
it would fork from. A later load can still fail during a write or if another
commit changes the graph.

Use the same permissions as for the load. When you run an overwrite against a
non-local target, the CLI prompts for confirmation. In a script, pass `--yes`.
A direct CLI check opens the graph for writing and can finish recovery from an
earlier interrupted write.

## Set bad records aside, bounded

By default a faulty record rejects the batch. To load the valid records on
append or merge, pass `--on-error skip` to the CLI or `on_error=skip` to
`POST /graphs/{id}/load/ndjson`. The report gives the 1-based line number
and reason for each rejection, in source order. Eligible faults include:

- invalid JSON or an invalid record envelope;
- an unknown type, edge or property;
- a missing required property or key;
- an invalid value, including a type mismatch or a failed range, check or enum constraint;
- an edge to a rejected node identified by its ID or key. The edge counts
  toward the limit even if an older node with that ID already exists. A node
  that could not be parsed has no ID to match against.

`--max-rejected N` defaults to 100. If the batch stays within that limit,
Omnigraph publishes the accepted records in one commit. If the batch exceeds
the limit, the load fails with the first fault and publishes no records.
If all records are rejected within the limit, the command succeeds with
`status: nothing_published` and `commit: null`. A branch created for the load
still exists. Scripts should check `status` to determine whether data landed.

Duplicate keys or unique values, missing endpoints and cardinality violations
across the batch still fail the load. Resource limits and storage errors also
fail the load. Overwrite requires valid input for the entire replacement.
The JSON HTTP route and the MCP `load` tool accept both normal loads and checks.
To skip bad records, use the CLI or the NDJSON HTTP route.

## The load report

Read these fields in CLI JSON output, in either HTTP load response, or in the
MCP `load` result.

| Field | Meaning |
|---|---|
| `uri` | the graph, echoed by `POST /load` only |
| `branch`, `base_branch`, `branch_created`, `mode` | where the load went |
| `nodes`, `edges`, `total_entities` | entities loaded per type (what would load, for a check) |
| `status` | `published`, `checked` (nothing written) or `nothing_published` (every record rejected, no commit) |
| `commit` | the one commit, or `null` unless `status` is `published` |
| `rejected_count`, `rejected` | records set aside (`line`, `reason`); the count is exact, the list holds the first 1000 |
| `indexes_not_current` | the touched types' indexes that are not current ([index status](../operations/index-status.md)) |
| `index_check_error` | index status could not be checked after publication. The load succeeded. Use `index status` before deciding whether indexes need work |
| `timings` | `parse_ms`, `validate_ms`, `commit_ms`, `total_ms` |

CSV statements have a separate [change report](../queries/explain-load.md).

## Limits and refusals

A limit error names the setting, the demand at the point of failure, and a
suggested value. Check the [settings table](../queries/settings.md) for the
current default and the server ceiling.

| Setting | When to adjust it |
|---|---|
| `load_source_max_bytes` | The source file exceeds the allowed size. |
| `query_memory_bytes` | A `load csv` statement exceeds its memory budget during parsing, validation or staging. |
| `write_max_bytes` | The data retained or staged for a write exceeds its byte allowance. |

The reported demand is a lower bound. A later step can need more memory
even if you use the suggested value. To inspect more rejected records before
publishing, rerun `load --check --on-error skip --max-rejected N` with a
larger limit.

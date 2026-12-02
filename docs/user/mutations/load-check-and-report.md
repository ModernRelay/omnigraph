# Load: check, skip and the report

**Audience:** people and agents that load data in bulk
**Authority:** what `load --check`, `--on-error skip` and the load report promise

A bulk load ends in one commit or none. Three tools make that usable on a
real source file: a dry run, a bounded way to set aside bad records, and one
report every door answers in the same shape.

## Check a load without writing

```bash
omnigraph load --mode merge --check --data people.jsonl --target ./graph.omni
omnigraph load --mode merge --check --json --data people.jsonl --target http://localhost:8080 --graph knowledge
curl -X POST "$SERVER/graphs/knowledge/load/ndjson?mode=merge&check=true" --data-binary @people.jsonl ...
```

`--check` (`check=true` on the HTTP routes, `check` in the MCP `load` tool)
runs every step a load would run before it stages a file: it parses the
source, types each record, resolves every key and edge endpoint against the
branch, and judges the whole set against the schema (`@key`, `@unique`, enums,
cardinality, endpoints). It then stops. Nothing is staged and no commit is
made, so the branch head does not move; a missing target branch is not
created (the check reads the branch it would fork from). The report says
`check: true`, has `commit: null`, and its counts are what the load would load.
A check refuses with exactly the error the load would refuse with, so a
passing check is the evidence to run the load. It does not hold the source
against a later write: a commit that lands between the check and the load can
still make the load refuse.

A check needs the same permission as the load. It does not confirm an
`overwrite`, which it cannot make.

## Set bad records aside, bounded

By default a load is all-or-nothing: the first faulty record refuses the whole
load. `--on-error skip` (`on_error=skip` on `POST /load/ndjson`) changes that
for **record-level faults only**:

- a line that is not valid JSON, or not one record of the strict envelope;
- a record that names an unknown type or edge;
- a record whose values the type refuses (a string for an `I32`, a value out of
  range, an unknown property).

Each such record is rejected and listed by its 1-based source line, with the
reason. The accepted records load as **one atomic commit**, so publication
keeps its guarantee: the graph moves from its old state to a state that
contains exactly the accepted records, never part of them. `--max-rejected N`
(default 100) bounds the set-aside; a load that finds more than `N` rejects
nothing at all and refuses, naming the first fault.

A fault of the set as a whole is not a record fault and is never skipped: a
duplicate `@key` or `@unique` value, an edge whose endpoint exists nowhere, a
cardinality violation. Skipping it would silently change what the graph means,
so the load still refuses entirely, as it does without `skip`.

`skip` is refused with `--mode overwrite`. Overwrite makes each type exactly the
batch's rows, so a rejected record would delete the stored entity it was meant
to replace. It is offered at the strict NDJSON door (`omnigraph load`,
`POST /load/ndjson`); the ordinary JSON door (`POST /load`, the MCP `load`
tool) reads one stream of values it cannot resynchronize after a fault, and
offers `check` only. Typing each record alone costs more than typing a batch,
so `skip` is slower than a load that finds no fault.

## The load report

Every JSONL door (the CLI with `--json`, `POST /load`, `POST /load/ndjson`, the
MCP `load` tool) answers one report:

| Field | Meaning |
|---|---|
| `branch`, `base_branch`, `branch_created`, `mode` | where the load went |
| `nodes`, `edges`, `total_entities` | entities loaded per type (what would load, for a check) |
| `commit` | the one commit, or `null` for a check |
| `check` | `true` when nothing was written |
| `rejected_count`, `rejected` | records set aside (`line`, `reason`); the count is exact, the list holds the first 1000 |
| `indexes_not_current` | the touched types' indexes that are not current ([index status](../operations/index-status.md)) |
| `timings` | `parse_ms`, `validate_ms`, `commit_ms`, `total_ms` |

The human CLI output prints the same facts. A `load csv` statement answers
its own change report with the plan's measured operators.

## Defaults that admit a first load

A `load csv` tracks its memory against an allowance, reads its source in
pieces, and stages it in batches of up to 8,192 rows. Three settings bound that,
and their fixed defaults (150 MiB, 32 MiB, 32 MiB) refused an ordinary first
load: a 100,000-node CSV of 27 MB tracks about 222 MB (the process peaked near
500 MiB resident), more than `query_memory_bytes` allows. When you have not set
them, a load now derives its bounds from the memory the process can use (the
container limit or what the host reports available): an eighth of it, between
150 MiB and 4 GiB, is the load allowance; the `load csv` source bound is a
tenth of that, and the overwrite batch bound a sixteenth. A value you set (the
environment, `--set`, a request) is used as given, even below the default. A
platform that does not report its memory keeps the fixed defaults.

When a limit still refuses, the message names the setting and the value that
would admit the request, for example:

```text
resource limit exceeded for query_memory_bytes: actual 221716773, limit 157286400;
the limit is the `query_memory_bytes` setting: set it to at least 332575159 with
OMNIGRAPH_QUERY_MEMORY_BYTES or `--set query_memory_bytes=332575159`
(a served request only up to its server's ceiling)
```

The memory value includes half again as headroom: a load's allowance is shared
out across its parse partitions, so the figure a refusal measures is a floor. A
load that still refuses names the next value.

See the [settings table](../queries/settings.md) for each setting.

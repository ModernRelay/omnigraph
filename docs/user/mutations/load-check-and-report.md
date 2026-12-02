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
`status: checked`, has `commit: null`, and its counts are what the load would
load. A check refuses with the error the load would refuse with for everything
it runs, so a passing check is the evidence to run the load. It does not run
staging or publication, so their errors (a full disk, a lost race) are not
reproduced, and it does not hold the source against a later write: a commit
that lands between the check and the load can still make the load refuse. A
check reports no index state (`indexes_not_current` is absent): it builds
nothing and reads the indexes of no commit.

A check needs the same permission as the load. It does not confirm an
`overwrite`, which it cannot make. Writing nothing is a promise about the graph:
a direct CLI check still opens the graph for writing, which can run a crash
recovery that an earlier interrupted write left pending.

## Set bad records aside, bounded

By default a load is all-or-nothing: the first faulty record refuses the whole
load. `--on-error skip` (`on_error=skip` on `POST /load/ndjson`) changes that
for the **faults one record carries**, whichever step of the load notices them:

- a line that is not valid JSON, or not one record of the strict envelope;
- a record that names an unknown type or edge, or an unknown property;
- a record that lacks a required property or its `@key`;
- a record whose values its type refuses (a string for an `I32`), or that breaks
  a constraint on its own values: `@range`, `@check` or an enum;
- an edge whose endpoint node was rejected. It is rejected with the reason
  `endpoint rejected at line N` and counts against the bound, because the
  rejected node is the cause. Only a rejected record that named its id (an `id`,
  or its `@key` values) can be matched; an edge to a record that did not parse
  is left to the set-wide check below. An edge to a rejected node is rejected
  even when an older node of that id is stored: the load asked to replace that
  node and did not.

Each such record is rejected and listed by its 1-based source line, in line
order, with the reason. The accepted records load as **one atomic commit**, so
publication keeps its guarantee: the graph moves from its old state to a state
that contains exactly the accepted records, never part of them. `--max-rejected
N` (default 100) bounds the set-aside; a load that finds more than `N` rejects
nothing at all and refuses, naming the first fault. A load that rejects **every**
record makes no commit: the report says `status: nothing_published`, `commit` is
`null`, and the head does not move (a script must read the `status`, not the exit
code alone, to know data loaded). If the load forked its branch first, the branch
exists; that step is separate from the load (`D14`).

A fault of the set as a whole is not a record fault and is never skipped: a
duplicate `@key` or `@unique` value, an edge whose endpoint exists nowhere, a
cardinality violation. An error that is not about a record's content (a limit, a
storage fault, an engine fault) is never skipped either. Skipping them would
silently change what the graph means or hide a fault of the engine, so the load
still refuses entirely, as it does without `skip`.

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
| `uri` | the graph, echoed by `POST /load` only |
| `branch`, `base_branch`, `branch_created`, `mode` | where the load went |
| `nodes`, `edges`, `total_entities` | entities loaded per type (what would load, for a check) |
| `status` | `published`, `checked` (nothing written) or `nothing_published` (every record rejected, no commit) |
| `commit` | the one commit, or `null` unless `status` is `published` |
| `rejected_count`, `rejected` | records set aside (`line`, `reason`); the count is exact, the list holds the first 1000 |
| `indexes_not_current` | the touched types' indexes that are not current ([index status](../operations/index-status.md)) |
| `timings` | `parse_ms`, `validate_ms`, `commit_ms`, `total_ms` |

One type answers every door, so the fields cannot differ between them. The
human CLI output prints the same facts. A `load csv` statement answers its own
change report with the plan's measured operators.

## Defaults that admit a first load

A load tracks its memory against its own allowance, `load_memory_bytes`. A
`load csv` reads its source in pieces and stages it in batches of up to 8,192
entities, bounded by `load_source_max_bytes` and `write_max_bytes`. The fixed
defaults (150 MiB, 32 MiB, 32 MiB) refused an ordinary first load: a
100,000-node CSV of 27 MB tracks about 222 MB (the process peaked near 500 MiB
resident).

When you have not set `load_memory_bytes`, the process works it out **once, when
it starts**, from the memory it can use: what the host reports available,
bounded by the headroom (limit minus usage) of the process's own cgroup and of
each cgroup above it, in cgroup version 1 or 2. It takes an eighth of that,
between 150 MiB and 4 GiB. The value is the setting's value, so `show
load_memory_bytes` reports it with the source `derived`, a server's ceiling for
requests is that value, and every load reads the same number. A value you set
(the environment, `--set`, a request) is used as given, even below the default.
A platform that reports no memory keeps the 150 MiB default, and `show` says
`default`; set `load_memory_bytes` there if a load is refused.

For `load csv`, when you have set neither, `load_source_max_bytes` is raised to
a tenth of the allowance and `write_max_bytes` for a `load csv` overwrite's
staged batches to a sixteenth of it. The allowance is per load: a server's
workload admission reserves a load's source length plus `load_source_max_bytes`,
not its allowance, so several large loads at once can together hold more than
one allowance (`D16`). `query_memory_bytes` is the pool of one read and is
unchanged.

When a limit still refuses, the message names the setting and a value that
would admit the request, for example:

```text
resource limit exceeded for load_memory_bytes: actual 221716773, limit 157286400;
the limit is the `load_memory_bytes` setting: the figure above is a floor, set it
to at least 332575159 with OMNIGRAPH_LOAD_MEMORY_BYTES or
`--set load_memory_bytes=332575159` (a served request only up to its server's
ceiling)
```

The figure a refusal reports is the demand when it refused, a floor: a load's
allowance is shared out across its parse partitions, and a running total stops at
the refusing step. For a memory limit the value to set adds half again as
headroom; a load that still refuses names the next value. A `max_rejected`
refusal cannot know how many records would be rejected in all: it names the
bound and the first fault, and `load --check --on-error skip --max-rejected N`
with a larger `N` lists them.

See the [settings table](../queries/settings.md) for each setting.

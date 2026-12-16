# Load: check, skip and the report

**Audience:** people and agents that load data in bulk
**Authority:** what `load --check`, `--on-error skip` and the load report promise

A bulk load ends in one commit or none. Three tools make that usable on a
real source file: a dry run, a bounded way to set aside bad records, and one
report every door answers in the same shape.

## Check a load without writing

> **Upgrade every server first, then the CLI, before remote checks.** The
> 0.18.0 and 0.18.1 CLIs send a flag to a write route. Servers before 0.18.0 can
> ignore the flag and **publish the batch**. HTTP contract `0.14` and a
> successful `GET /healthz` cannot prevent this. A different backend can
> receive the load.

Use `--check` with the same mode and input as the intended load. The second
example uses a [registered server target](../cli/targets.md) named `standalone`.

```bash
omnigraph load --mode upsert --check --data people.jsonl --target ./graph.omni
omnigraph load --mode upsert --check --json --data people.jsonl --target standalone --graph knowledge
```

For remote checks the updated CLI sends raw NDJSON to
`POST /graphs/{graph_id}/load/ndjson/check`. For a JSON body with the NDJSON
in its `data` field, use `POST /graphs/{graph_id}/load/check`. Both routes
only validate. Omit `check` here. Even `false` cannot enable writes, and
the server refuses a malformed boolean. Servers through 0.18.1 lack these
routes and refuse the request. The CLI never falls back to a write route.

```bash
curl -fsS "$SERVER/graphs/knowledge/load/ndjson/check?mode=upsert" \
  -H 'Omnigraph-Http-Api: 0.15' \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @people.jsonl
```

For compatibility with older clients, servers since 0.18.0 still honor
`check=true` in the query string of `POST /load/ndjson` and `"check": true`
in the JSON body of `POST /load`. Never retry a check on either write route.

In the MCP `load` tool, pass `check: true`.

A check parses the source, types each record, resolves every key and edge
endpoint against the branch, and judges the whole set against the schema
(`@key`, `@unique`, enums, cardinality, endpoints). Nothing is staged and no commit is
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

With a policy installed, a check needs `change` on the target branch. If
`--from` names the base for a missing target, the check also needs
[`branch_create` from that base to the target](../operations/policy.md#restrict-branch-creation-and-merge)
before reading the base, even in the direct CLI. An existing target needs
only `change`. A check does not confirm an `overwrite`, which it cannot make.
Writing nothing is a promise about the graph:
a direct CLI check still opens the graph for writing, which can run a crash
recovery that an earlier interrupted write left pending.

## Set bad records aside, bounded

By default a load is all-or-nothing: the first faulty record refuses the whole
load. `--on-error skip` (`on_error=skip` on `POST /load/ndjson` or
`POST /load/ndjson/check`) changes that for the **faults one record carries**,
whichever step of the load notices them:

- a line that is not valid JSON, or not one record of the strict envelope;
- a record that names an unknown type or edge, or an unknown property;
- a record that lacks a required property or its `@key`. Under `upsert` a
  record may omit a property its stored entity keeps, so the check needs the
  stored row: a new key that omits a required property refuses the load
  instead, since typing one record alone reads no stored row;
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
to replace. Only `omnigraph load` and the strict NDJSON routes support
`skip`. The JSON routes and the MCP `load` tool can check a batch but cannot
resume parsing after a fault. Typing each record alone costs more than typing a batch,
so `skip` is slower than a load that finds no fault.

## The load report

The CLI with `--json`, the HTTP load and check routes, and the MCP `load`
tool return the same report.

| Field | Meaning |
|---|---|
| `uri` | the graph URI for the JSON routes (`/load` and `/load/check`) and the MCP `load` tool |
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

## Limits and refusals

A load is bounded by `query_memory_bytes` (the memory a load statement tracks),
`load_source_max_bytes` (the largest source) and `write_max_bytes` (each staged
input); the [settings table](../queries/settings.md) gives each default. A
100,000-node CSV of 27 MB tracks about 222 MB, more than the 150 MiB default of
`query_memory_bytes`, so an ordinary first `load csv` needs the setting raised.
**The out-of-the-box limits are not changed here: they change with the planned
redesign of resource control** (a memory ledger and one naming scheme for these
settings), so do not rely on today's defaults or setting names staying as they
are.

When a limit refuses, the message names the setting, its environment variable,
its `--set` spelling and a value that would admit the request, all read from the
settings table:

```text
resource limit exceeded for query_memory_bytes: actual 221716773, limit 157286400;
the limit is the `query_memory_bytes` setting (default 150 MiB): the figure above is a
floor, set it to at least 332575159 with OMNIGRAPH_QUERY_MEMORY_BYTES or
`--set query_memory_bytes=332575159` (a served request only up to its server's
ceiling)
```

The figure a refusal reports is the demand when it refused, a floor: a load's
allowance is shared out across its parse partitions, and a running total stops at
the refusing step. For the memory pool the value to set adds half again as
headroom; a load that still refuses names the next value. A `max_rejected`
refusal cannot know how many records would be rejected in all: it names the
bound and the first fault, and `load --check --on-error skip --max-rejected N`
with a larger `N` lists them.

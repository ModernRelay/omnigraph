# Upgrading Omnigraph

**Clusters with a v1–v4 ledger need a fresh root for 0.18.0.** Stop writers, verify a backup, and export the schema and each branch you need with the old binary.
Load into a separate 0.18 cluster and verify before switching clients. Each imported branch starts fresh history. [Cluster cutover](#cluster-cutover) · [All 0.18.0 upgrade steps](../../releases/v0.18.0-overview.md#breaking-changes-and-how-to-upgrade)

**Existing graphs.** Normal open accepts formats v14–v20. A v14 or v15 branch moves to v16 on its first publish.
Only the offline [storage upgrade](#storage-upgrade) stamps an existing standalone graph v17, v18 or v19.
The offline command also converts standalone v8, v9 (release 0.11.x) and v13 graphs in place. For other unsupported formats and all cluster graphs below v14,
[export and rebuild](#rebuild) using the binary that wrote the graph.

**Named branches.** Lance 15 needs a native branch reference. Use the original binary to [export](#rebuild) any branch 0.17.x created or adopted without one.
If a retired branch tree survives only in an archive, the offline upgrade refuses before writing. Run cleanup with the original binary and check again,
or export the data if a branch, merge base or tag still needs the tree.

**English full-text search.** No query reads a full-text index, so an older one changes no rows; rebuild on each branch that needs a new index. [Full-text index upgrade](#full-text-index-upgrade)

- For 0.17.1, upgrade the CLI and server together and check the [S3 root](#s3-roots-that-name-two-keys). Replace 0.17.0’s `graphs list --catalog` with `graphs list`. An admitted identity can use [`graphs list --discovery`](../cli/managed-data.md#discover-graphs) for names only.
- From 0.16.x, also check your graph format and MCP integrations against the [0.17.0 upgrade actions](../../releases/v0.17.0.md#upgrade-actions).
- From 0.15.0, also check access policies and maintenance scripts against the [0.16.0 upgrade actions](../../releases/v0.16.0-overview.md#upgrade-actions).
- From 0.13, start with the [0.13 → 0.14 checklist](upgrade-0.14.md) for fleet, CLI configuration, HTTP/MCP, and client compatibility changes.

## Query language

Omnigraph 0.19.0 removes query forms that earlier releases accepted, with no deprecation release: a stored query or `.gq` file that uses one fails to compile, and [Upgrading queries](../queries/upgrading-queries.md) maps each removed form to its current form. Validate stored queries with the new binary first (`omnigraph queries validate`), rewrite the failing ones from their printed fixes (`omnigraph lint --fix` applies them), and apply the rewritten registry in the same step as the binary switch, since an older server cannot load the new syntax ([procedure](../queries/upgrading-queries.md#stored-queries-at-upgrade)). Each declaration of a stored file is available on its own: one that fails is unavailable with its own diagnostic, one that calls it is unavailable naming it, and the rest of the file serves. `omnigraph version` and `/healthz` report the GQ language version (`gq_language`, `3.0`); a binary that reports none is a release before 0.19.0.

A schema apply that stores a [one-way construct](../queries/upgrading-queries.md#schemas), which `schema plan` and `cluster plan` name first with the first release that reads it, makes every binary before that release refuse the whole graph until a later apply stores none of those constructs, where the schema allows the change, or the backup is restored. After `index rebuild --kind full-text` it refuses full-text reads, and its own `index rebuild --kind full-text` restores them; `index build` and `optimize` never recommend it.

## Storage upgrade

`omnigraph upgrade` converts a standalone v8, v9 or v13 graph to v19 in place, and stamps a v14 to v18 graph to v19 in place by the route `stamp-v14-to-v19`: one metadata-only commit per live branch still below v19, main first (no pending marker, nothing under `__history/legacy/`, no table row rewritten); stop every reader and writer and take the backup as for any upgrade, and a run that stops part-way is finished by running it again. From v18 a branch exists as an entry of `main`'s catalog, which `main`'s commit records for every branch the graph holds, with one retired row for each retired ref (a deleted branch whose commits are kept, or a 0.11.x schema-apply lock that a finished apply or the upgrade retired), so `work.rows_written` counts both and can be larger than the branch count, and Lance retains the original ref files to open the same physical branch trees; see [branching](../branching/index.md).
Branches, commit ids, commit history and table data are kept; no table row is
rewritten. Only main builds from 2026-10-01 to 2026-10-04 wrote v13.

Graphs at v14 or v15 already open in 0.14; an offline stamp is not a prerequisite for
ordinary reads and writes. The first ordinary 0.14 publication stamps that branch v16,
including in a cluster. Opening the graph or running a no-op does not advance the stamp.
`as commit`, `commit publish` and `commit drop` refuse a branch still at v14; `as
unattached branch` refuses a branch still at v14 or v15. A standalone graph can use the
offline command before using those features. Cluster graphs must first have an ordinary
0.14 publication on the affected branch; `upgrade` cannot stamp cluster graphs.

A v16 graph, written by 0.14.x or 0.15.0, and a v17 graph, written by 0.16.0, open as they are and their branches stay at their format: no publication stamps a branch v17, v18 or v19. Only `omnigraph upgrade` does, with every process on the graph stopped. A binary that serves up to v18 then refuses the graph, so upgrade every binary first. A graph this binary creates is born at v20 and can publish durable cleanup releases; the in-place upgrade stops at v19, so to use the release protocol with existing data, export it to a fresh graph. Cluster serving requires a main branch at v19 or later. A cluster graph created by an earlier binary stays at its format, since `upgrade` cannot stamp cluster graphs.

The explicit `omnigraph upgrade` command is offline, and it cannot verify that itself:

1. Stop every server, embedded reader or writer and maintenance process that
   has the graph open, and keep them stopped until the upgrade reports
   `completed`. An old process opened earlier can still write to a branch; the
   upgrade then stops and the root is restored from the backup.
2. Take and verify a backup of the whole graph root. There is no reverse
   conversion: rollback is restoring that backup with the old binary.
3. Check, then convert, then verify with the new binary:

```bash
omnigraph upgrade --target ./graph.omni --check --json
omnigraph upgrade --target ./graph.omni --json
omnigraph commit list --target ./graph.omni --json
```

`--check` writes nothing. For a v8, v9 or v13 conversion, a run without `--check`
first marks the graph as pending, which every normal open refuses. It writes the
pre-upgrade commits under `__history/legacy/`, converts each live branch, validates
the result and only then removes the marker. Resume an interrupted conversion by
running the same command with the same executable. Never delete the marker or
anything under `__history/`.

| `outcome` | Meaning | Exit |
|---|---|---|
| `check_passed` | v8, v9, v13 or v14 to v18 graph, every check passed, nothing written | 0 |
| `already_current` | fresh v20 graph, or v19 graph with every live branch stamped v19 | 0 |
| `completed` | converted, validated and served as v19, or every live branch stamped v19 | 0 |
| `check_failed` | a finding below; nothing was written | 1 |
| `recovery_required` | the graph is pending or holds leftover recovery files; follow `recovery.action` | 1 |

The report's `work` object counts what the run read and writes: `live_refs`,
`retired_refs` (deleted branches whose commits are kept, and 0.11.x schema-apply
locks that a finished apply or the upgrade retired), `orphan_writers`,
`legacy_commits`, `bookkeeping_versions`, `absent_parents`, `data_files`,
`id_shards`, `writer_shards`, `schema_contents`, `census_reads`, `census_cells`,
`legacy_bytes` and `table_opens` (the tables of a v8 or v9 graph opened to compare
their columns with the root schema objects). A resumed run that finds the legacy
objects complete reads no history again and reports `retired_refs`,
`orphan_writers`, `bookkeeping_versions`, `schema_contents`, `census_reads`,
`census_cells`, `legacy_bytes` and `table_opens` as zero.

| Finding | Names | What to do |
|---|---|---|
| `unsupported_target` | the target | In-place conversion accepts 19. A fresh v20 graph accepts only its current format |
| `newer_than_binary` | the format | upgrade the binary |
| `unsupported_source` | the format, layout, over-budget branch, or the unreadable, over-bound or table-mismatched root schema objects of a v8 or v9 graph | [rebuild](#rebuild) with the build that wrote the graph. For a retired branch, instead of rebuilding run `cleanup --keep <N> --confirm` with that build, then `upgrade --check` again; rebuild only when the retired branch stays. For root schema objects, restore the whole root from one backup, objects and tables together, then check again; the objects alone, from an older backup, no longer match the tables and are refused. An unreadable contract refuses the 0.11.x open too, so export with 0.11.x is no way out of it |
| `source_recovery_required` | leftover recovery files, or a `.staging` root schema object of a v8 or v9 graph, each with or without a live `__schema_apply_lock__` branch | stop every writer, then open the graph read-write with 0.11.x: `omnigraph snapshot <graph>` is such an open (`upgrade --check` is not). The open removes the recovery files and finishes or rolls back a schema apply that changed the table set; a property-only `.staging` it refuses and names the manual choice between the live and the staging schema. The lock stays live after the open; the upgrade handles it (next row). Then check again |
| `schema_apply_lock_retired` | a live `__schema_apply_lock__` branch on a root with no `.staging` object and no recovery files: the lock of a v8 or v9 schema apply killed before it released it | nothing: the upgrade handles it, and the converted graph does not hold it as a live branch; `--check` reports it, the run handles it |
| `history_objects_present` | object keys | restore the whole root, `__history/` included, from the backup of the earlier attempt |
| `legacy_lineage_incomplete`, `legacy_lineage_corrupt` | up to 20 commit ids or branches | rebuild |
| `legacy_record_over_bound`, `legacy_census_over_bound`, `legacy_directory_over_bound` | the measured value and its limit | rebuild |
| `legacy_uncommitted_change`, `legacy_head_record_mismatch` | the branch, version and field | report it; rebuild meanwhile |
| `preflight_failed` | the error | fix the cause and check again; nothing was written. Above the live-branch limit: rebuild |
| `pending_upgrade`, `upgrade_interrupted` | the attempt | rerun without `--check` with the same executable |
| `unknown_upgrade_ownership`, `fence_publication_attempted` | the marker state | keep the root, run `--check`, finish with the executable that started the attempt |
| `legacy_plan_changed`, `legacy_objects_differ` | digests | finish with the executable that marked the graph; restore the backup if an object under `__history/legacy/`, or the schema archive under `__history/schemas/` that a fenced v8 or v9 rerun reads instead of the root schema objects, was changed |

Limits, checked before anything is written: 1,024 live branches including
main and 1,024 retired branches; 1,000,000 catalog rows or 64 MiB per branch
head, live or retired, and 64 MiB per root schema object of a v8 or v9 graph;
256 KiB of commit fields and 16 MiB per commit record; a history-read budget
that refuses a single v13 branch line above about 75,000 commits; and a
history-memory budget of 1 GiB that admits about 3.8 million table entries,
counted for each branch as its commits plus its head, times the tables of its
head (10,000 commits over 383 tables, or 1,000 commits over 3,800). That count
multiplies every commit of a branch by the tables of its head, so a graph
whose tables were added late is over-counted. The budget counts only the
fixed-size part of each table entry: table names and paths are not counted
and planning holds a second copy, so the process needs several times 1 GiB of
memory. A graph over a limit is rebuilt. A retired branch over a limit cannot
shrink; 0.11.x `cleanup --keep <N> --confirm` removes it when no live branch,
merge base or tag needs it (without `--confirm` it is a dry run), then run
`upgrade --check` again.

After the upgrade, commit ids from before it resolve as before, and commit
listing, the change feed, merges and `cleanup` read across the upgrade. A
snapshot addressed by a catalog version below the upgrade serves the commit
at that version, or the nearest commit below it. The upgrade lands the graph
at v19, so a binary that serves only up to v18 refuses the upgraded graph
before any open: upgrade every binary first.

A graph written by 0.11.x (v8 or v9) has limits of its own. Its checks read every catalog version since `init`, so a long history is slow to check.

| Subject | After the upgrade |
|---|---|
| Root schema objects | `_schema.pg`, `_schema.ir.json` and `__schema_state.json` at the graph root are read as the graph's schema and must be present and consistent. The upgrade leaves them in place. v14 to v19 never read them, and they go stale at the next schema apply. `_graph_commit_recoveries.lance/` also stays, as an unreferenced dataset |
| Unfinished schema apply | A `.staging` copy of a root schema object, or a leftover recovery file, is refused as `source_recovery_required`, with or without a live `__schema_apply_lock__` branch: open the graph read-write with 0.11.x (`omnigraph snapshot <graph>`), which removes the recovery file and finishes or rolls back an apply that changed the table set. An apply that changed properties only leaves a `.staging` that 0.11.x refuses as well; its message names the manual choice between the live and the staging schema. 0.11.x releases the lock only inside the process that took it, so the lock stays live after that open. A live lock on an otherwise clean root is handled by the upgrade: the converted graph does not hold it as a live branch, and the next schema apply is not refused as already in progress |
| Schema of old commits | 0.11.x kept only the latest schema, so every commit from before the upgrade is recorded under the one schema live at the upgrade. The tables and rows of an old commit are exact. A read at an old commit id is planned against the live schema, as in 0.11.x: a type added later is absent there, and a type dropped later cannot be queried |
| Table versions above a commit | An interrupted 0.11.x write can leave them. The upgrade opens each table only at the version main's head pins and does not report them. Reads and writes ignore them and `cleanup` lists them under `foreign_versions` ([foreign versions](cleanup-foreign-versions.md)) |
| `cleanup` after a 0.11.x `cleanup` or `schema apply --allow-data-loss` | Both removed table versions that old catalog versions still name. `cleanup` deletes no catalog version of a live branch, so a catalog version can outlive the table versions it names, after these 0.11.x runs and after any earlier `cleanup` whose policy was narrower. A `cleanup` whose policy retains such a catalog version reports `is absent from the listing` for its tables, deletes nothing from them and still exits 0. `--older-than D` passes once those versions are older than `D`, and `--keep N` once they fall outside the newest `N`. A branch base, a merge base and a tag are retained under every policy: while one of them is such a version, every policy refuses its tables, and deleting that branch or tag releases it. `omnigraph cleanup --keep 1 --confirm` retains only those and each branch head, so it passes unless one of them is such a version. A read at a commit id whose table version 0.11.x removed fails as it did before |

Select a standalone local direct-graph target with `--target`. Server, managed and
direct-root targets are refused, as is a direct graph inside a cluster layout.
Cluster-managed graphs below v14 require [rebuild](#rebuild) with an export from
their original build. A 0.13 cluster's v14 graphs open directly in 0.14 and need no
rebuild. Local paths, file URIs and symlinks resolve before the ownership check.

## Lance substrate upgrades (v0.10, v0.14)

v0.10.0 moved from Lance 9 to Lance 11 on graph storage format v6: no export/import
migration, but the full-text upgrade below. v0.14 moves to Lance 13 with graph
format 16 and V2_2 data files unchanged: no `omnigraph upgrade` for a format-16
graph, and full-text indexes stay searchable, the analyzer being unchanged.

Neither transition is rolling-compatible. Update the CLI, server, and client integrations together
with traffic stopped, never run an old and new fleet against the same graph, and keep the old
executables and a verified whole-root backup until the upgrade is proven ([Lance contract](../../dev/versioning.md#lance-contract), [v0.10 compatibility notes](../../releases/v0.10.0.md#compatibility)).

Once this release has built or rebuilt an index (`index build`, `index rebuild`, `optimize`, a
schema apply, or a write declaring a column's first full-text index), rollback in place is not
supported. An earlier binary refuses full-text search on that index, whose certificate records
the field's [analyzer profile](../search/analyzers.md), and returns no rows. It reads the BITMAP,
LABEL_LIST and NGRAM indexes [`@index` builds](../schema/index.md#what-index-builds), but rebuilds a lagging one as a BTREE under its name or fails; back on this release, `index build` replaces such a BTREE with the declared index.
To roll back, restore the backup taken before the upgrade, or rebuild the indexes with the earlier binary on each live branch. A stored one-way construct is repaired only by a later apply of this release that stores none, which the [list of constructs](../queries/upgrading-queries.md#schemas) says when the schema allows, or by the backup.

## Full-text index upgrade

v0.10 changed the English stemmer on format v6. The [v0.10 upgrade guide](https://github.com/ModernRelay/omnigraph/blob/v0.10.0/docs/user/operations/upgrade.md#full-text-index-upgrade)
covers inventory, rebuild and rollback with the matching binaries. Moving a v6
graph to the current CLI requires an [export/import rebuild](#rebuild).

No query reads a full-text index, so an earlier release's index changes no rows. An index
qualifies only where its certificate's [analyzer profile](../search/analyzers.md) and terms
over fixed probe texts match this binary's, never for an earlier release's index. For a graph
that normal open accepts (formats 14–20), rebuild on each branch that needs new indexes:

```bash
omnigraph index rebuild --kind full-text --target ./graph.omni --branch main --as operator --json
```

Follow the [full-text maintenance procedure](maintenance.md#rebuild-full-text-indexes)
for authorization, tokenizer changes and result checks. Rebuilding a live branch
publishes its indexes in one graph commit and leaves earlier snapshots
unchanged; a search reads no index, so it answers alike on either. `optimize`
is not a replacement for an analyzer rebuild.

A retained published commit under the current schema can start a branch with
`branch create --from-commit <id>`; pre-upgrade commits are refused. See the
[branch-start restrictions](../branching/index.md#start-a-branch-at-a-commit).

### Unsupported index inventory

A missing physical index kind or unsupported index format makes the rebuild
refuse before publication. Use compatible old tooling for a controlled
[export/import rebuild](#rebuild), or restore a trusted backup with supported
inventory. Keep the source intact; do not guess an index kind or edit metadata
to bypass the refusal.

### Cluster state and rollback

For the historical v0.10-to-v0.9 rollback, including `external_blobs` state,
follow the [tagged rollback procedure](https://github.com/ModernRelay/omnigraph/blob/v0.10.0/docs/user/operations/upgrade.md#cluster-state-and-rollback)
with those binaries. It is not a downgrade path from v0.14.

## S3 roots that name two keys

If the refusal names two keys for an `s3://` root, an earlier release split the root’s objects between them.
Export each graph with that release and [rebuild](#rebuild) it under a plain prefix.
If the refusal names another spelling, finish any outstanding deployment with the earlier release, then use that spelling.
If it gives no replacement, choose a plain prefix.

## What an export/import rebuild preserves

This table describes rebuilding a graph at a new URI for a graph-format change,
not the full-text index rebuild above. An index rebuild retains the existing
graph's entities, branches, and history.

| Preserved | Starts fresh |
|---|---|
| Nodes and edges in the exported branch | Commit history |
| IDs and property values | Branch topology |
| Stored vectors | Old snapshots |
| Managed Blob values | Physical indexes and layout |

Export each branch you need separately. Each import becomes an independent
main branch in a new graph; shared ancestry is not reconstructed.

## Choose the export binary

The refusal message names the release line that wrote the graph. The known
mapping is:

| Storage generation | Export with |
|---|---|
| v1 | 0.3.1 or earlier |
| v2 | latest 0.6.x |
| v3 | latest 0.7.x |
| v4 | latest 0.8.x |
| v5 | the exact unreleased development build that wrote it |
| v6 | latest 0.10.x (the refusal names 0.9.x or 0.10.x) |
| v7 | the exact unreleased development build that wrote it |
| v8, v9 | latest 0.11.x (v8: legacy system column spellings). A standalone graph takes the [storage upgrade](#storage-upgrade) instead |
| v10 to v13 | the main development build that wrote it; the refusal names its build dates. A standalone v13 graph takes the [storage upgrade](#storage-upgrade) instead |
| v14 to v20 | Current binary. To use v20 cleanup releases for an older graph, export the data and load it into a fresh root. |

If the graph's generation is newer than the binary, upgrade the binary instead.

## System-column upgrade (legacy spellings)

`omnigraph schema upgrade-system-columns --target <graph>` respells a standalone graph's legacy
system columns in place (`id`/`src`/`dst` to `__id`/`__src`/`__dst`). It needs a graph that normal
open accepts. The respelling changes no storage layout and publishes the replacement contract with
the renamed table references in one new graph commit. Columns are renamed by field id: no table rows
are rewritten, indexes survive, and data and existing history/commit IDs are preserved; `--check`
runs the preflight and writes nothing; `--json` prints the report. The preflight refuses a graph
with any non-main branch (merge what you need, then delete the branches: a merge alone leaves the
source live) and a property whose name starts with `_` (rename it with `@rename_from` first), naming
every offender under `system_columns_preflight`. Edge constraints such as `@unique(src, dst)` become
`@unique(@src, @dst)`. Stop every server serving the graph and retain a verified backup first.
Concurrent graph movement can refuse the attempt; stop writers and rerun from a fresh capture. There
is no reverse operation. A run interrupted before it publishes changes nothing: rerun it. Once
publication succeeds, fresh read-only and read-write opens use the accepted schema; a rerun reports
`already_current`. A graph that already spells `__id`/`__src`/`__dst` reports `already_current`;
cluster-managed graphs are refused.

## Rebuild

Keep separate executables and target URIs so the source remains recoverable.
Stop all source writers, including embedded and standalone CLI writers, before
exporting schema and data, and keep them stopped through cutover. Take and verify
a whole-root backup; use the old binary for the exports below.

When an export already carries top-level `id`, the rewrite preserves it and any user property named `id`. For predecessor schemas, change endpoint constraint references from `src`/`dst` to `@src`/`@dst` before the new `init`. See [ingestion](../../dev/ingestion.md#strict-graph-batch) for the envelope contract.

```bash
# Old binary
old-omnigraph schema show s3://bucket/graph.omni > schema.pg
old-omnigraph export s3://bucket/graph.omni > graph.jsonl

# Relocate predecessor export identities
jq -c 'if has("id") then . else .id = .data.id | del(.data.id) end' \
  graph.jsonl > graph-current.jsonl

# New binary (schema.pg endpoint constraints use @src and @dst)
omnigraph init --schema schema.pg ./graph-new.omni
omnigraph load --mode overwrite --data graph-current.jsonl \
  --target ./graph-new.omni

# Verify with the new binary
omnigraph snapshot --target ./graph-new.omni --json
omnigraph schema show --target ./graph-new.omni
```

For another branch:
```bash
old-omnigraph export --branch review s3://bucket/graph.omni \
  > review.jsonl
jq -c 'if has("id") then . else .id = .data.id | del(.data.id) end' \
  review.jsonl > review-current.jsonl
omnigraph init --schema schema.pg ./graph-review-new.omni
omnigraph load --mode overwrite --data review-current.jsonl \
  --target ./graph-review-new.omni
```

## Verify before cutover

At minimum:

- compare entity counts by type;
- run representative queries and mutations in a staging copy;
- sample IDs, vectors, null values, and Blob values;
- rebuild or reconcile declared indexes with `optimize`;
- verify server policy, stored queries, and external Blob access in the target
  cluster;
- keep the old graph read-only until the new fleet is serving successfully.

Embeddings are copied as stored vectors; they are not regenerated. If the model
changed, re-embed after the import.

External Blob references require the target graph's allow-list to admit the same
sources. A direct-store CLI has no cluster allow-list and therefore cannot admit
new external references. Rebuild such data through a configured cluster server
or an embedded host that installs the policy. See [Blob values](../blobs.md).

## Cluster cutover

The cluster ledger assigns each new graph a root under
`<cluster-root>/graphs/<graph-id>.<incarnation>.omni`. Removing and declaring
the same ID again creates an empty graph at a new root. Choose a cutover below.

- **New graph ID in the same cluster.** Add (for example)
  `knowledge-next` with the desired schema, query, provider, and policy
  bindings. Validate, plan, and submit `cluster apply --target <server-target>
  --config <bundle>` so the running
  owner creates and activates its recorded root. Load through that server, verify
  the new ID, back up what you need, and move clients. Removing the old declaration
  and applying deletes its managed storage and all retained history.
- **Same graph ID in a parallel cluster root.** Copy the source bundle and keep
  the original cluster untouched. Bootstrap a separate root following
  [cluster bootstrap and ownership transfer](../clusters/index.md#bootstrap-a-cluster).
  Validate the bundle, then for a local root plan and apply with
  `--target ./cluster-new --config ./new-bundle`; any `storage:` assertion must
  match that selected root, and changing `storage:` alone never selects it. After direct apply, establish
  that its owner and accepted I/O have settled, then release its exact retained
  lock as that procedure requires. Start the new server against the new root,
  load through its server target, verify, and move clients to it. This preserves
  the public graph ID while changing the whole deployment artifact.

In either case, quiesce writers before export and cutover. External Blob
references must be loaded through a policy-aware server or embedded host after
the target allow-list is applied.

Do not run a mixed fleet of binaries that disagree on the storage format. Do
not edit internal metadata, overwrite the source root with `init --force`, or
copy files or backing datasets between graph roots.

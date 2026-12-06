# Maintenance

Omnigraph provides four maintenance commands that work on storage directly:

- `optimize` compacts data and reconciles declared indexes on `main`.
- `index build` brings one branch's declared indexes up to its rows.
- `index rebuild --kind full-text` replaces full-text indexes on one branch.
- `cleanup` permanently removes unretained table versions and unused table
  forks left by branches created before storage format v11.

Only `optimize` also runs through the HTTP server: a cluster server runs it as
a [recorded operation](recorded-operations.md), and
`omnigraph optimize --target <server>` submits one. Otherwise, address a graph
directly, or from a cluster root:

```bash
omnigraph optimize --target ./graph.omni
omnigraph optimize --target ./cluster-root --graph knowledge
```

Follow the command-specific concurrency requirements below. Registered direct
targets accept local files only; an inline [S3 cluster root](s3-cluster-roots.md)
is maintenance's cloud-direct exception (reads and loads take an `s3://` graph). See
[operator configuration](../cli/targets.md#transport-and-capability-boundaries).

Each command acts as its `--as` actor, and the commit it publishes records
that actor. On a cluster graph the CLI installs the policy the cluster applied
to it, and an embedded host may install its own; either checks the
[policy actions](policy.md#actions) before any effect: `maintain` for optimize,
index builds and the full-text rebuild, and `reclaim` for cleanup. A standalone
graph has no policy. The actor is self-declared, so storage permissions remain
the trust boundary.

To publish on a claimed `main`, stop the cluster server and pass `--claim` to the direct command, for example `omnigraph index build --claim --target ./cluster-root --graph knowledge`.
The actor needs both `branch_claim` and the permission for the work. A successful claim remains effective if maintenance fails. Inspect `branch list --detailed` before retrying.
On a cluster graph the flag claims `main` only. Before a `load --from` can claim `main` to create a branch, the actor needs `change` on the destination and `branch_create` from the source to that destination. A merge with `--delete-branch` claims `main` to retire a named source. A merge from `main` into a named branch refuses `--claim` even with `--delete-branch`, because `main` cannot be retired.
Follow the [cluster lock release procedure](../clusters/index.md) after the command. The next serving admission claims `main` before accepting writes.

## Optimize

```bash
omnigraph optimize --target ./graph.omni
omnigraph optimize --target ./graph.omni --json
```

Optimize rewrites small fragments into fewer larger fragments, rewrites every
fragment that still stores a dropped property's values, rebuilds each scalar or
vector index whose coverage lags behind appended rows, and builds missing
declared indexes that are ready to build. It works on `main`. `index build`
does only the index part, on any branch including `main`; compaction, the
dropped-value rewrite and the traversal artifact stay with optimize. Optimize
does not delete old versions or collect unused table forks. Use `cleanup` for
storage reclamation.

Dropping a property removes it from the schema without rewriting its table (see
[schema changes](../schema/index.md#schema-changes)), so its values stay in the
table's data files. Every optimize rewrites each fragment that still holds them,
whatever its size, copying only the remaining properties; the dropped values are
not read. A `cleanup` then deletes the old files, Blob values included, once
nothing it retains references them: no commit its retention keeps, no live
branch created from a commit before that optimize, and no tag naming such a
commit. Merging a branch does not release its files; deleting it does. A table
holding no dropped values and nothing else to compact is left alone.

Each table's work is staged as detached Lance versions of the table's current
pin and published in one graph commit, like any other write. A run that fails
before that commit leaves the graph unchanged and no recovery state; after it
the published pins are the tables' versions, with nothing left to finish.
Optimize runs beside live writers: a write that lands on a table while its
compaction is staged fails the run with a read-set conflict, and the next run
re-plans from the new state. A write prepared before an optimize published goes
ahead, or prepares again once, holding writes off, if it changes a row the run
moved; none reports a conflict for it. Lance compacts neighbouring fragments only when the
same indexes cover them, so a table whose index coverage was uneven before a run
may coalesce fully only on the next run, after the rebuilt coverage is in place.

Optimize sizes each Blob batch from the table task's largest row, overriding
`LANCE_DEFAULT_BATCH_SIZE`. A batch holds up to 32 MiB of managed payload or one larger row, plus writer copies.
External Blobs stay unread. An invalid descriptor stops the rewrite of its table.

Direct optimize plans and rewrites up to `OMNIGRAPH_MAINTENANCE_CONCURRENCY`
tables at once (default 8). The run shares that many slots. Each compaction task
uses one slot, with one task at a time per Blob table. Each BTREE build uses a
quarter of the slots rounded up (four builds at width 8, two at width 5).
Full-text and vector builds use all slots. Served optimize uses one slot.

### Bounding a run

With `--max-gate-hold 30s`, the first table always runs. After the deadline, writers
wait for tables already started, graph publication and configuration clear.
Remaining tables are deferred. Direct runs visit tables in type-key order. Copy
the printed `--start-at` argument to resume there and wrap around. JSON returns
that key in `resume_at`. A [server](recorded-operations.md) remembers its position.
Use `--datasets` to visit only the listed tables, in order.

Check each table's `outcome` even on exit 0. It can be `optimized`, `unchanged`,
`deferred` or `failed`. A failed table includes its `error`. Other tables still publish.
If index maintenance or its coverage check fails after a rewrite or index build,
completed work publishes as `optimized` with `reason: index_failed` and the error.
The direct report keeps any indexes already identified as pending in `pending_indexes`.
The next run checks coverage and plans remaining work. The report includes
`input_commit`, `graph_commit_id`, `gate_hold_ms` and the `configuration_clear`
and `artifact` outcomes. Neither of those last two can fail a published run.

A served run also applies the server's
[table ceilings and byte budget](recorded-operations.md#table-ceilings-and-the-byte-budget).
A table over a ceiling is `deferred` with reason `resource_limit` on every run
until a ceiling is raised or a direct run optimizes it, and does not set
`resume_at`.

Optimize also persists the traversal-adjacency artifact
(`__graph_index/csr-current.bin`), which cold traversal builds load instead of
scanning every edge dataset. It is derived: every load is verified and falls
back to the in-memory build, so a stale copy or a failed write (the `artifact`
outcome) costs only its speedup. Optimize builds it after releasing the writer
gates, and only when the run advanced an edge dataset or no artifact exists; a
build skipped for its size is counted again, up to the limit, by each such run.

Existing full-text indexes are preserved rather than incrementally merged.
Unindexed rows remain searchable, but a growing uncovered tail can cost more to
scan. Use `index rebuild --kind full-text` to refresh that coverage or migrate
an old analyzer generation. Optimize reports uncovered full-text coverage under
`pending_indexes` with this remedy. Deferred coverage alone creates no graph
commit or maintenance work. A vector index whose property has no usable vectors
also stays pending; run optimize again after loading or generating vectors.

## Build indexes

```bash
omnigraph index build --target ./graph.omni --branch review
omnigraph index build --target ./cluster-root --graph knowledge \
  --branch review --json
```

Up to four BTREEs build together across tables. A full-text or vector build runs alone.
On any branch, `index build` builds every declared index a table lacks, such as
those of a type whose first rows were loaded there, and rebuilds whole each
BTREE or vector index that leaves rows uncovered. Every table publishes in one
graph commit on that branch; other branches and snapshots keep their indexes,
and a branch with nothing to do publishes nothing. The default branch is `main`. [Index status](index-status.md) says which indexes are missing, lagging or incompatible.
As with optimize, a write that lands on a table while its batch is staged fails
the run with a read-set conflict; run the command again. A vector property with
no vectors yet and full-text coverage stay pending: only `index rebuild --kind
full-text` refreshes a full-text index's coverage, and queries match uncovered
rows with the index's analyzer meanwhile. Pending covers only a vector
property with nothing to train on; a rebuild that fails for any other reason,
a storage failure for one, fails the command.

JSON reports `branch`, `graph_commit_id` (null for a no-op), `indexes` with each
`type_key`, `property` (the indexed property; `@id`, `@src` or `@dst` for the identity and endpoint indexes),
`kind` (`btree`, `full_text` or `vector`) and `action` (`built` or `refreshed`),
and `pending_indexes` with each `type_key`, `property` and `reason`.

## Rebuild full-text indexes

```bash
omnigraph index rebuild --kind full-text --target ./graph.omni --branch main
omnigraph index rebuild --kind full-text --target ./cluster-root \
  --graph knowledge --branch review --json
```

`--kind` is required. The deprecated spelling `rebuild-full-text-indexes` still
works for one release. Under a policy, the rebuild needs `maintain` on the
selected branch.

The command fully replaces text-search indexes from current entities using the
engine's default English analyzer, including already indexed entities. It builds
declared node full-text indexes and replaces existing physical full-text indexes
on nodes or edges; it does not create edge-property indexes from declarations.
External custom tokenizer settings are not preserved. Completed rebuilds warn
on stderr, or in the JSON `warnings` array, that those settings were replaced.

All rebuilt datasets become visible in one graph commit. JSON reports `branch`,
`graph_commit_id`, and `rebuilt_indexes` with each `type_key` and `property`.
Success means the selected branch's planned rebuild was published, or an explicit
no-op with an empty index list, null commit, and empty `warnings` array. The default
branch is `main`.

Other branches and historical snapshots are not rewritten. Rebuild every live
branch that needs full-text search; restoring an older snapshot may require
rebuilding again. The operation does not regenerate embeddings or alter entity
values. Stop overlapping writers and preserve a backup before an upgrade; see
[full-text upgrades](upgrade.md#full-text-index-upgrade).
Unknown legacy or external index kinds require a controlled migration, not a
guessed replacement; see [unsupported inventory](upgrade.md#unsupported-index-inventory).

## Cleanup

Use `omnigraph cleanup` to permanently reclaim graph history that your
retention policy allows you to discard. It keeps the files needed to read
retained snapshots, including indexes, dropped properties and Blob data.
If another tool has already removed files, stop writes, check the affected
snapshots and restore the graph from a verified backup if data is missing.

### Choose what to keep

Supply at least one option. A commit survives if **either** option retains it.

| Option | What it keeps on each live branch |
|---|---|
| `--keep N` | The newest `N` graph commits regardless of age. |
| `--older-than DURATION` | All commits newer than the cutoff. Cleanup must be able to read the timestamp of any commit it would otherwise remove. |

Cleanup always keeps live branch heads, each live named branch's starting
commit, eligible merge bases and the accepted inputs of a merge. Native tags
protect the snapshots they name. A graph snapshot keeps every table version
needed to read it. A table tag protects that specific table version.

Deleting a branch makes its unneeded storage eligible for a later cleanup.
Snapshots needed by live descendants, merge bases or tags still survive.
An unreferenced table fork from before format v11 is eligible once its original
branch is gone. With `--older-than`, all objects in the fork must also be
older than the cutoff.

### Review and run cleanup

Stop long-lived Blob readers and readers of snapshots you intend to release.
Verify the branches and snapshots you need and take a whole-graph backup.
Stop writers before copying the root. Restoring an
[export](upgrade.md#what-an-exportimport-rebuild-preserves) starts fresh history.

```bash
omnigraph cleanup --keep 10 --older-than 7d --target ./graph.omni
```

Without `--confirm`, the CLI echoes the policy. It exits before opening the
graph, so this command cannot tell you which files will be removed. Check
the target and policy before adding `--confirm`.

```bash
omnigraph cleanup --keep 10 --older-than 7d --confirm --target ./graph.omni
```

On a stopped cluster with a claimed `main`, keep other writers stopped until
cleanup finishes. Take the claim with an actor allowed both `branch_claim`
and `reclaim`. This example uses the actor `act-operator`.

```bash
omnigraph cleanup --target ./cluster-root --graph knowledge --keep 10 --confirm --claim --as act-operator
```

### Recover after an interruption

- **Crash on a freshly initialized format 20 graph.** The replacement writer
  can rerun cleanup with its claim. A fork or merge that needs a released
  snapshot returns HTTP 410 `snapshot_released`. Choose a retained commit.
  [Starting a branch at a commit](../branching/index.md#start-a-branch-at-a-commit)
- **Changed branches or tags.** A change during planning can refuse the run
  before deletion. Retry with the same policy to evaluate the current graph.
- **Incomplete inventory.** Check the table's `error`, fix the cause and rerun.
  Format 20 stops the whole sweep before deletion. Earlier formats can skip
  individual tables. An incomplete trace of files shared with another location
  prevents file deletion across the run.
- **Lost writer claim.** `writer_fenced` means another writer holds the claim.
  A successful claim persists even if `reclaim` is denied. In that case the
  JSON refusal reports `effects: partial` and the command exits 2. Check who
  holds the claim before retrying with both permissions. A new takeover can
  overlap deletes already in flight.
- **Cleanup size limit.** Each tag inventory (including names and stored tag
  bytes), proposed cleanup decision and completed decision has a separate
  1 MiB limit. Exceeding a limit stops the run before it authorizes deletion.

### Read the result

Inspect each table's `error` even when the command exits 0. A skipped table
with a failed trace reports zero removals. Use these fields in the JSON report.

| Fields | Meaning |
|---|---|
| `bytes_removed`, `manifests_removed` | Bytes and table versions removed. `old_versions_removed` is an alias for `manifests_removed`. |
| `unpublished_manifests`, `unpublished_bytes` | Staging found during the run, including staging that was reclaimed. |
| `foreign_versions` | Table versions written outside Omnigraph. Cleanup reports these and leaves them in place. [Foreign versions](cleanup-foreign-versions.md) |
| `manifest_trees_removed`, `branch_entries_removed`, `branch_entries_deferred`, `ref_files_unlinked` | From format 18, the catalog row reports reclaimed branch storage and entries left for a later run after a concurrent change. |

Cleanup can leave storage behind while a write or merge could still publish,
while a snapshot references files in another location, or when ownership is
unclear. Unpublished table versions can remain until the branch advances or is
deleted. Unreferenced data files and orphan Blob files become eligible after
seven days on the storage provider's clock. A write stalled past that limit
can return `staged_object_expired` and be retried. Use one writer process for
branch creation, branch deletion and cleanup.

## Suggested cadence

- Run `optimize` after large loads or on a regular cadence for write-heavy
  graphs.
- Run `cleanup` from an explicit retention policy after backups and rollback
  requirements have been reviewed.

Moving a graph to another storage format is not maintenance. See
[Upgrading](upgrade.md).

# Branch merge

**Audience:** engine contributors
**Authority:** current merge routes and invariants; public conflict behavior is
in [the user merge guide](../user/branching/merge.md)

`Session::branch_merge` performs a graph-level three-way merge from the
source branch into a target branch. The merge base, source, and target are
resolved once; final publication revalidates their exact graph and native-ref
identities.

Merge first tries to prove the same merge base from the captured recent commits
and already cached history, within a fixed visit budget. An inconclusive proof runs the lazy
ancestry walk below, which reads only the history blocks it addresses. A successful proof does not validate unread
history: missing, malformed, or conflicting settled records outside the proof
may remain undetected until a history read reaches them.

The inconclusive case walks the commit graph from both heads by generation
(`commit_graph.rs`, `lazy_merge_base_search`), reading a commit it does not
hold from its `__history` block. Each branch's `__manifest` also carries a
block registry (`history_block` and `history_merge` rows, storage format 15):
one row per released first-parent run of a block, with its slot range, the
generation and parent of its first slot, and one row per merge commit inside
the run. The walk crosses a registered block from its last slot to its first
without a read and reads blocks for commits no row covers and for final
candidates tied on distance and generation. The publisher writes the rows when it releases
a run and refuses a run whose commits are not the chain their ids claim, so a
block without rows is walked from its records. Registry rows past
`REGISTRY_HOT_ROWS` live in cold fragments of `__manifest` that a publish
reuses by reference. A registry push repacks smaller cold fragments; a merge
caches them by data-file path and imports only rows absent from the target.
`optimize` preserves this fragment layout; only the catalog publisher repacks it.
See the [block registry RFC](../rfcs/2026-10-10-merge-base-block-registry.md).

## Per-table decision

For every table lifetime present in the accepted catalogs, merge compares:

- the table visible at the merge base;
- the source result;
- the current target result.

Stable table/incarnation identity decides whether entries belong to the same
lifetime. Aliases and paths are not merge identity. A rename preserves a
lifetime; drop/re-add is a different declaration even if the name is reused.

The table classifier chooses one of four routes:

1. **No change:** source contributes nothing.
2. **Pointer adoption:** target still equals the base and the exact source table
   state can become the target's visible pointer without copying rows.
3. **Proven insertion replay** (main target, source table on a pre-v11 fork
   only): the complete retained source interval proves a contiguous sequence of
   exact-ID, insertion-only transactions, and main applies them on its own
   lineage. On every other adopt the same proof only feeds validation, and the
   publish is a pointer switch.
4. **General merge:** compare base/source/target through proven lineage
   candidates or an ordered full walk, and stage the selected delta.

An optimization miss is not a merge failure. Missing transaction history,
unknown certificate fields, or an unfamiliar Lance shape
falls back to the general route.

A dry run (`Session::branch_merge_dry_run`, RFC 0030 §8.4) takes the same
path through base resolution, classification and constraint validation, then
returns before the queue guards and the first detached commit. It is a read:
it takes neither the schema permit nor the branch gates, pins no merge-input
tag (a reclaimed input surfaces as a typed gap), and stages only to the
process-local scratch directory. The merge truth table runs it before every
cell's merge and holds it to the merge's outcome and to zero object-store
writes.

On the adopt route, every target, main included, selects the source's exact
table ref, version and pin: the target's registration takes the source's
`staged_version` in the same dataset, with no fenced insert, keyed update or
payload copy, and external blob descriptors stay external. Numeric table
versions are not compared across refs: the publication's manifest version
orders the registration within the graph branch (RFC 0062). Main is the
exception twice: after an empty source delta it keeps its own registration
(see Publication and recovery), and for a source table on a pre-v11 fork it
applies the delta at a new version of its own lineage.

The source's registration metadata stays with an adopted pointer. A later
target write stages detached on that same dataset from the adopted pin; no
table fork is created. Pointer adoption still computes any required
validation delta and runs the shared constraint evaluator, except for a
`FastForward` whose candidates are all proven pure inserts into node types
with no `@unique`, `@range`, `@check` or enum property and no edge type with a
non-zero `@card` minimum from them (`proven_fast_forward_needs_no_validation`):
a source node inserted alone is below such a minimum, which only a branch
written before inserted nodes were counted can hold. For that delta the evaluator reads
nothing from the target; it would only check that no two new rows share a key,
which the source's certified exact-`id` inserts already rule out. The skip
follows the outcome, so it also bypasses the 32 MiB validation key budget: such
a `FastForward` can publish a delta whose keys a `Merged` merge would refuse.

## Proven insertion route

The internal `omnigraph.insert_absence = "v1"` transaction property says that
the filtered physical IDs were proven absent from that transaction's effective
parent. Merge accepts it only when every version in the complete source
interval is present and structurally proves:

- one exact previous-version link and transaction UUID;
- an insertion-only filtered Update over exactly physical `id`, or an
  index-only commit, which moves no row and is crossed as a link;
- no removed/updated fragments or unrelated maintenance effect;
- complete nested schema/index-coverage metadata;
- physical-row totals matching the manifest delta;
- exact source and target native branch incarnations under the final gates.

History proof follows the source's chain one `read_version` link at a time,
reading each version's transaction record and opening its parent version,
within a 1,024-version limit. Missing or unprovable history falls back.

The route stages bounded immutable fragments, then commits the same certified
filter-bearing Update shape. It performs no target MergeInsert join or target
ID preflight. The marker is not a signature and raw Lance writers remain
unsupported.

The effective `write_max_bytes` is captured once. It accompanies the exact
planned chunk rows through staging and publication, so scanner batch choices
cannot change the admitted transaction boundaries.

## General route

The `merge_lineage` session setting at `on` (the release default, `verify` in
a debug build; `request` scope, process default `OMNIGRAPH_MERGE_LINEAGE`,
read by the merge from its session) derives candidate IDs from
compatible pinned fragment and deletion metadata. Deletion differences remain
compressed until bounded offset chunks are needed; known positions use direct
reads against the pinned before-image. The 32 MiB candidate budget is checked
before keys are copied. Candidate rows are read by an `id IN (...)` filter
scoped to the fragments that can hold them (`LineageMergePlan::three_way_fragments`):
the base over both sides' base scopes, each side over its own changed
fragments plus the base fragments the other side changed, since a candidate
only one side changed is live on the other at its base position. Within those
fragments the filter may still scan data when a usable ID index is absent. A
proof or budget miss falls back to the ordered walk. `off` uses that walk directly; `verify` executes both classifiers and
compares their results.

A table with a Blob column takes the same gate. Its cells are descriptors in
the fragment's data files, naming immutable payload objects, so an identical
fragment holds identical Blob cells. Before staging, a three-way Blob table
selects the cells its delta will copy, for the operation-wide payload
preflight. At `on` the table is planned once, selected over its candidate
chunks, and staged from that plan; a gate miss selects and stages by the walk.
`verify` selects both ways and fails the merge on any difference in the
conflicts or the selected cells, then stages by both classifiers as for any
other table, so a debug build materializes a Blob table's payloads twice.

The same setting selects how an adopt (a table the target left at the base
while the source changed it, so a fast forward too) computes the validation
delta a proven pure-insert history does not discharge. At `on` the plan's
base-to-source candidates are read from the base and the source by the same
`id IN (...)` filter, each end scanned only over its scope
(`LineageSideScope`): the fragments that end lacks, rewrote or deleted rows
from relative to the other. A row outside the scope is live at the same
position on both ends, and the exact-id primary key makes a live id unique
within a version, so every candidate's live rows lie inside the scope. The
delta then costs the changed fragments, not the table. `off` and a gate miss
walk both ends in full; `verify` runs both and fails the merge on any
difference in the ids it deletes, inserts or updates.

The fallback is an ordered three-way cursor merge. Each cursor streams one
snapshot's rows in `id` order in two phases so no payload column ever reaches
a SortExec input. The change feed and export's `id` order walk tables through
the same cursor (`crates/omnigraph/src/ordered_cursor.rs`):

- a narrow ordered scan sorts only `id` + `_rowid` + `_rowaddr` (8,192 rows
  and 32 MiB per decoded batch as targets — a few dozen bytes per sorted row);
- sorted keys are hydrated back into complete rows in bounded chunks through
  an unordered, fragment-scoped scan filtered to the chunk's exact `_rowaddr`
  set against the same pinned dataset. Every retained batch is compacted and
  hard-charged as it streams; a chunk that crosses the 64 MiB retained
  ceiling is dropped mid-stream and retried with half the rows, so peak
  hydration memory is the ceiling plus one in-flight scanner batch for any
  row-width shape — the width estimate that plans chunk sizes only reduces
  retries, it is never load-bearing for the bound. A single indivisible row
  wider than the ceiling still hydrates alone;
- Blob columns hydrate as descriptors; materialized Blob payloads share one
  operation-wide `write_max_bytes` allowance (default 32 MiB), independent of
  the row-and-descriptor allowance used for each write chunk;
- selected new IDs stage as strict inserts, existing IDs as known-present
  updates, and removals as deletes selected by the `_rowid` the target-side
  read returned (the target's own row, or the base row while the target pins
  the base), which Lance takes without an index or a data-column scan;
- each table's detached chain is bounded at 1,024 links
  (`MAX_BRANCH_MERGE_DATA_TRANSACTIONS`) before the first effect;
- selected validation deltas share one operation-wide budget for the keys
  validation keeps (see [Constraint validation](#constraint-validation)).

Logical conflicts are computed before effects. Value constraints, uniqueness,
referential integrity, and cardinality run through the shared validator against
the target plus the complete selected delta.

## Constraint validation

`validate_merge_candidates` plans every candidate table's `Validate` node at
the target's pinned version (`plan_write`, `WriteKind::BranchMerge`), with the
exact row counts the staged delta datasets and the proven-insert intervals
already hold, then streams each table's delta through the judge's one sweep
(`validate::load::Sweep::streamed`): in judgment order, added rows before
changed ones, projected to the scalar columns (vectors and Blobs are never
read), in 8,192-row and 32 MiB batches with Lance's read-ahead capped as an
engine read caps it (`ScanTuning::pipelined`: `PIPELINED_READAHEAD`,
`PIPELINED_IO_BUFFER_BYTES`; `fragment_readahead` keeps Lance's default). A
batch is let go once the sweep has extracted its facts, so a value that only
a row-local check reads (value, enum, `@range`, `@check`) is never retained,
whatever its width. No batch has a byte bound of its own on either route: a
row wider than 32 MiB was written under a raised `write_max_bytes`; a merge
that writes it again (a staged chunk, or a proven-insert replay) bounds it by
the merge's own captured allowance, and a pointer adoption writes no row. The
proven-insert route keeps its 8,192-row bound per batch, and a source that
yields other than its declared rows fails the merge.

What the sweep keeps is what the cross-row checks judge across the whole
delta at once: the facts keyed by the ids, each uniqueness group's values,
an edge's source under `@card`, the id and endpoint columns of an edge table
whose endpoint checks probe after the sweep, and the removed ids
(`Sweep::fact_columns`). A streamed sweep copies each kept column out of its
batch (`copy_batch_range`), so a kept column never pins a decode buffer
another batch shares. `MergeValidationBudget` charges those columns' bytes as
each batch is swept (`Sweep::fact_bytes`), and every removed id as it is
copied out of the delete plan, against `MERGE_VALIDATION_MAX_BYTES` (32 MiB);
crossing it refuses the merge as `branch-merge retained validation key bytes`
before the first effect. The charge limits the keys validation takes in; the
memory of the facts built from them is proportional to that count, not bounded
by it. Each fact copies its key into an owned string and hash entries of its
own, so a short id costs about ten times its bytes; the other staged routes
leave the same facts unaccounted.

The charge counts values, not buffers, because Arrow lets a null string own
bytes and a Lance 13 scan returns such nulls: two rows of one fragment, a
wide value and a null, can come back as two one-row batches over one decode
buffer, the null's offsets spanning the wide value, so its slice size and
its allocation both count the wide value again. `table_store` owns the two
answers: `column_logical_bytes` (with `batch_logical_bytes`) counts what a
batch's rows hold, every non-null value plus offsets or views and validity,
and `copy_batch_range` copies rows with `take`, which copies valid values
alone. `batch_slice_memory_size` counts every slot's offset range, which is
what a `concat` copies. Publication rebuilds a planned chunk the scan returned
as several batches by copying each with `copy_batch_range` before
concatenating them (`next_exact_staged_chunk`), and copies a single slice
whose buffers hold more than its logical bytes. The proven-insert
publication still plans its prefixes by `batch_slice_memory_size`, which
subtracts each Blob payload's offset range: a null's span there can only
shrink a chunk, never refuse one.

The budget is fixed. It limits what validation keeps, not a write, so
`write_max_bytes`, which a pointer adoption that writes no row never meets,
does not move it. It applies to the whole delta since the merge base. The
supported route past it is a merge in stages: a branch created at an
intermediate source commit and merged first moves the base of the next merge
past that commit ([user guide](../user/branching/merge.md#validation-limit)).
Removing the ceiling needs the cross-row checks to judge in bounded passes:
uniqueness and `@card` partition cleanly by their key and source, while the
exemptions that consult the delta's ids (a committed holder or edge the delta
itself changes or removes) and endpoint settlement need either the whole id
set or a probe of the staged delta datasets by id. The sweep reads every
source from storage, so such passes can read it again, and exact accounting
of each pass's facts against the query memory pool fits there.

## Cost model

Route selection determines the cost class. For one table, let `N` be the live
rows in an input image, `delta` the selected rows, `K` the retained source
versions, and `C` the bounded publish chunks.

| Route | Classification | Publication |
|---|---|---|
| Pointer adoption | Metadata-only when no validation delta is needed; otherwise the delta may require base/source ordered scans | Manifest-pointer change; no table fork or row copy |
| Proven insertion replay | Walk `K <= 1,024` transaction records and scan only the certified source interval | `C <= 1,024` join-free fenced inserts; no target ID preflight or MergeInsert join |
| Adopt with delta | Lineage candidate discovery and reads scoped to the changed fragments when proven; otherwise at least two full ordered scans, base and source | New rows use preflighted fenced inserts; changed rows use update-only `KnownPresentUpdate`; deletes are chunked and taken by `_rowid` |
| General three-way | Lineage candidate discovery and filtered reads when proven; otherwise at least three full ordered scans | New rows use preflighted fenced inserts; existing rows use `KnownPresentUpdate`; deletes are chunked and taken by `_rowid` |

Strict insertion probes the pinned target for its ids, then stages a
join-free, insert-only `Update` carrying the exact-`id` key filter. That
filter backs Omnigraph's own insertion-absence certificate
(`omnigraph.insert_absence`), not a Lance conflict check: a detached commit
runs no Lance conflict pass, and the `__manifest` publish CAS orders
concurrent writers. `KnownPresentUpdate` can use an `id` index
when its coverage is safe, falls back to the full join otherwise, and never
inserts.

Every ordered cursor asks Lance to sort the full table by logical `id`. The
sort is `O(N log N)` and consumes all input before producing its first row. An
`id` BTREE accelerates filters but does not provide ordered enumeration, so it
does not remove this sort. Only the narrow key projection enters the sort;
payload columns (vectors, wide strings, Blob descriptors) are read once through
the bounded hydration takes, so row width raises hydration read cost but not
sort or spill cost, and a pre-existing wide row cannot fail an unrelated
merge at the sort's single-row cap.

Ordered scans run in a bounded spill context: each execution has a 150 MiB
memory pool, a 100 GiB scratch quota, and a 37.5 MiB cap on the batches fed
into a sort. If spilling is disabled, the scratch quota is exhausted, or an
indivisible row exceeds the hard cap, merge fails loudly; it never returns a
partial result. A hard-cap failure reports the byte count Lance measured (the
`limit + 1` sentinel survives only for an unparseable upstream message), and
cursor-context failures name the table and base/source/target snapshot role.
The 8,192-row and 32 MiB scanner settings are batch targets, not hard
decoded-batch limits.

Validation is delta-scoped, reads its delta once a batch at a time, and
retains at most 32 MiB of keys ([Constraint validation](#constraint-validation)).
Usable physical indexes reduce uniqueness and relationship probe cost;
missing coverage falls back to scans without changing correctness. Tables and chunks stage sequentially before the one manifest CAS, and all routes
defer index construction to reconciliation.

Cost tests cap common fast-forward manifest opens/scans at three and diverged
merges at four, five for a non-bound target. A `FastForward` whose target head
is not the merge base, such as a second merge from the same source, opens the
base like a diverged merge and compares the two states in memory. Every publish rewrites the hot `__manifest` rows into exactly one new
fragment and names the cold registry fragments again, so a scan pays no
per-fragment or per-deletion-file requests for them. Pages within a file are
still read separately. The rows hold the
`table` rows, the head `graph_commit` row and the buffered `settled_commit`
and `replaced_table` rows, which `HISTORY_RELEASE_BYTES` (or the lower
`history_release_bytes` a session set) bounds, so the bytes decoded per scan do not grow with retained history; older commits live in
`__history` and are read only when a history read needs them. Read-only scans
reduce one Arrow batch at a time; the publish scan retains every batch,
because the copy-on-write publish rewrites them. Each `__manifest` version
keeps its own copy of the rows and no path prunes `__manifest` versions yet.

Successful local publication preserves the existing coherent projection after
lineage adoption, avoiding a full reconstruction on the next unchanged refresh.
The publisher still reads historical records needed for its validation; its
fold consumes those maps instead of copying them. Cold opens and publication
therefore remain sensitive to retained history. See
[captured authority](writes.md#captured-authority) for the freshness and fallback
rules, and the small cache/layout controls in the
[benchmark guide](../../benchmarks/README.md) to separate these costs.

## Diagnosing a slow merge

`MergeWriteProbes` is a task-local test and benchmark seam; production leaves
it unset, so timing does not read the clock. Its top-level timing flow is:

`OuterPrepare` -> ((`ProvenInsertHistory` -> `ProvenInsertPlanScan`) | `TableWalk`)
-> `CandidateValidation` -> `FinalRevalidation` -> `PhysicalPublish` ->
`ManifestPublish` -> `OuterRestoreRefresh`.

The parenthesized classification routes are chosen per table, so a mixed-table
operation can record both route families. `TableWalk` covers one general
classifier (lineage candidates or ordered fallback) and delta staging; for Blob tables it begins after
the operation-wide descriptor preflight. `KeyedStage` and `KeyedCommit` are
sub-buckets of `PhysicalPublish`.
`merge_timing_snapshot` reports total, maximum, and exact interval count for
every phase; the count remains meaningful when a short duration rounds down to
zero microseconds. Structural probes identify the chosen data path. The columns
below correspond to
`ordered_cursor_scan_calls`, `stage_fenced_insert_calls`,
`stage_known_present_update_calls`, `stage_merge_insert_calls`, and
`strict_insert_preflight_calls`:

| Route | Ordered cursors | Fenced inserts | Known-present updates | MergeInsert upserts | Strict-insert preflights |
|---|---:|---:|---:|---:|---:|
| Proven insertion replay | `0` | `C` | `0` | `0` | `0` |
| Adopt with delta | `0` for lineage candidates; at least `2` for ordered fallback | insert chunks | changed-row chunks | `0` | insert chunks |
| General three-way | `0` for lineage candidates; at least `3` for ordered fallback | insert chunks | updated-row chunks | `0` | insert chunks |

Blob descriptor selection can add cursor passes, so the fallback counts are
lower bounds. Debug verification runs both classifiers; use the completed
classifier counters to distinguish it from either single route. Candidate
scan-row, exact-address-take, and provenance-read counters expose work that
ordered-cursor counts do not measure. Other useful signals are:

- high `ProvenInsertHistory` means the retained transaction walk dominates;
- high `ProvenInsertPlanScan` means scanning or materializing the certified
  source interval dominates;
- ordered cursors on a named-target pointer adoption can be required for
  validation; on a main-target insert replay they indicate a provenance miss;
- high `KeyedStage` means target lookup/join or Blob materialization dominates;
- high `ManifestPublish` with a tiny delta points to manifest history or CAS
  retries;
- validation projected-byte counters show what the validation sweep read,
  of which only key columns count toward the 32 MiB validation budget, while
  Blob payload and external-probe counters isolate object cost.

The probe set also records requested cursor batch bounds, raw proven-insert
batch sizes, and legacy whole-delta scans. `stage_vector_index_calls` and
`scan_staged_combined_calls` should remain zero on current merge routes.

## Conflicts

The engine reports structured conflict kinds:

- `DivergentInsert`
- `DivergentUpdate`
- `DeleteVsUpdate`
- `OrphanEdge`
- `UniqueViolation`
- `CardinalityViolation`
- `ValueConstraintViolation`

Conflict detection never silently picks a winner. The HTTP layer maps the
structured result to its public 409 representation.

## Publication and recovery

The route is chosen per table. A table the target changed since the merge base
chains its chunks as detached commits on the target's pin, on main as on a
named branch, and publishes one pin per table: the target's version plus the
chain's link count as its `published_dataset_version` and the chain's tip as
its `staged_version` (RFC 0067, detached-only). A table the target left at the
base is a pointer switch and stages nothing: the target's registration takes
the source's pin. Main keeps its own registration after an empty source delta,
and for a source table on a pre-v11 fork it stages the delta on its own
lineage.
Pointer-only siblings ride the same manifest CAS, and no table fork is
created. The pure-insert proof walks the source's commit chain by
`read_version` links from the source pin to the base pin
(`try_proven_pure_insert_history`, `proven_chain_fragments`). Lineage
candidate discovery (`plan_lineage_merge`, `lineage_side_candidates`) walks
no chain and reads no intervening commit: it compares the base and side
manifests by file identity. Its work follows the fragment count at the three
pins, the deletion files that differ between them and the rows in changed
fragments, within the candidate budget.

A failure anywhere before the CAS returns the original error and leaves the
target untouched: the chunk chains are unpublished staging that `cleanup`'s
collector reclaims, and a retry plans from scratch. A target that advanced
meanwhile makes the merge lose its CAS and return the ordinary conflict. After the CAS the merge is complete:
no recovery step follows the publication. The merge-input tags are then
released, and `cleanup` releases any that are left.

## Outcomes

The engine returns `MergeResult { outcome, commit, plans }`. `MergeOutcome` is one of:

- `AlreadyUpToDate` — source adds no target-visible change;
- `FastForward` — the target's state equals the merge base's: equal
  `schema_contract` and `same_manifest_state` for every table
  (`same_graph_state`). A target head that is the base needs no comparison
  (`head_is_base`). Every publishing merge, a fast forward included, writes its
  own commit, so after a fast forward the target head is no longer the base of
  the next merge from the same source, and the state comparison decides it.
  The comparison is by registration, so it can answer `Merged` when an earlier
  fast forward left main on its own registration for a table: after an empty
  source delta (see Publication and recovery), or for a source table on a
  pre-v11 fork, whose delta main applies at a new version of its own lineage;
- `Merged` — a productive three-way merge publishes a new graph commit.

Both publishing outcomes carry their own `GraphCommit`; `AlreadyUpToDate`
carries `None`, and a dry run reports its outcome with `commit: None`. Return this value through the server and CLI without rereading
HEAD or history: a concurrent writer may have advanced the target already.
Optional source deletion is a subsequent action with its own authorization and
structured error; it cannot replace the successful merge receipt. See
[Exact merge receipts](../rfcs/2026-09-30-exact-merge-receipts.md).

## Owners

- `crates/omnigraph/src/exec/merge.rs` — classification and execution.
- `crates/omnigraph/tests/integration/merge_truth_table.rs` — operation-pair semantics.
- `crates/omnigraph/tests/integration/merge_fast_forward.rs` — pointer/proven-insert routes
  and bounded fallback, and the validation key budget: wide non-key columns
  sweep through (`branch_merge_validation_streams_wide_non_key_columns_issue_1427`)
  while keys past 32 MiB refuse before the first effect
  (`branch_merge_validation_delta_is_aggregate_bounded_pre_arm`).
- `crates/omnigraph/src/validate/load.rs` — the judge's sweep (`Sweep`) the merge
  streams its delta through; `table_store.rs` owns the bytes it charges and
  the copies it keeps
  (`column_logical_bytes_count_values_not_their_buffers_issue_1427`); in
  `exec/merge.rs`, `staged_publication_copies_no_bytes_a_null_spans_issue_1427`
  owns the publication rebuild. The `.gqt` cases
  `issue_1427_three_way_merge_past_validation_budget.gqt`,
  `issue_1427_wide_row_merges_on_the_proven_insert_route.gqt`,
  `issue_1427_merge_rows_sharing_a_fragment_with_nulls.gqt` and
  `issue_1427_merge_in_stages_past_validation_key_limit.gqt` own the merge's
  observable validation limit on both routes and the staged recovery.
- `crates/omnigraph/tests/integration/branching.rs` — branch identity and Blob behavior.
- `crates/omnigraph/tests/integration/merge_cost.rs` — delta scope and manifest-history
  cost contracts, not semantics.
- `crates/omnigraph-core/src/instrumentation.rs` — route and timing probes.

See [writes.md](writes.md), [recovery.md](recovery.md), and
[RFC 0023](../rfcs/0023-key-conflict-fencing.md).

---
rfc: "2026-12-23-relocated-cluster-and-graph-roots"
title: "Relocated cluster and graph roots"
track: maintainer
status: accepted
implementation: in-progress
authors:
  - Andrew Altshuler (@aaltshuler)
  - Ragnor Comerford (@ragnorc)
created: 2026-12-23
updated: 2026-12-24
discussion: "https://github.com/ModernRelay/omnigraph/issues/1233"
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Relocated cluster and graph roots

Contract: changes Boundary, Copies; keeps E4, E7, `reclaim:1`

## Summary

A cluster root that is copied whole, while nothing writes to it, opens at its
new location and serves every graph with every branch, tag and retained
snapshot. A standalone graph root does the same. The process reads only
objects under the root it opened. When an object that the opened version needs
is missing it refuses, and it never reads the object at the old location.

Opening a copy can silently select the wrong version. The copy or restore job
must account for every object. Before admitting traffic or graph writes, the
operator also checks that every ready branch opens at its expected commit
and every unfinished branch remains in the same state.

One stored fact prevents this today. Lance records the absolute address of the
source branch in every named branch, and reads inherited files there.
Omnigraph will derive that address from the opened root, in memory, after
every open and checkout. No stored byte, storage format or Lance code changes.

Registering a graph root under a different cluster is adoption. It stays
unsupported here and belongs to
[#1451](https://github.com/ModernRelay/omnigraph/issues/1451).

## Motivation

Restoring a backup to a new bucket, moving a cluster to another bucket and
renaming a local directory are the same operation: a whole-root copy opened
somewhere else. The ledger supports it since
[#1600](https://github.com/ModernRelay/omnigraph/pull/1600), which records
each graph root by name. Named branches do not. On main at `53a453544`, a
moved graph with named branches fails in three ways:

- **A branch cannot be read** once the old location is gone. Two of five
  branches opened: `main`, and a branch whose own last write had rewritten its
  catalog.
- **A branch silently reads the old location** while that is still reachable.
  A copy with an inherited file missing returned the original's rows with no
  error. A command addressed to one root answered from another.
- **`cleanup` can destroy data** while the old location is reachable. It keeps a
  deleted branch's files while a live child still needs them, and finds them by
  the stored address. At a new path nothing matched, so it deleted them from the
  copy. The child then depended on the original for good.

The rule itself comes from
[#1234](https://github.com/ModernRelay/omnigraph/pull/1234), which proposes it
for one graph root. This RFC widens it to a whole cluster and changes how it
treats tables and `cleanup`. It replaces that proposal, which was never merged.

This needs an RFC and not only a fix. It decides when Omnigraph may override
an address Lance stored, and it adds a promise about backups that every later
storage change must keep.

## User and operational behavior

### What is supported

A ***whole-root copy*** is every object under a root, at the same relative
paths, copied while no process writes there, and nothing else at the
destination. For a cluster that includes `__cluster/` and `graphs/`.

| Move | Result |
|---|---|
| Whole cluster root, same kind of backend | Supported |
| Standalone graph root, same kind of backend | Supported |
| Restore at the original location | Supported. Steps 4 to 6 below apply here too |
| One graph root placed under a different cluster | Unsupported: adoption, #1451 |
| Local to S3, or S3 to Azure | Unsupported: export and load |
| A copy taken while a writer runs, or a partial copy | Unsupported |
| A copy into a destination that still holds other objects | Unsupported, unless it is made an exact mirror first |
| A shallow clone's own root, without its base | Unsupported: it is not a whole root |

This targets 0.19. Every cluster that uses it runs that release or a later one, so
the design has no rule for earlier releases or storage formats.

The same kind of backend means local to local, S3 to S3 or Azure to Azure,
under any path, prefix, bucket or container that does not overlap an applied
external Blob base ([step 1](#moving-a-cluster)). Azure writes remain a preview.

At the new location a cluster or graph:

- answers every read as the original did when it was copied, on every live
  branch, tag and retained snapshot, and in commit history, the change feed and
  `fingerprint`;
- accepts writes, branch creates, merges, `optimize` and `cleanup`, whose
  effects stay under the new root;
- accepts deployments, once the configuration no longer names the old root.

It needs no access to the old location and never uses it.

### Moving a cluster

1. **Choose an empty destination.** It must not overlap a `server_safe` base in
   the applied `external_blobs` of any graph. A base at `s3://b/files/` rules out
   the root `s3://b/files/db/`. At such a root the server quarantines the graph
   although the copy is complete.
2. **Finish any outstanding deployment.**
3. **Stop the server and every other writer.** On Azure only the server can
   list branches. Block new writes, drain outstanding writes and capture the
   branch inventory from step 4 before stopping the server and settling the
   old root's lease.
4. **Record both source inventories.** Keep them outside the root. For a backup,
   save both at the backup point. Stop if either is unavailable.
   - **Branches.** Record every graph in the applied cluster ledger. For each,
     run `branch list --detailed --json` and record each branch's name, state
     and, when ready, head commit ID. [Validate the listing](#checking-the-move).
   - **Files.** Record every file or object under the stopped root by relative
     key, including `__cluster/` and `graphs/` for a cluster. Reuse the copy
     job's source listing, keeping it separate from its successful transfers.
5. **Copy the whole root.** Before unlocking the new root or starting its server,
   verify that the copy or restore job transferred every key in the file
   inventory. If a previous attempt left files behind, start with an empty
   destination or verify an exact mirror with the same keys and content
   checksums and no extra key. Use checksums collected in transit to avoid a
   second read.
6. **Compare the branch inventories.** Read and validate the destination
   independently. Require the same graphs, branch names and states. Compare
   head commit IDs for each ready branch. On Azure, do this through the new
   server after step 9, with client traffic and graph writes still blocked.
   A standalone graph uses the same checks for that one graph.
7. **Issue new trust files.** The server refuses to start when the
   `canonical_root` of a `--data-token-trust` or `--oidc-identity-trust` file is
   not the new root. Write new files for the same access policy. Do not reuse a
   `--bootstrap-handoff` receipt; it names the old root and is only for the first
   process.
8. **Keep the original stopped.** Both copies have the same cluster and graph
   identities, and nothing detects that both are running.
9. **Start the server** at the new root.
10. **Update `storage:`** in `cluster.yaml`, if it is set, before the next
    deployment. A deployment that names another root is refused, as today.

Keeping the original stopped is the operator's duty. Omnigraph cannot see a
second root, and this RFC adds no fence between them.

### Checking the move

Each listing must include `main`. The names in `branches` and `details` must
match exactly, without duplicates. Use an identity with read access to every
branch of every graph. If policy hides a detail entry, stop even if both
listings omit it.

Match branches by name. Both sides must satisfy the same row below. An omitted
`retirement_pending` means false. Only the ready row is valid for `main`.

| Branch state | Detail on both sides |
|---|---|
| Ready | Same nonempty `head.graph_commit_id` and `retirement_pending` false |
| Not ready | `head` absent and `retirement_pending` false |
| Retirement pending | `head` absent and `retirement_pending` true |

A crash can interrupt a [branch create or delete](../adr/2026-11-19-branch-row-in-the-catalog.md).
Preserve that state through the move. The original server stays stopped.
After the move, `branch delete` on the new server can remove a branch that
never became ready or finish a pending retirement.

Opening a branch selects the newest manifest it finds. A leftover or missing
manifest that changes the visible commit shows up in the head comparison.
A writer claim publishes a new manifest without moving the head. If the copy
omits that manifest, the heads still match. Step 5 must catch the missing key
before the new server claims `main`. Neither check walks commit history.

**The copied lock.** `__cluster/lock.json` is copied too, and today's rules apply
to the copy:

| Backend | After a clean stop | After a crash |
|---|---|---|
| Local | Released | Held: `force-unlock` with its exact ID |
| S3 | Released | Held by the old server; a new server takes over when its lease runs out |
| Azure | **Held**: the server keeps it on purpose | Held |

On Azure the held copy needs `force-unlock` with its exact ID, inside the
admission wrapper for the new root. A lock kept by a direct command needs
`force-unlock` on every backend.

**The Azure lease** is separate from that lock. It is on a Blob outside the root,
chosen by the root's address, so it is not copied and the new root gets its own.
A clean stop releases it. After a crash it stays locked. Settle it at the old root
with the [recovery procedure](../../deploy/azure/README.md#recovering-a-stranded-infinite-lease),
which proves that the old writer is gone, before the copy.

**An outstanding deployment.** Its stored input names the root that accepted
it. A copy taken before it settled does not start: serving is refused with
`cluster_deployment_outstanding`, and reconciling at the copy with
`deployment_root_mismatch`. Both refusals exist today and stay. Settle it at
the original root, then copy.

### Refusals

- A missing object that the opened version needs fails with the existing
  `NotFound` storage failure. The message names the path under the opened root.
  If the newest manifest is missing, an older version can still open. Apply
  [both move checks](#checking-the-move) even when opening succeeds.
- A dataset the graph reads that has an address this design does not recognize
  fails with a `Permanent` storage failure, before any file is read through it.
  The message names the dataset and the base, says that Omnigraph refused it,
  and does not carry Lance's request to report a Lance bug.

## Design

### What records a location

This table is the design's inventory. A new stored location must be added to
it with an owner.

| Stored location | Written by | At a new root |
|---|---|---|
| `BasePath` in a branch's `__manifest` | Lance `create_branch`, `create_branch_tree` | **Derived from the opened root (this RFC)** |
| `BasePath` in a table | Another tool. Omnigraph never branches a table | Refused in a table the graph reads; [kept by `cleanup`](#cleanup) in a branch it does not own |
| `manifest_path` of a table pin | Omnigraph | Already rebuilt from the opened root (`full_manifest_object_store_path`) |
| Applied graph roots in the ledger | Omnigraph | Already names, resolved under the ledger's root (#1600) |
| Input of an outstanding deployment | Omnigraph | Keeps its root and is refused elsewhere |
| `storage:` in `cluster.yaml` | The operator | Compared with the selected root; a mismatch is refused |
| Stored ETags | Omnigraph and Lance | A copy can change them. Ordinary reads do not compare them, but two checks do: see [Tables that were never written](#tables-that-were-never-written) |
| `canonical_root` in the server's trust files | The operator | Compared with the opened root; a mismatch stops the server |
| `canonical_root` in a bootstrap receipt | Omnigraph | Refused elsewhere; only the first process uses it |
| Azure admission lease | The admission wrapper | Outside the root, one for each root address; not copied |
| External Blob URIs and bases | The user | Absolute by contract, unchanged. A `server_safe` base must not overlap the new root |

### Inherited Lance behavior

Lance 15.0.0. Both clone sites, `Dataset::create_branch` and
`lance_clone::create_branch_tree`, commit `Operation::Clone` with the source
branch's absolute URI:

- `shallow_clone` stores that URI as a `BasePath` that is a dataset root and is
  named for the source branch, with no name or `main` for main. It copies the
  source's own bases forward.
- An inherited data, deletion or index file has a `base_id`. Its path is
  computed from `Dataset::manifest.base_paths` on every call.
- Its store is opened from the base's URI on first use and kept in a cache that
  clones of the handle share. Replacing the manifest does not clear the cache.
  `Dataset::with_object_store` returns a handle with an empty one.
- `BranchLocation::find_main` and `find_branch(name)` derive every branch
  location of a dataset from the location it was opened at.

### The rule

Let `M` be the main location of an opened `__manifest`. One of its bases is
***internal*** when it is a dataset root and its recorded path ends with the
suffix its own name selects: `/__manifest` for main, or
`/__manifest/tree/<name>` for a branch.

After every open and checkout of a dataset the graph reads:

1. Replace the path of each internal base with `M.find_branch(name)`. Do it in
   a copy of the manifest, on a handle with an empty store cache, before any
   base is used. A handle whose bases already name the opened root is returned
   unchanged.
2. Refuse the handle if any other base remains.

Only `__manifest` can have an internal base. Omnigraph never branches a table, so
a table the graph reads has no base, and one that has a base is refused.

Before the comparison a recorded path loses its query string and trailing `/`,
and on Windows `\` reads as `/`.

**Why the empty cache is part of the rule.** With the old cache, a handle would
compute the new path and read it from the old bucket.

**Why refuse and not guess.** Omnigraph and Lance write the name and the path
together. When they disagree, another writer or damage is the cause, and
invariant 8 requires a loud failure.

**Why the suffix is enough here.** The stored fields cannot tell a branch of the
same dataset from an outside clone with the same name and path shape. Lance must
support both, so its own fix needs a format change and was closed
([lance#10705](https://github.com/lance-format/lance/pull/10705)). Omnigraph can
tell because it controls every writer of `__manifest`. The guards below are therefore
part of the design. An unexpected base with exactly this shape is rebound, and
the read still stays under the opened root.

### One door

The rule is one function in `omnigraph-core` (`branch_base`). It runs in the
dataset opener, in the one checkout function that replaces every bare Lance
checkout, and on the result of both clone sites. `forbidden_apis.rs` refuses,
in production code:

- a bare `checkout_branch`, `checkout_version`, `checkout_latest` or
  `checkout_tag`, except the one below;
- a third clone site, and every Lance API that adds a base (`add_bases`,
  `initial_bases`, `target_bases`, `target_base_names_or_paths`);
- a read of `base_paths`, or a write of `Dataset::manifest`, outside the module.

`has_external_base_paths` and the benchmark's `relocation_self_contained` ask
the module too. Today they call every branched graph not relocatable.

### Cleanup

`cleanup` uses recorded addresses to decide what to keep, so it needs the rule
most:

- **Deleted graph branches.** `collect_manifest_trees` follows the bases of kept
  branches to the trees they need. It checks out through the door, so it finds
  them at the new location.
- **Table branches the graph does not own.** `cleanup` promises to keep them and
  the files they borrow (`reclaim:1`). The graph never reads their rows, so the
  refusal must not apply: one unfamiliar base would stop cleanup for the whole
  graph. `protect_native_branches` uses the one permitted bare checkout, and
  **never rebinds a base there**. The suffix rule is safe only because Omnigraph
  controls every writer of `__manifest`, and nobody controls these branches. A
  local path that ends like the `Person` table can be a link to `Author`, and
  protecting only `Person` would let cleanup delete a file that is still
  borrowed. So cleanup keeps every table file unless the recorded address is
  already this table at its opened location. That is today's rule for local
  paths, extended to object stores.

  The cost: in a moved graph with such a branch, cleanup still removes old table
  versions but frees no table data files until the branch is removed. The
  maintenance guide already says this for a local link.

### Tables that were never written

The catalog records a table version with the UUID of the transaction that wrote
it, and a copy keeps that UUID. One version has none: the empty version 1 that
creating a type makes. It is recorded with its ETag. Local files, Azure and S3
with KMS encryption give a copied object a new ETag.

Ordinary reads ignore the ETag, but `fingerprint` and a managed Blob read compare
it. A moved graph with one type that was never written therefore reads correctly
but cannot be fingerprinted.

Both checks will verify that version by its content instead of its ETag:

- it is version 1 at the table's own path, which contains the table's
  incarnation;
- the catalog records no rows for it, and the manifest has no fragments and no
  bases;
- its columns are the ones the accepted schema declares, compared by their
  stable property IDs.

A manifest that passes has nothing else a read could return. Any other version
without a UUID is refused.

### What new versions record

The rule writes nothing. A later publish from a rebound handle records the new
address, and one whose handle does not hold the read version copies the
recorded address forward. A new branch records the new address for its direct
source and copies its ancestors' addresses. The rule handles all of these, so
a root can move any number of times.

## Invariants

- **1, respect the substrate.** Lance's
  [layout guide](https://lance.org/format/table/layout/) says to update
  `base_paths` when porting such a dataset. This does that step in memory.
- **2 to 5, publication and recovery.** No write or recovery protocol changes.
- **3, one coherent view, and 12, one source of truth.** Stronger. A read cannot
  combine two roots, and the opened location replaces a second stored copy of
  itself.
- **6, identity.** A copy keeps its identities. The rule derives a location and
  never an identity, an owner or whether a branch is live.
- **8, integrity failures are loud.** An unrecognized base is refused.

"Adoption and missing-root recreation remain unsupported" still holds: a moved
cluster has its own ledger and adopts nothing. No deny-list item applies.

## Compatibility and reversibility

- **Stored bytes and formats** do not change. Reverting needs no migration and
  brings back today's failures, the cleanup loss included.
- **At the original location** nothing changes for a graph whose bases have the
  expected shape. A graph with another base would stop opening, with an error that
  names the base. No known writer makes one.

## Alternatives

| Approach | Why not |
|---|---|
| Document that a backup must return to its original path | Leaves the silent read and the cleanup loss, and a lost bucket name cannot always be restored |
| Support a single graph only, as #1234 proposes | The ledger already moves. Excluding clusters leaves out the supported way to run Omnigraph |
| Refuse to open a moved graph that has named branches | Safe, but recovery then loses branches or waits for a rewrite |
| A `relocate` command that rewrites addresses | Retained history keeps the old ones, so the reader rule is needed anyway. It adds a commit per branch and a step that can be interrupted |
| Store relative addresses | Lance defines the field as absolute. It needs a Lance format change |
| Wait for Lance | Their fix was closed on 2026-12-11: the stored fields are ambiguous for Lance, so it needs a format change |
| Redirect in the object-store layer | Local reads bypass it, and two copies in one process need opposite redirects |
| Let a copy finish an outstanding deployment | It would rebind accepted create and delete effects to another root while the original might still run them. That belongs to the deployment protocol, in its own RFC |
| Record the expected heads in the cluster and check them at start | The ledger does not see graph commits, so every commit would need a second write there. The operator can compare the heads once, at the move |
| Ignore a changed ETag without checking the content | Hides a manifest that really was replaced |
| Give a copy a new cluster identity | Breaks clients, receipts and links that name the cluster, and does not stop the original |

## Evidence and tests

Gathered on 2026-12-23 by a throwaway port of the rule to main `53a453544` with
Lance 15.0.0, one build with the rule switched on and off. S3 is the RustFS
image that CI uses.

| Case | Without the rule | With the rule |
|---|---|---|
| **Real server on a cluster moved to a second bucket and prefix, first one emptied** | 2 of 5 branches read | 5 of 5 |
| The same cluster after writes, a new branch, a deployment, `cleanup` and a restart | 2 of 6 branches correct | 6 of 6 |
| The same move after the first server was killed | not run | 6 of 6; started after the copied lease ran out |
| One graph moved on local disk, and to another bucket with the same or new keys | 2 of 5 branches read | 5 of 5 |
| `cleanup` at a new path, original reachable: files of a deleted parent a child needs | deleted | kept |
| Copy missing an inherited file, original reachable | 4 rows from the original | refused |
| Four writers on one moved branch | 0 of 16 writes | 16 of 16 |
| Shallow clone of a moved graph, original gone | 2 of 5 branches read | 5 of 5 |

A second round on 2026-12-24 tested three gaps that the review of this RFC found:

| Case | Before | With the text above |
|---|---|---|
| `fingerprint` of a graph with an unwritten type, copied on local disk: head and a retained snapshot | refused, while reads worked | equal to the original |
| The same, with another table's empty version 1 put in its place | refused | refused |
| `cleanup` with a table branch whose base is a link that ends like its own table but points to another | file deleted by this RFC's first text, kept on main | kept |
| Backup at N copied over a destination with a later commit at N+1 | opened N+1, no error | the heads differ |
| Copy missing the newest commit on each branch | opened N−1, no error | the heads differ |

On RustFS the copy kept its ETags, so `fingerprint` already worked there.

The suites ran once more with the final rules on, including the refusal of every
table that has a base. All 731 engine integration tests and 208 cluster tests
passed, and so did the move of one graph on local disk. Of the unit tests, 567 of
570 passed in the engine and 260 of 265 in the catalog. The other eight build by
hand what no current writer makes: seven a table branch, one a written table
version without its UUID. The implementation removes or changes them.

A deployment that still named the old bucket was refused.

Required of the implementation, extending existing owners:

- **The moved cluster** in `cli_cluster_e2e.rs`, on two RustFS buckets, with a
  clean stop and a killed server. CI creates one bucket today and needs a second.
- **The moved cluster in one process**: extend
  `a_relocated_cluster_resolves_serves_and_deploys_at_its_new_root` with named
  branches, and check that an outstanding deployment is refused at a copy.
- **The moved graph** in `integration/branching.rs` and `s3_storage.rs`: an
  unwritten branch, a child of a written branch, a child of a deleted branch, a
  tag, a retained snapshot, and a missing object.
- **Cleanup** in `integration/maintenance.rs` and `borrowed_origin_tests`: a moved
  root with the original present; a tagged table branch from another tool with an
  unfamiliar base; and one whose base ends like its own table, with the name
  `main`, but is a link to another table, with the old root inaccessible.
- **Tables that were never written**: after a move that changes ETags,
  `fingerprint` of a graph with an unwritten type equals the original at the
  head and at a retained snapshot, on a cold open. Another table's version 1 in
  its place is refused.
- **Interrupted branches.** Move an S3 cluster with a branch in each unfinished
  state. Keep the source stopped. Check both states survive and `branch delete`
  settles each on the destination. Refuse every mismatch between the three states.
- **Incomplete inventories.** Refuse missing, extra or duplicate details on
  either side, even when policy hides the same entry on both. Refuse a missing
  or unfinished `main`. Refuse a missing source file inventory or branch inventory.
- **The wrong copy.** On `main` and a named branch, add or omit a version that
  moves the head and verify that the head comparison fails. Then omit a manifest
  that only claimed the writer epoch. The heads still match and the transfer
  check must fail before startup.
- **Startup at the new root**: a graph whose external Blob base overlaps the new
  root is quarantined and the others are served; the source's trust files are
  refused; new files admit an authenticated read.
- **The store cache**: a handle that opened a base at the old bucket does not
  read through it after the rule.
- **A table with a base** is refused.
- **Guards**: `forbidden_apis.rs` and `lance_surface_guards.rs`, as above.
- **Azurite**: another prefix and another container. Exercise the wrapped unlock
  and the served inventory checks on both sides of shutdown. Refuse a move
  without the source inventory.

The implementation, #1794, runs the moved cluster in CI on two RustFS buckets, after
a clean stop and after a killed server, and on two Azurite containers
([run of `bbc3c0d96`](https://github.com/ModernRelay/omnigraph/actions/runs/51665593236)).
Three items above are not tested as written. Interrupted branches move with one graph,
not with a cluster. No command refuses an incomplete inventory: the comparison is an
operator step in the guide, and only the test of the moved cluster checks its own
listings for it. The Azurite move does not use the admission wrapper.

Not tested yet: live Azure, and S3 with KMS encryption.

Reviewed in Lance 15.0.0: `dataset.rs`, `dataset/branch_location.rs`,
`io/commit.rs` and its conflict resolver, `dataset/optimize`, and `BasePath` and
`shallow_clone` in `lance-table`.

## Rollout

1. **Accept this RFC.** Done on 2026-12-24, together with its README entry.
2. **Merge the implementation**,
   [#1794](https://github.com/ModernRelay/omnigraph/pull/1794). It replaces the
   draft [#1235](https://github.com/ModernRelay/omnigraph/pull/1235) and keeps its
   rule and store-cache limit. The same pull request changes the Copies statement in
   `docs/dev/contract.md`, adds the row to `docs/dev/lance-fences.md`, corrects
   `docs/dev/control-plane.md`, and adds
   [the move steps](../user/operations/move-a-root.md) as one operator guide, linked
   from the storage, cluster, deployment and maintenance guides.
3. **Release it in 0.19.**
4. **Replace this RFC with its ADR** when the work is finished. No accepted
   decision has to change: ADR 0006 already calls moving a cluster a migration
   with writers stopped, and this RFC defines that migration.

The lance-fences row, for the next Lance update: a branch records its source's
absolute URI, inherited files are read through it, and a used base keeps its
store. A `lance_surface_guards.rs` test pins the stock behavior and fails when
Lance changes it. Drop the rule with the storage format that adopts relative
addresses.

## Unresolved questions

None block acceptance.

## Decision log

- 2026-12-23: Drafted around the whole-cluster move, after a review of #1234
  against main and Lance 15. The rule, the store-cache limit and the record of
  what new versions write come from that proposal. The differences:
  - A whole cluster root is supported. #1234 calls a cluster root at a new
    location adoption; here only placing one graph under another cluster is.
  - `cleanup` keeps table branches the graph does not own when it meets an
    unfamiliar base. #1234 refuses every such base.
  - A table with a base is refused. #1234 rebinds it.
  - The gate is a second-bucket cluster test. #1234 names the predecessor journey,
    whose jobs were removed with #1735.
- 2026-12-24: Changed after review:
  - Record both the file and branch inventories. Check every file before
    unlocking the new root or starting its server. Preserve matching interrupted
    branch states and require matching heads on ready branches.
  - `cleanup` no longer follows a base of a table branch the graph does not own,
    whatever its suffix. The first text resolved it under the opened root, which
    could delete a borrowed file.
  - The empty first version of a table is verified by its content and not by its
    ETag. The first text said that no read depends on an ETag.
  - The move steps cover external Blob bases, trust files and Azure admission.
  - The design targets 0.19 only. The rules for table versions from before storage
    format v11, the warning about earlier releases and the scan of existing
    clusters are gone.
- 2026-12-24: Accepted. It replaces the unmerged proposal in #1234.

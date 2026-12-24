---
rfc: "2026-12-23-relocated-cluster-and-graph-roots"
title: "Relocated cluster and graph roots"
track: maintainer
status: draft
implementation: not-started
authors:
  - Andrew Altshuler (@aaltshuler)
  - Ragnor Comerford (@ragnorc)
created: 2026-12-23
updated: 2026-12-24
discussion: "https://github.com/ModernRelay/omnigraph/issues/1233"
supersedes: []
superseded_by: []
blocked_on:
  - "A cluster moved to a second S3 bucket, with the first one emptied, is served, written, deployed to and cleaned in CI on the implementation pull request"
  - "A read-only scan of the maintainers' clusters finds no base that this design refuses, and no linear table pin that holds rows"
---

# RFC: Relocated cluster and graph roots

Contract: changes Boundary, Copies; keeps E4, E7, `reclaim:1`

## Summary

A cluster root that is copied whole, while nothing writes to it, opens at its
new location and serves every graph with every branch, tag and retained
snapshot. A standalone graph root does the same. The process reads only
objects under the root it opened. When an object that the opened version needs
is missing it refuses, and it never reads the object at the old location.

Opening a copy does not prove that it is the intended copy: a leftover or
missing newest version opens without an error. The move therefore compares the
branch heads before the first write.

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
treats tables and `cleanup`. The two overlap, so at most one should be accepted.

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
3. **Stop the server and every other writer.** On Azure, also settle the old
   root's lease.
4. **Record what must arrive:** the graphs of the cluster, and for each graph the
   branches and their head commits (`branch list --detailed`). Read them from the
   stopped source. Azure has no direct read, so there read them from the server
   after the last write, before it stops. For a backup, record them when it is
   taken and keep them with it.
5. **Copy the whole root.** If an earlier attempt left objects at the destination,
   delete them first, or prove that the result is an exact mirror: the same keys
   and checksums, and no extra key.
6. **Compare before any write.** Read the same list at the new root, with a release
   that has this rule. Stop if a graph, a branch or a head differs. This reads one
   head for each branch and scans no history. On Azure, read them from the new
   server after step 9, before it gets client traffic.
7. **Issue new trust files.** The server refuses to start when the
   `canonical_root` of a `--data-token-trust` or `--oidc-identity-trust` file is
   not the new root. Write new files for the same access policy. Do not reuse a
   `--bootstrap-handoff` receipt; it names the old root and is only for the first
   process.
8. **Keep the original stopped.** Both copies have the same cluster and graph
   identities, and nothing detects that both are running.
9. **Start the server** at the new root, with a release that has this rule.
10. **Update `storage:`** in `cluster.yaml`, if it is set, before the next
    deployment. A deployment that names another root is refused, as today.

Keeping the original stopped is the operator's duty. Omnigraph cannot see a
second root, and this RFC adds no fence between them.

**Why compare heads.** Opening a branch selects the newest version it finds. Say
the backup ends at version N. If an earlier restore left N+1 at the destination,
copying every object still opens N+1. If the copy lacks N, it opens N−1. Neither
is an error, because every object the opened version needs is there.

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
  A missing newest version is not such an object; only the head comparison finds
  it.
- A dataset the graph reads that has an address this design does not recognize
  fails with a `Permanent` storage failure, before any file is read through it.
  The message names the dataset and the base, says that Omnigraph refused it,
  and does not carry Lance's request to report a Lance bug.

### Older releases

**Open a moved root only with a release that has this rule, read-only tools
included.** While the original is reachable, an older release can return rows from
it with no error. A successful read therefore does not prove that the copy is
complete or that it was read. Once the original is gone, those reads fail.

**Above all, never run `cleanup` there with an older release.** While the original
is reachable and the path has changed, it can permanently delete files a live
branch needs, and this rule cannot bring them back. With the original gone it
stopped with an error before deleting. A move that changed only the bucket kept
the files, because the comparison leaves out the bucket. Do not rely on either.

## Design

### What records a location

This table is the design's inventory. A new stored location must be added to
it with an owner.

| Stored location | Written by | At a new root |
|---|---|---|
| `BasePath` in a branch's `__manifest` | Lance `create_branch`, `create_branch_tree` | **Derived from the opened root (this RFC)** |
| `BasePath` in a table | A table fork from before storage format v11, or another tool | Refused, or kept by `cleanup`; see below |
| `manifest_path` of a table pin | Omnigraph | Already rebuilt from the opened root (`full_manifest_object_store_path`) |
| Applied graph roots in the ledger | Omnigraph | Already names, resolved under the ledger's root (#1600) |
| Input of an outstanding deployment | Omnigraph | Keeps its root and is refused elsewhere |
| `storage:` in `cluster.yaml` | The operator | Compared with the selected root; a mismatch is refused |
| Stored ETags | Omnigraph and Lance | A copy can change them. Ordinary reads do not compare them, but three checks do: see [Linear table pins](#linear-table-pins) |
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

A table is never rebound. A table whose bases already name the opened root opens
as today, and any other table base is refused
([why](#table-forks-from-before-storage-format-v11)).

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

### Linear table pins

A table version is recorded in one of two ways. A ***staged pin*** holds the
UUID of the transaction that wrote it, which a copy keeps. A ***linear pin***
holds only a version and an ETag. Local files, Azure and S3 with KMS encryption
give a copied object a new ETag.

Ordinary reads ignore it. Three checks compare it and refuse the table when it
differs: `fingerprint`, a managed Blob read, and the change feed when it reads a
table fork. A moved graph with one type that was never written therefore reads
correctly but cannot be fingerprinted.

Current releases write a linear pin only for the empty table they create, at
version 1. Every later write is staged. For that pin the manifest can prove
itself. When the ETag differs, the checks accept it if all of this holds:

- it is version 1 at the table's own path, which contains the table's
  incarnation;
- the pin records no rows, and the manifest has no fragments and no bases;
- its columns are the ones the accepted schema declares, compared by their
  stable property IDs.

A manifest that passes has nothing else a read could return. Any other manifest
is still refused.

A linear pin that holds rows can exist only in a graph upgraded in place from
before storage format v11, whose upgrade step made the last such pins. Nothing in
it proves a copied manifest, so after a move with a changed ETag these three
checks keep refusing that table. Ordinary reads work, and the next write or
`optimize` that rewrites the table gives its head a staged pin. The scan in
`blocked_on` looks for such pins.

### Table forks from before storage format v11

Current releases never fork a table. A graph that was upgraded in place may
still have a table fork, and that table has bases. At the location the fork
records, nothing changes. At any other location the table is refused, and
`cleanup` with it, so nothing is deleted.

Rebinding these tables would serve reads. It would not cover writes: Lance's
conflict resolution, compaction and index code reopen a table by version and
would use the recorded address again. `__manifest` does not take those paths,
because its publishes are strict and never rebased.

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
  expected shape. A graph with another base would stop opening. No known writer
  makes one, and the scan in `blocked_on` checks that before the release.
- **Mixed releases.** A root that moved and was then written has both old and
  new addresses. An older release reads some of its branches correctly. On the
  others it fails, or, while the old location is reachable, returns that
  location's rows with no error.

## Alternatives

| Approach | Why not |
|---|---|
| Document that a backup must return to its original path | Leaves the silent read and the cleanup loss, and a lost bucket name cannot always be restored |
| Support a single graph only, as #1234 proposes | The ledger already moves. Excluding clusters leaves out the supported way to run Omnigraph |
| Refuse to open a moved graph that has named branches | Safe, but recovery then loses branches or waits for a rewrite |
| A `relocate` command that rewrites addresses | Retained history keeps the old ones, so the reader rule is needed anyway. It adds a commit per branch and a step that can be interrupted |
| Store relative addresses | Lance defines the field as absolute. It needs a Lance format change, and existing graphs still need the rule |
| Wait for Lance | Their fix was closed on 2026-12-11: the stored fields are ambiguous for Lance, so it needs a format change, and existing graphs would still need this rule |
| Redirect in the object-store layer | Local reads bypass it, and two copies in one process need opposite redirects |
| Let a copy finish an outstanding deployment | It would rebind accepted create and delete effects to another root while the original might still run them. That belongs to the deployment protocol, in its own RFC |
| Record the expected heads in the cluster and check them at start | The ledger does not see graph commits, so every commit would need a second write there. The operator can compare the heads once, at the move |
| Accept any copied manifest whose ETag changed | Hides a manifest that really was replaced |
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
| Backup at N copied over a destination that held N+1 | opened N+1, no error | the heads differ |
| Copy without the newest version of each branch | opened N−1, no error | the heads differ |

On RustFS the copy kept its ETags, so `fingerprint` already worked there. With
both changes on, the engine suites passed again (570 and 731 tests), and so did
the move of one graph on local disk and to another bucket.

A deployment that still named the old bucket was refused. The existing suites
passed with the rule on: engine unit 570, engine integration 731, catalog 265 and
cluster 208 tests.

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
- **Linear pins**: after a move that changes ETags, `fingerprint` of a graph with an
  unwritten type equals the original at the head and at a retained snapshot, on a
  cold open. Another table's version 1 in its place is refused.
- **The wrong copy**: a leftover newer version and a missing newest version, on
  `main` and on a named branch, both show up in the head comparison.
- **Startup at the new root**: a graph whose external Blob base overlaps the new
  root is quarantined and the others are served; the source's trust files are
  refused; new files admit an authenticated read.
- **The store cache**: a handle that opened a base at the old bucket does not
  read through it after the rule.
- **A moved table fork** is refused, and `cleanup` deletes nothing.
- **Guards**: `forbidden_apis.rs` and `lance_surface_guards.rs`, as above.
- **Azurite**: another prefix and another container.

Not tested yet: Azure, S3 with KMS encryption, a graph written by the released
0.18.0 binary, a table fork from before v11, and the refusal that replaces the
current table behavior.

Reviewed in Lance 15.0.0: `dataset.rs`, `dataset/branch_location.rs`,
`io/commit.rs` and its conflict resolver, `dataset/optimize`, and `BasePath` and
`shallow_clone` in `lance-table`.

## Rollout

1. **Accept this RFC.** The table entry in the README changes with it.
2. **Update and merge the implementation**, draft
   [#1235](https://github.com/ModernRelay/omnigraph/pull/1235). Its
   `branch_base` module works unchanged on Lance 15; the callers need porting,
   and the table, cleanup and linear-pin rules above are new. The same pull
   request changes the Copies statement in `docs/dev/contract.md`, adds the row
   to `docs/dev/lance-fences.md`, corrects `docs/dev/control-plane.md`, and adds
   the move steps and the warnings about older releases to the storage, cluster,
   deployment and maintenance guides.
3. **Run the scan** over the maintainers' clusters, then release.
4. **Replace this RFC with its ADR** when the work is finished. No accepted
   decision has to change: ADR 0006 already calls moving a cluster a migration
   with writers stopped, and this RFC defines that migration.

The lance-fences row, for the next Lance update: a branch records its source's
absolute URI, inherited files are read through it, and a used base keeps its
store. A `lance_surface_guards.rs` test pins the stock behavior and fails when
Lance changes it. When Lance records relative addresses, drop the rule for new
bytes and keep it for existing ones.

## Unresolved questions

None block acceptance.

## Decision log

- 2026-12-23: Drafted around the whole-cluster move, after a review of #1234
  against main and Lance 15. The rule, the store-cache limit and the record of
  what new versions write come from that proposal. The differences:
  - A whole cluster root is supported. #1234 calls a cluster root at a new
    location adoption; here only placing one graph under another cluster is.
  - An older release's `cleanup` can delete needed files at a new location, so
    the text warns against it. #1234 says older binaries fail as today.
  - `cleanup` keeps table branches the graph does not own when it meets an
    unfamiliar base. #1234 refuses every such base.
  - A moved table fork from before v11 is refused. #1234 rebinds it.
  - The gates are a scan of real clusters and a second-bucket cluster test.
    #1234 names the predecessor journey, whose jobs were removed with #1735.
- 2026-12-24: Changed after review:
  - A destination must be empty or an exact mirror, and the branch heads are
    compared before the first write.
  - `cleanup` no longer follows a base of a table branch the graph does not own,
    whatever its suffix. The first text resolved it under the opened root, which
    could delete a borrowed file.
  - A linear pin whose ETag changed is accepted only when the empty manifest
    proves itself. The first text said that no read depends on an ETag.
  - The move steps cover external Blob bases, trust files and Azure admission,
    and the warning about older releases covers every read.

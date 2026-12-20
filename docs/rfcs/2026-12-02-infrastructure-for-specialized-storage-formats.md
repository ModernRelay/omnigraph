---
rfc: "2026-12-02-infrastructure-for-specialized-storage-formats"
title: "Infrastructure for specialized storage formats: the catalog writer"
track: maintainer
status: draft
implementation: in-progress
authors:
  - azimafroozeh
created: 2026-12-02
updated: 2026-12-20
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Infrastructure for specialized storage formats: the catalog writer

> A term set in ***bold italics*** is being defined at that exact spot.

**Surveyed:** Omnigraph `main` at `95c83e81`; [ADR 0064](../adr/0064-explicit-storage-upgrades.md), [ADR 0066](../adr/0066-one-seam-type.md), [ADR 0068](../adr/0068-graph-commit-record.md), [Graph writes through one log: WAL, group commit, memtable](2026-11-26-graph-writes-through-one-log.md), [Session settings](../adr/2026-09-16-session-settings.md) and the Compatibility surfaces draft, since withdrawn; the guides `docs/dev/invariants.md`, `docs/dev/versioning.md`, `docs/dev/ci.md` and `docs/dev/test-ownership.md`. No Lance surface is added or changed (Invariants, invariant 1).

Source line numbers in this survey refer to [that revision](https://github.com/ModernRelay/omnigraph/tree/95c83e81c8792d665db852b23106231fea2156f4).
The [internal format registry](../adr/2026-12-03-internal-format-registry.md)
has since superseded ADR 0064. The current [admission rules](../dev/versioning.md#current-storage-contract)
apply throughout this proposal.

## Summary

Omnigraph publishes every change to an existing graph branch through one ***catalog writer***, the implementation of the trait `ManifestBatchPublisher`. A ***coordinator***, the object `ManifestCoordinator` that holds one branch's opened `__manifest` dataset, writes each ***publication*** through it: one successful call of a durable method of the trait (rule 2 of Design lists them). The trait has one production implementation today, `GraphNamespacePublisher`, called the first below. The genesis commit and a new branch's tree are written outside the trait. This RFC decides how a second implementation is built on `main` beside the first, so that a storage change the one writer cannot carry as data lands in pieces that are each off until proven. A storage format that needs an implementation of its own is a ***specialized storage format***, and this RFC is the infrastructure for building one, with two interfaces in scope: the catalog writer and, by the amendment of 2026-12-13 (Decision log), the reader of catalog rows. Four rules carry it. **Select:** a coordinator gets its publisher from one ***registered*** function, one named in a table that a source-reading test holds exact, directly or through a publisher that function built. A release has one production writer for the current catalog format. Every branch must pass the same storage stamp check. **Prove:** the ***corpus job***, the `GQT (dst)` cell of the `GQ Logic Tests` workflow, which runs the `.gqt` case corpus, gains a second run. It sends every case of its two engine environments, the targets `omnigraph-engine` and `omnigraph-engine-dst` a case declares, through the second implementation and fails a case whose inline seed loaded rows and which counted no graph publication through the second (rule 2 of Design says which publications are graph publications). **Flip:** a second implementation climbs one ***ladder***, from a test build to a coordinated replacement of the first. **Keep apart:** the first's files (§Design lists them) never name the second's module, and every file that names it is registered with an exact count.

A second implementation whose format has an RFC of its own is an ***instance***, and that format is a specialized storage format. An instance's name is the name of its module in `omnigraph-catalog`, so two instances cannot share one. The one instance today is the graph log, the log of entries, one per graph, that [Graph writes through one log: WAL, group commit, memtable](2026-11-26-graph-writes-through-one-log.md) proposes as the catalog. That RFC is called the log RFC below. This RFC also gives a test-only ***shadow*** a stated standing, where a shadow is an implementation of the trait, separate from its instance, that forwards each publication to the first and then writes its own copy, and from which no answer is read. Invariant 12 of the architectural invariants and their deny-list, the shapes rejected until an RFC argues a case, refuse such a copy in their words today, and this RFC argues the shadow's case by properties a test checks. Accepting this RFC sanctions the pull requests of rungs 1 and 2 of that ladder (off on `main`; on in the corpus job) for an instance whose own RFC is still a draft, as an accepted RFC sanctions its implementation pull requests (`GOVERNANCE.md:78-79`). Through rung 2 an instance's type is compiled only in a ***harness build***, a build with the catalog crate's `dst` feature, and nothing past rung 2 lands before the instance's RFC is accepted.

The production writer and its acknowledgements stay unchanged throughout
the test work. An instance's own RFC must cover the read path before it
can replace the writer. Table storage, the object store, per-graph format
selection, a shadow on a caller-supplied root and a public setting remain
outside this proposal.

This proposal keeps [E1, E2, E4, E7, read:2 and D23](../dev/contract.md). All
processes on a graph still change releases together.

## Motivation

The graph log would move the commit point from the branch's next
`__manifest` version to the graph's next log entry. Earlier changes
added fields or rows to the existing catalog. Moving the commit point
affects every publication. Testing that change in isolation keeps the
production writer free of format-specific branches.

Building beside the first needs three things the engine's rules do not have. The first is a place where a coordinator gets one implementation or the other. The second is a way to run the corpus through the new one on every pull request. The third is a standing for a copy that only a test checks, and that one is refused in words: invariant 12 says "Do not maintain a shadow copy that can drift" (`docs/dev/invariants.md:138-140`), and the deny-list rejects "maintained parallel truth" until "an RFC demonstrates why the case is different" (`:172`, `:151-152`).

An issue or a refactor is not enough, since the registry requires an RFC before "an exception to a deny-list item" ([`docs/rfcs/README.md:22`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/README.md#L22)). An amendment of the log RFC is not enough either. That RFC is a draft with three `blocked_on` items and no allocated stamp, and "Product behavior must not claim authority from a draft" ([`docs/rfcs/README.md:118`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/README.md#L118)). The registry also says: "A blocker owned by another RFC does not block an independently reviewable decision, but hidden shared dependencies do" ([`:137-139`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/README.md#L137-L139)). The shared dependencies of this RFC are named here, and none gates the decision. [ADR 0066](../adr/0066-one-seam-type.md) records the accepted seam type. That type (§The publisher seam, below) is in the tree (`crates/omnigraph-seams/src/lib.rs`, used by `STORAGE` at `crates/omnigraph-core/src/storage.rs:464-500`). Rollout steps 1 and 2 need no instance. Step 3 takes the log's entry format from the log RFC, while the shadow's standing is argued here (Invariants). A shadow's copy is not product behavior: no release build writes it and no answer is read from it, so its bytes carry no authority and follow the log RFC's draft as it changes. So `blocked_on` stays empty.

The scope is the catalog writer and nothing wider. `AGENTS.md:142-144` lets the general form win "only when the tree has the cases it serves today and it leaves fewer concepts than the specific one". The tree has one production implementation of this trait and no second, so the rules name one trait. A second storage interface joins by amendment when the tree has one.

## User and operational behavior

A second writer runs only in the harness until its format is ready to
replace the current one. No release in this proposal offers a writer
switch. The runner can install a second publisher, and a case cannot
choose one. A shadow must refuse `--store` at external-store admission
so its test copy can never reach a caller-supplied root.

Changing the production format would be a breaking change for both
standalone and cluster-managed graphs. Finish pending work with its writer,
preserve the original root and [rebuild](../dev/versioning.md#rebuild)
supported data in a fresh graph. The rebuild transfers neither history nor
other branches nor schema identity. No command converts an existing root.

## Design

The rules are worded over "an implementation of `ManifestBatchPublisher`" (`crates/omnigraph-catalog/src/publisher.rs:316`). Below, the first is `GraphNamespacePublisher` and the second is any one implementation built beside it; several can be on `main` at once. Nothing here is inherited from Lance or changes how Omnigraph uses it: the trait, the coordinator, the seam (§The publisher seam, below) and the corpus job are Omnigraph's.

Two terms carry the rules. A ***structural test*** is a test of `crates/omnigraph/tests/forbidden_apis.rs`, which reads the workspace's source and manifests; the five this RFC adds are in §Evidence and tests. The ***first's files*** are `publisher.rs`, `commit.rs` and the modules only they use, listed in the structural test that holds rule 4. `lib.rs` of the catalog crate is the coordinator's file.

### The four rules

1. **Select.** A coordinator obtains its publisher from
   `ManifestCoordinator::default_batch_publisher` (the ***select place***)
   or from the trait's `bound_to_admission` and `main_publisher` methods.
   Both preserve the implementation. The latter carries the holder and
   admission when writing control facts on `main`. Every branch, including
   the one being deleted, must pass format admission. A refresh cannot
   switch writers. A structural test pins the production constructor
   `GraphNamespacePublisher::new_with_session` and the places that build
   the type directly. Tests may inject a publisher with `with_batch_publisher`.
   The harness can wrap the production publisher through the seam below.
   An implementation must name every method of the trait.
2. **Prove.** The corpus job is the floor. The [GQ Logic Tests workflow](../../.github/workflows/gq-logic-tests.yml) runs the corpus a second time in its `second` cell under the required aggregate check. The cell runs the cargo invocation of the `dst` cell (`:219-221`) limited to the corpus, with one second implementation installed, in its own time budget. One cell runs one installed second implementation (§The publisher seam). Which implementation the runner installs is an input of the runner and not a setting: a case cannot set it. The second run covers every case of the `omnigraph-engine` and `omnigraph-engine-dst` environments. Not covered: the `omnigraph-server` environments, which `GQT (served)` runs through an in-process server in a job of its own (`docs/dev/ci.md:177-181`), and every Rust suite. An execution there reaches the engine through a server's routes, and this RFC defines no count for it. Required: that job installs no second implementation. The count of this rule counts graph publications. In a production build the trait has five durable methods: `publish_with_precondition`, `write_candidate`, `write_unattached_candidate`, `claim_writer_epoch` and `publish_rows` (`crates/omnigraph/tests/forbidden_apis.rs:1063-1077`). A sixth, `publish`, exists only under `cfg(any(test, feature = "test-util"))` (`publisher.rs:365-379`). A graph publication is a successful call of `publish_with_precondition`, or of `publish` where it is compiled. The other four durable methods are not counted: a shadow forwards them, and what its checker (§What a shadow may do, below) reads for each is point 2 of that section. An execution is one case in one environment at one seed and one replay. A covered execution fails when its case's inline seed loaded rows and it counted no graph publication through the second implementation. That zero count fails the execution with the runner's existing code `environment_changed` and a message that names the instance. For a shadow, a mismatch and a failed shadow write each get a code of their own, named in the pull request that adds the first shadow (§What a shadow may do). Each of the three failures is one evidence record of the execution's report. A mismatch on a pull request that does not touch the instance's module is the instance owner's to fix, and the instance's RFC names that owner. Each instance's own RFC still owes the evidence invariant 13 asks of a storage change.
3. **Flip.** A second implementation climbs the ladder of §The ladder, and each rung, one state of it, names what must be green and who says so. The instance's RFC names its way back.
4. **Keep apart.** `forbidden_apis.rs` gains a registry of second modules. Each entry names a module of the catalog crate, its home file, and the exact number of times each other file the test walks names it. Any other naming of a registered module fails. The first's files appear in no entry, so no file of the first names a second's module. The first entry is the module that holds the seam (§The publisher seam): `lib.rs` names it at its `mod` item and at the select place. An instance's module is entered at rung 1 (off on `main`). Through rung 2 (on in the corpus job) the files that name it are the catalog's `lib.rs`, at its `mod` item, and any engine file that re-exports what the harness installs; at rung 3 it replaces the production writer. A method the second needs on the trait is declared with a default body that the first does not override, and it takes a row in the gateway registry `GATEWAY_SURFACES` (`forbidden_apis.rs:1054-1082`). Whether the first overrides it is left to the reviewers of the pull request. Until replacement the first writes the same rows through the same storage calls and returns the same outcomes.

The boundary of this approach: a second implementation is for a change the one writer cannot carry as data. An additive change, a new row kind among them, stays in the one writer, as the changes of stamps 15 to 20 did. The reviewers of the pull request judge which side of the boundary a change is on. The rules cover the write side, the trait, and the read side, the reader a read of catalog rows gets from one chooser (Decision log, 2026-12-13). What an instance's reader answers for a branch at its stamp, and from where, is the instance's RFC to say. The trait as it stands returns the advanced `__manifest` dataset from a graph publication (`PublishOutcome.dataset`, `publisher.rs:269-271`), and the coordinator reads `__manifest` outside it. A second implementation that keeps the commit point at a `__manifest` version fits. One that moves it, as the log does, needs the outcome type and the coordinator's read path changed first. That change is the instance's, named in its RFC before rung 3 (production replacement).

During test work, the coordinator may call `decorate` and register the
module. The first writer can expose shared helpers through `pub(crate)`
or `pub(super)`. A new trait method needs a default body and a gateway
registry entry. The production writer never selects another implementation
by stamp. Any change to the commit point needs the separate review above.

### The publisher seam

In a harness build the select place hands what it chose to a ***seam***, in ADR 0066's sense a named site in the code whose behaviour a test chooses from outside, with nothing installed in production. ADR 0066, a draft at the surveyed revision (Motivation), proposes that "Every place where a test may substitute the engine's behavior becomes one value of one type" ([`docs/rfcs/0066-one-seam-type.md:24-25`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0066-one-seam-type.md#L24-L25)). This RFC follows the code and adds no mechanism of its own for the choice. It adds a ***decoration***, a seam whose installed behaviour wraps a dependency. Its site has the shape of `STORAGE` (`crates/omnigraph-core/src/storage.rs:464-500`): a static seam, and a `decorate` function the select place calls, with an identity twin for a build without the `dst` feature. The seam, its behaviour trait and `decorate` live in a registered module of the catalog crate (rule 4). The behaviour trait has one method, `wrap(base, site) -> Arc<dyn ManifestBatchPublisher>`, where `site` carries the arguments of the select place: a shadow needs the root to write under, and a second implementation that decides alone cannot be built from `base`.

The installed value does not have that shape. The engine may not re-export `ManifestBatchPublisher` or `PublishOutcome` (`graph_manifest_writer_methods_are_not_public_escape_hatches`, `crates/omnigraph/tests/forbidden_apis.rs:3447`, `:3606-3621`), and the split-crate dependency guard confines access to the catalog crate (`split_crates_are_dependencies_of_the_engine_only`, `:5291`). So the value that wraps, counts and checks is code of the catalog crate compiled only in a harness build. The engine re-exports the seam's static and the forwarder, whose count the runner reads, each a new row of `SPLIT_CRATE_REEXPORTS` (`:3627`). The install is the harness's: production code installs on no seam static (`arming_files_never_cross`, `crates/omnigraph-seams/tests/failpoint_names_guard.rs`), so the catalog crate holds no installer function. `forbidden_apis.rs` reads `cfg(feature = "dst")` as production code (`:1521-1541`), so a shadow's write calls are registered in its durable call-site inventory.

A harness build is the only build that both installs and consults this seam. The seams crate compiles `Seam::install` under its `install` feature and in its own tests (`crates/omnigraph-seams/src/lib.rs:308-317`). The catalog crate's `dst` feature turns `install` on (`crates/omnigraph-catalog/Cargo.toml:12`), and so does its `failpoints` feature, through `decide` (`:11`; `crates/omnigraph-seams/Cargo.toml:18`). A decoration is consulted only under `dst` (`storage.rs:486-500`). The release archives are built per package (`.github/workflows/build-release-archives.yml:134`), and the engine's manifest records that this shape stays clear of `dst` (`crates/omnigraph/Cargo.toml:17-27`). The dependency-edge test of §Evidence and tests pins it.

One seam holds one installed value, and a second install panics (`crates/omnigraph-seams/src/lib.rs:313-323`), so one run of the corpus installs one second implementation. Required of the runner: which second implementation is installed is part of the worker's frozen input, is covered by the report's input digest, and appears in the report and in the replay command under one field that names the instance.

The count of rule 2 lives in the installed value, as ADR 0066 has counting live for `decide` ([`docs/rfcs/0066-one-seam-type.md:441-442`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0066-one-seam-type.md#L441-L442)). ADR 0066 defines no delivery proof, the record that a seam was reached, for a decoration: its record, `seam_delivered`, is one crossing of a named decision seam in one step ([`:210-212`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0066-one-seam-type.md#L210-L212)). The runner's refusal of a zero count is this seam's delivery proof, new with this RFC, one record per execution. Identifier names are the implementation's.

### What a shadow may do

A shadow is separate code from its instance (the Summary defines it). An instance may run in the corpus job through its shadow before it can decide a commit alone. A shadow is optional, and the second run is not. These eight points are the whole of a shadow's standing. The ***checker*** is code of the catalog crate, compiled only in a harness build, that compares the shadow's copy with the first's rows after each publication.

1. **It writes under one prefix of its own.** The prefix is `__shadow/<name>/` below the graph root, `<name>` the instance's name. A shadow never writes under `__manifest`, a table dataset, a Lance ref, or the prefix its instance's format will own. It writes through an undecorated store, so a case's armed fault and its crossing counts are the same in both runs. It commits nothing: no object it writes makes a change authoritative.
2. **The checker reads the first's rows and the shadow's prefix.** It reads the first's rows through `PublishOutcome.dataset` (`publisher.rs:269-271`) for `publish_with_precondition`, `publish` where it is compiled, `publish_rows` and `claim_writer_epoch`, and through the detached version the outcome names for `write_candidate` and `write_unattached_candidate` (`:212-220`, `:256-265`).
3. **No answer is read from it.** No result the engine returns to a caller comes from the shadow. The shadow reads its own prefix to append and to rebuild after a reopen and, to catch up, the first's earlier `__manifest` versions. The checker reads both and reports to the test alone.
4. **A mismatch fails the case and changes no result.** It fails the execution through the runner's report (rule 2). It never changes the outcome the coordinator receives.
5. **A failed shadow write fails the checker and nothing else.** It never changes the first's outcome. The shadow's write is awaited in the same call, after the first's outcome is in hand, so in a harness build the caller sees that outcome later by one write.
6. **It can only lag.** The shadow writes only after the first's outcome is known. The wrapper that received an outcome writes and is checked in that same call, and a missing copy there fails the case. A copy is caught up, from the `__manifest` versions between the shadow's newest and the outcome's, only for versions this wrapper received no outcome for: those written before it was built, and those whose publication returned an error after its version was durable (`publisher.rs:1585-1587`).
7. **Nothing else reads its prefix.** No engine path names a shadow's prefix outside the shadow's module and its checker, and the prefix test holds that (§Evidence and tests). A path that lists or deletes a whole graph root treats the prefix as any other key. Graph creation refuses a root that holds any object, a shadow's prefix included (`crates/omnigraph/src/db/omnigraph/prepared_create.rs:398-416`), and a cluster graph deletion removes the prefix with the root (`crates/omnigraph-cluster/src/store.rs:563-593`). No engine path removes the prefix alone.
8. **It ends with a named condition.** A shadow lives until its instance can decide a commit alone in the corpus job, or its instance's RFC is rejected. For an instance that moves the commit point, deciding alone needs the read side its RFC names (the boundary, §The four rules). The instance's RFC names both conditions, for the shadow and for the instance's own code if it stops climbing (§What an instance's RFC states, item 9). Each is deleted in the pull request that meets its condition.

### The ladder

| Rung | State | What must be green | Who says so |
|---|---|---|---|
| 1 | Off on `main` | the three structural tests of Rollout step 1, with the instance's module entered in the module registry; the corpus job as it is today | the reviewers of the pull request |
| 2 | On in the corpus job | the corpus job's second run with its count and the every-method test; for a shadow, the checker's three red tests and the prefix test | the maintainers, through the required `GQ Logic Tests` context |
| 3 | Replace the production writer | Accepted instance RFC, registry entry, compatible read path, and invariant 13 evidence for refusal, crashes and rebuilding | Maintainers review the format change and removal of the previous production path together |

The instance's decision log names the PR or release and the checks for
each rung. The forwarder stops at rung 2. Delete it when the corpus starts
exercising the first instance, as described under Rollout. The same rule
for removing obsolete test implementations applies to each shadow.

### Production replacement

Only the instance's RFC can propose a new production format. The original
draft assumed a period when different branches could select different
writers. That depended on the superseded upgrade protocol. A release
accepts a single catalog stamp on every branch and retained commit.
An unsupported stamp must fail before any effect. A fresh graph writes
the accepted format from genesis. The writer, reader and registration
of the new format must change together. The test harness has no stamp
of its own.

An instance moving the commit point must show how the coordinator reads
the new authority, how a branch-bound publisher preserves admission and
writer epochs when publishing to `main`, and how creation and recovery
keep one authority. The test harness alone cannot answer these questions.

### What an instance's RFC states

This list owns the duties this RFC puts on an instance's RFC, and other sentences point here.

1. Its name, the name of its module in `omnigraph-catalog`.
2. The catalog format it writes, its registry entry and its admission checks.
3. What its reader answers and from where, and what changes in the outcome type and coordinator when the commit point moves.
4. How to export supported data and rebuild a fresh graph.
5. What a cluster deployment must do before serving the new graph.
6. What the rebuild loses and how to preserve the original root for rollback.
7. How it refuses incompatible branches and retains authority for writes to `main`.
8. The function that writes genesis.
9. The condition that ends its shadow, and the condition under which its own code is deleted.
10. Which of its rollout stops sits on which rung.
11. The evidence invariant 13 asks, its refusal evidence included, and the owner of a checker mismatch.

## Invariants

Against [the architectural invariants](../dev/invariants.md), each with who argues it. This RFC argues for the shadow alone. An instance's RFC argues for its format.

- **Invariant 12, "One source of truth, cheaply derived"**, its last sentence: "Do not maintain a shadow copy that can drift or rebuild a warm projection from full history on every call." A shadow is a copy that can drift, the sentence has no clause about who reads the copy or which build writes it, and an RFC "cannot waive" an invariant (`docs/rfcs/README.md:11-12`). Argued here, by amending the sentence, which becomes: "Do not maintain a shadow copy that can drift or rebuild a warm projection from full history on every call; a test-only copy is outside this rule only when its writer is compiled only under the `dst` feature, nothing but its own writer and its checker reads it, and the checker compares it with the authority and fails on drift." Those are the three properties of a shadow, and every other mention in this RFC points to this bullet. The rule stands for every copy a production build writes or any other reader opens.
- **The deny-list's "maintained parallel truth".** Argued here, for the log's shadow as one case. It joins "Cases an RFC has argued" (`docs/dev/invariants.md:174-176`) with the three properties of the amended sentence and a fourth: a prefix of its own, which no format owns. A later shadow adds its own clause citing the four. The argument is not [ADR 0068](../adr/0068-graph-commit-record.md)'s: its legacy area is "written once" and "cannot drift because neither is ever rewritten" ([`docs/rfcs/0068-graph-commit-record.md:526`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0068-graph-commit-record.md#L526), [`:537-538`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0068-graph-commit-record.md#L537-L538)), and a shadow is written at every publication and can drift, which is why it has a checker.
- **The deny-list's "a custom WAL, transaction manager, buffer pool, or storage primitive already owned by Lance".** For a shadow, argued here by the four properties of the two bullets above: a log that has all four is test data and not a storage primitive. It is a second clause of "Cases an RFC has argued". For the instance's own format, argued by the instance's RFC. The log RFC argues it under "Why this is not the deny-list's custom WAL", as a draft.
- **The deny-list's "silent retries, partial results, swallowed errors, or acknowledgement before durable graph visibility".** Argued here: the shadow's write error is kept out of the outcome the coordinator receives, and the checker fails the case on it (point 5). No production build has the path.
- **The deny-list's "raw Lance graph-table writers or public writable `Dataset` handles outside the sealed storage boundary".** Argued here: the checker is code of the catalog crate and reads `PublishOutcome.dataset` without writing through it, and the type cannot leave the engine (§The publisher seam).
- **Invariant 1, "Respect the substrate".** Argued here: a shadow writes through an undecorated store under its own prefix (point 1), and the checker's read is a read of the `__manifest` dataset a publication returned. No Lance surface is added. What an instance's format writes through is argued by the instance's RFC.
- **Invariant 2, "There is one graph-content publication door"**, its sentence "A graph change becomes authoritative through one `__manifest` publication". Argued here: the shadow commits nothing (point 1).
- **Invariant 3, one coherent accepted view.** Reads and publications
  use the same admitted catalog format. A refresh refuses an incompatible
  stamp. A harness decoration cannot select another production format.
- **Invariant 4, "A mutation publishes once".** Argued here: the acknowledgement never depends on the shadow (point 5).
- **Invariant 5, "Crash convergence is part of the commit protocol"**, its sentences on an effect durable before publication and on the collector. Argued here: the shadow is written after publication, so it is no pre-publication effect. The collector's two properties speak of table versions and `__manifest` pins, and a shadow's objects are neither. They are never reclaimed, which is acceptable only because a shadow runs on the fresh root of one case and, by the required change of User and operational behavior, refuses a root supplied through `--store`.
- **Invariant 8, "Integrity failures are loud".** Its text is the engine's typed outcomes, and a shadow changes none of them (point 4). In the harness, a mismatch and a failed shadow write each fail the execution under a code of its own (rule 2).
- **Invariant 11, "Failures and resource use are bounded and observable"**, its sentence "Hot-path work must scale with the working set, not accumulated history". Argued here: a harness build only. Per publication the checker reads that publication's rows, and a reopen reads the shadow's prefix whole, bounded by the case.
- **Invariant 13, "Evidence matches the boundary".** The corpus job is this RFC's floor, and a second's module enters the existing owners (§Evidence and tests). The instance's RFC owes the "compatibility, refusal, crash, and rebuild evidence" (`docs/dev/invariants.md:143-144`).

No known gap changes.

## Compatibility and reversibility

This RFC has no format and no wire shape of its own. It adds no meaning to the stamp: `docs/dev/versioning.md` owns what the stamp means and says "Never derive one axis from another" (`:6-7`), and a second implementation is the writer of a stamp, nothing more. Who reads at that stamp is the instance's to say (§What an instance's RFC states). The withdrawn Compatibility surfaces draft listed the storage format as one surface that keeps its own authority, and this RFC is not another text on it. A shadow's prefix is not a format, since nothing reads it outside a test.

Reverting this RFC before any instance reaches production replacement is deleting the seam, the corpus job's second run, the structural tests, the forwarding implementation and any shadow with its checker, undoing the edits of `docs/dev/invariants.md` and `AGENTS.md`, and restoring the guides. No stored byte of a real graph depends on them, since this RFC has a shadow refuse a root supplied through `--store` (User and operational behavior). From rung 3 on, the cost of going back is the instance's, by the way back its RFC names.

## Alternatives

| Alternative | What it drops | Why not |
|---|---|---|
| Doing nothing | the four rules | the log then lands as stamp conditionals inside the one writer, an alternative of its own below, or in one piece at its stamp, with no run against real publications before the flip |
| No RFC of its own: the log RFC amends itself | independent acceptance | the log's code may not start before the log RFC is accepted (`GOVERNANCE.md:76-77`), and two of its `blocked_on` items measure a built log; an accepted RFC of its own is what lets the test-only pieces land first |
| One RFC over three storage interfaces: the catalog writer, table storage and the object store | the single case | the test of `AGENTS.md:142-144` fails: the tree has no case for two of them. `TableStorage` is sealed with one implementation (`crates/omnigraph/src/storage_layer.rs:530`, `:1069`). A storage adapter is chosen from the root URI before `__manifest`, which carries the stamp, is opened (`crates/omnigraph-core/src/storage.rs:333`; `crates/omnigraph/src/db/omnigraph.rs:808-809`), so no stamp can pick one, and two traits are named `StorageAdapter` (`storage.rs:21`; `crates/omnigraph-storage/src/lib.rs:1100`) |
| Stamp conditionals inside the one implementation | rule 4 | the log moves the commit point, so the publish, candidate, claim and row methods of the trait would each take a conditional on the stamp; the count is the log RFC's to give |
| A public setting | the test-only standing | a shadow on a real graph is a product behaviour, and a catalog format is durable. Only a release changing the accepted format can replace its writer. The one setting that chose an engine, `engine`, narrowed to the one value `v2` before it shipped ([`docs/rfcs/2026-09-16-session-settings.md:1097-1102`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/2026-09-16-session-settings.md#L1097-L1102)) |
| A hand-written switch in place of a seam | ADR 0066's one type | a set-once cell with its own count is a substitution outside the one type, with a delivery proof of its own to maintain |
| A crate boundary in place of a path test | the shared helpers | the retired reference engine used a separate crate; a second writer will call the first's helpers, which are private to the catalog crate, so it is a module of that crate |
| Storage chosen by a graph feature | one format per release | A different commit point needs a different catalog format. A feature flag could let a reader accept a graph whose authority it cannot interpret. |
| Arguing the shadow outside invariant 12 without changing its sentence | the amended sentence | the three properties of the amended sentence, argued as a reading of "shadow copy". The invariants page would then forbid in words what the tree holds, and the next reader would need this RFC to know why |
| No shadow: the second implementation meets the corpus only once it can decide a commit alone | the shadow and the checker | an instance built in pieces has none of its pieces run against real publications until the last one, so its first run on every case is its flip. That scenario is the log's |
| The shadow's copy under a sibling prefix outside the graph root, in the same store | the prefix below the root, and with it point 7 of §What a shadow may do and the prefix test | no engine path could reach the copy, and graph creation and cluster deletion would never see it. The installed value would have to derive a sibling URI and be allowed to write there, and the storage adapter's scope to write beside a root is not established |
| No count: the second run of the corpus job is green when its cases pass | the delivery proof | a route that builds the first past the select place leaves every case green on the first writer, and the job proves nothing |

Precedents in the repository, with each divergence and its reason.

| Rule | Nearest precedent in the tree | Same or different | Why |
|---|---|---|---|
| Select, in a harness build | ADR 0066's decoration `STORAGE`: a `wrap(base)` behaviour, a static seam, a `decorate` function with an identity twin | different | the site is the same; the wrapped type may not leave the engine, so the installed value is the catalog's (§The publisher seam) |
| Select, in a test | `with_batch_publisher` and `RecordingPublisher` (`lib.rs:1922-1926`; `crates/omnigraph-catalog/src/tests.rs:2124-2143`) | different | set per coordinator inside the catalog's own tests; the corpus builds coordinators it never holds, so the choice moves to construction |
| Select, for a real graph | [Catalog admission](../dev/versioning.md#current-storage-contract) | same | Every write uses the release's one writer, including a write to another branch. |
| Prove, "it was used" | the runner's delivery proof: `seam_delivered`, and `seam_unobserved` when no call matched ([`docs/rfcs/0066-one-seam-type.md:211-212`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0066-one-seam-type.md#L211-L212), [`:596`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0066-one-seam-type.md#L596)) | different | ADR 0066's record is one crossing of a named decision seam in one step; here the runner reads one count per execution from the installed value, with no `--- seam` block. Counting in the installed value is reused, and the delivery record is not |
| Prove, a checker against the first | The retired reference engine compared individual steps | different | The current writer decides the commit and the test checks its copy after publication. |
| Flip | [Internal format registry](../adr/2026-12-03-internal-format-registry.md) | same | A release replaces an incompatible format and refuses old roots. |
| Keep apart | `proven_insert_capability_has_one_production_mint_site` (`crates/omnigraph/tests/forbidden_apis.rs:2544`): one counted site in named files | same | the registered sites are pinned the same way; the crate boundary of the reference engine is the alternative in the table above |

## Evidence and tests

Owners to extend. `crates/omnigraph/tests/forbidden_apis.rs` takes five structural tests.

| Structural test | Files walked | What is exact | Rollout step |
|---|---|---|---|
| The constructor-and-literal pin | the catalog crate's source outside test-gated code | `new_with_session` is called from the three functions of rule 1 and no other, and struct literals of `GraphNamespacePublisher` stand in the three functions of rule 1 and no other; the test resolves `Self` inside the type's `impl` blocks | 1 |
| The dependency-edge test | the manifests in the non-dev dependency closure of the packages the release archives build (`.github/workflows/build-release-archives.yml:134`) | no dependency entry and no default feature turns `dst`, `failpoints`, `decide` or `install` on; it stands beside `split_crate_test_util_is_enabled_only_by_dev_dependencies`, which pins `test-util` the same way (`forbidden_apis.rs:5274`) | 1 |
| The module registry | the source the file's tests walk, with the first's files listed | each registered module is named in each other file exactly as many times as its entry says, and in no file without a count; at this step the one entry is the seam's module, named twice in `lib.rs` | 1 |
| The every-method test | the `impl` of each second implementation, listed in the test by file and type | the `impl` names every method of the trait, each under the `cfg` the trait declares it with, so `publish` is named under `cfg(any(test, feature = "test-util"))` | 2 |
| The prefix test | the source the file's tests walk | a shadow's prefix is named only in the shadow's module and the checker | 3, with the first shadow |

The tree's regular enablers of those features are `omnigraph-dst`, which turns the engine's `dst` on by a regular dependency and its `failpoints` on by a default feature (`crates/omnigraph-dst/Cargo.toml:15-19`), and `omnigraph-gqt`, through its regular dependency on `omnigraph-dst` (`crates/omnigraph-gqt/Cargo.toml:28`). The dependency-edge test names those two as its exemptions, as `REGULAR_TEST_UTIL_ENABLES` names the exempt enablers of `test-util` (`forbidden_apis.rs:6077-6080`). In the corpus job's build `test-util` is on (`crates/omnigraph-gqt/Cargo.toml:22`), so the constructor `new` is compiled there (`publisher.rs:655-658`); the count of rule 2, not the pin, covers it.

A second's module also enters the existing registries of `forbidden_apis.rs`: the gateway registry (a row per trait method it adds and per method its `impl` writes through), the durable call-site inventory, and `ALLOW_LIST_FILES` if it calls a guarded Lance API. `GQ Logic Tests` and `crates/omnigraph-gqt` take the second run and its count. The shadow's checker takes three red tests in the catalog crate, beside the shadow and the checker they exercise, since `crates/omnigraph-gqt` may not name that code (§The publisher seam). They are Rust tests and not corpus cases, since the corpus has no expectation for a checker verdict and no case runs in one of the two runs only. Each injects one drift and expects the checker to fail on it: one dropped shadow write, one changed field of one shadow row, and a failed shadow write, which also leaves the write's outcome as it is with the shadow off. Fixed thresholds: the count is at least one for every covered execution whose case's inline seed loaded rows, and each structural test is exact as its row says. No upstream surface was surveyed, since none is touched.

The four rules and the shadow's points are rules applied to people, so both tables below are part of the evidence.

| Rule | Way to satisfy it without doing the work | What stops it |
|---|---|---|
| Select | Build the second in a default body of the trait | the trait is declared in `publisher.rs`, a file of the first, so the body names the second's module there and the module registry fails |
| Select | Add a second place that chooses | the constructor-and-literal pin fails on a new function that builds the first, and the module registry fails on a new site that names a second's module |
| Select | Choose a second writer outside the test seam: an environment variable, a field of the schema IR, the root URI | nothing mechanical; left to the reviewers of the pull request |
| Prove | Pass the count with one publication while another route builds the first past the select place | the count cannot see it. The stops are structural: the constructor-and-literal pin, and the every-method test, so no default body answers for the second |
| Prove | Turn the second run on without installing the seam | every covered execution whose case's inline seed loaded rows counts zero and fails |
| Prove | Count something other than a graph publication, in `wrap`, or in `adopt_image` or `cached_rows`, which every open calls | nothing mechanical; left to the reviewers of the pull request |
| Prove | A checker that is never called | the three red tests prove detection where they run; beyond them nothing mechanical; left to the reviewers of the pull request |
| Prove | A checker that compares a reduction, a count or a digest of ids, and not the rows | the red test with one changed field of one shadow row |
| Shadow | Change the real write's outcome when the shadow's write fails | the red test with a failed shadow write |
| Shadow | Read the shadow's prefix from an open, recovery or `cleanup` path | the prefix test |
| Shadow | Write outside its prefix, under `__manifest` or its instance's prefix | nothing mechanical, since the prefix test checks where the name appears and not where bytes go; left to the reviewers of the pull request |
| Shadow | Return an outcome rebuilt from the shadow | nothing mechanical; left to the reviewers of the pull request |
| Flip | Call a rung reached without its evidence | the rung sentence under the table of §The ladder. Nothing mechanical beyond that |
| Keep apart | Write the second in a file of the first | the every-method test lists each second `impl` by file and type, so the file is in the diff of that list; beyond that nothing mechanical; left to the reviewers of the pull request |
| Keep apart | Reach the second through a re-export in a third file | the re-export names the module in a file with no count, so the module registry fails |
| Keep apart | Give a helper of the first a flag argument for the second | nothing mechanical; left to the reviewers of the pull request |
| Keep apart | Add a stamp check inside the first, which names nothing of the second's module | no path test catches it, since a path test reads names. A check that changes the first's storage calls on a stamp the test graphs have changes a line of the DST storage-cost golden, `crates/omnigraph-dst/cost_table.txt`, which the pull request must explain (`AGENTS.md:288-291`). A check keyed on a stamp no test graph has changes nothing a test sees and is left to the reviewers of the pull request, under rule 4's sentence on what the first writes. |

| Route an honest author takes | Does the rule accept it |
|---|---|
| Wrap the publisher in a harness build | yes, through the registered seam |
| Make a private helper of the first visible to the second's module, widened with `pub(crate)` or `pub(super)` | yes; visibility is not behaviour, and the first's file names no module of the second |
| Write a test fake of the trait in a test module | yes; the pin reads code outside test gates, and the trait has two such fakes today |
| A case whose inline seed loaded no rows, a served case, a Rust suite | yes; not counted and not covered, and rule 2 says so |
| A new format requiring fresh roots | yes, with refusal and rebuild evidence |
| A shadow for a later instance | yes, with its own clause in "Cases an RFC has argued" citing the four properties |

## Rollout

Steps 1 and 2 landed together. The [publisher seam](../../crates/omnigraph-catalog/src/publisher_seam.rs)
and the second corpus run use a forwarder. It proves that the harness
reaches the writer but creates no independent copy. The shadow in step 3
still requires the proposed invariant change.

1. The select place registered and the publisher seam in its registered module, with the three structural tests of step 1 (§Evidence and tests). It writes nothing to any store. Ships: nothing a user or an operator can observe. `implementation` reads `in-progress`.
2. The corpus job's second run with its count, with a second implementation that only forwards to the first, which proves the select place and the count before any second write exists, and the every-method test over its `impl`. The forwarder is not an instance and never leaves rung 2 (on in the corpus job). It is deleted in the pull request that puts the first instance into the second run, and until then the second run installs it alone. `docs/dev/ci.md` gains the new cell and its measured wall time in this pull request. Ships: rung 2 for an implementation that needs no shadow. No instance and no shadow exists yet.
3. The first shadow with its checker, its three red tests and the prefix test. The same pull request makes the two edits of `docs/dev/invariants.md` that Invariants describes, the amended sentence and the clauses of "Cases an RFC has argued", and the matching edit of `AGENTS.md:183-186`, whose "a shadow source of truth" takes the same test-only exception. The step takes the log's entry format from the log RFC. Ships: rung 2 (on in the corpus job) for the log's shadow. No real graph can reach the log. `implementation` reads `partial`.
4. The standing rules move to the guides, and the RFC keeps the decision, the argument and the alternatives: rule 3 and the ladder to [versioning](../dev/versioning.md); rule 2 to `docs/dev/testing.md` and `docs/dev/ci.md`; rules 1 and 4 to the tests that hold them. Ships: guide text only. `implementation` reads `complete` when the seam, the second run, the structural tests and the guide text are in, whatever any instance has flipped.

Production replacement belongs to the instance's own RFC. This RFC decides the sixth non-decision seam and its behaviour trait, beside the five that ADR 0066's proposal listed at the surveyed revision ([`docs/rfcs/0066-one-seam-type.md:430-439`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0066-one-seam-type.md#L430-L439), [`:807-808`](https://github.com/ModernRelay/omnigraph/blob/95c83e81c8792d665db852b23106231fea2156f4/docs/rfcs/0066-one-seam-type.md#L807-L808)). ADR 0066 is a frozen record and takes no new decision-log entry.

The [log draft](2026-11-26-graph-writes-through-one-log.md) must still
map its rollout and fault tests to this proposal before the log becomes a
production writer. In particular, the test prefix must remain separate
from `__log/` and any changes to publication, retention or read guarantees
must take effect with the new format.

## Unresolved questions

None is open without a decider. One item is the maintainers' to confirm, and the Decision log holds the rest.

| # | Question | Answer | Decider |
|---|---|---|---|
| 1 | Invariant 12: amend its last sentence, or argue the test-only shadow outside it? | decided here: amend, with the sentence in Invariants; the other route is in Alternatives | confirmed by the maintainers at acceptance |

## Decision log

- 2026-12-02: drafted. Scope: an RFC of its own for the catalog writer, the trait `ManifestBatchPublisher`, with the graph log as its one instance, and not an amendment of the log RFC. A second storage interface joins by amendment. The standing rules move to the guides after acceptance. The deny-list cases name a shadow by properties a test checks. The choice in a harness build is a seam of ADR 0066. Storage that differs between two graphs whose live branches carry the same stamps is out of scope.
- 2026-12-03: decided in this draft. The title is "Infrastructure for specialized storage formats: the catalog writer". Selection is per branch, by the stamp of the branch the publisher will write, and `main`'s publisher is chosen by `main`'s stamp; an instance may add a graph-wide condition. The rules cover the writer, and the coordinator's reads are outside this RFC. A shadow is separate code from its instance. Its copy lives below the graph root at `__shadow/<name>/`, `<name>` the name of the instance's module in `omnigraph-catalog`. A shadow refuses a root supplied through the runner's `--store`. The deny-list's custom-WAL item is argued here for a shadow. Every Rollout step waits for this RFC's acceptance. The second corpus run is a fifth cell of the qualification matrix. Rung 3 (on for a branch) is kept. The ladder carries no stamp that only a harness build can create between rung 2 (on in the corpus job) and rung 3: such a stamp would add a meaning to the stamp, which Compatibility denies, and an arm under `dst` in the one stamp gate, `refuse_if_stamp_unsupported` (`migrations.rs:498-512`).
- 2026-12-03: amended by the pull request of Rollout steps 1 and 2, which land together. Review of step 1 alone found a seam with no implementor in the tree, a general form without a case (`AGENTS.md:139-144`); the forwarder of step 2 is that case, and the second corpus run is its proof. Superseded sentences, both in §Rollout: "Every step is a code pull request and waits for this RFC's `status: accepted`", and in step 1, "No second implementation exists yet." The same pull request found that an installer function in the catalog crate is refused by the seam guard, so the harness installs. Superseded sentences: in §The publisher seam, "The engine re-exports one installer function and the count's reader, each a new row of `SPLIT_CRATE_REEXPORTS`"; in rule 4, "any engine file that re-exports its installer for the harness".
- 2026-12-13: the read side joins, by this amendment, as the second storage interface Motivation said joins "by amendment when the tree has one". The coordinator and its neighbours read the catalog rows of an opened `__manifest` version, the schema contract's row read alone among them, through one chooser, `reader_seam::reader_for`, which hands the first reader (`ChainReader` in `state.rs`, the scans over the Lance chain) to a second decoration seam, `READER`, with the shape of `PUBLISHER`; the anchor stays Lance's, since a read opens the `__manifest` dataset as today and asks the reader for that version's rows. The freshness probe is the reader's `newest`, which the first reader answers as before. The catalog's manifest handles, `CapturedManifestProbe` and `PinnedGraphManifest`, hand the engine a number and a branch and no `Dataset`, and a structural test pins their public surface, inherent and through a trait, in every file of the catalog crate, under that name and under every rename or type alias of it that a file the test reads declares. Rule 4's registry gains `reader_seam`. A reader registry counts the identifiers of the syntax tree outside test-only items: only the first reader's file and the first writer's `publisher.rs` and `commit.rs` name a row reader, called or passed as a value, and each of the first writer's two names one as often as the registry records, each a step of a publication. The first reader's file names one only where it defines it, where `ChainReader` forwards to it and where the contract read is built on the batch read, and names a scan under them only where it defines one and where a row reader or a scan is built on one, so a helper of that file reads through the chooser too; the every-method test covers the reader trait's second implementations. The first reader checks in a debug build that the number a read passes is the version of the dataset it passes, so a site whose two disagree fails every test that crosses it. The corpus job's second run installs a forwarding reader beside the forwarder under the one runner input and counts every read of catalog rows and every freshness probe into the worker's report as a measurement, outside the replay comparison; the count is evidence and not a verdict, since a case whose rows all come from the publisher's acknowledged image reads no row through the seam and the scans of a free-running block follow its interleaving, and the structural registry is what proves that a read of a served version's rows passes the chooser. The contract line gains E1 and read:2, which the read side touches and keeps: a read builds its snapshot from the rows of one version, and the freshness probe asks the store for the branch's newest incarnation as before. Superseded sentences: in Summary, "keeps E2, E4 and E7", "with the catalog writer as the one interface in scope" and "the coordinator's reads, which are not behind the trait, so an instance's RFC names where a read chooses" (an instance's RFC still names what its reader answers and from where; the place a read chooses is now this RFC's); in §The four rules, "The rules cover the write side, the trait. Where a read of a branch at an instance's stamp gets its rows, and what keeps that out of the first's read path, is the instance's RFC to say."; in §What an instance's RFC states, "Where a read of a branch at its stamp chooses".
- 2026-12-20: reconciled this draft with the internal format registry.
  The 2026-12-03 discussion of mixed stamps and separate rollout stages
  for branches describes the retired compatibility model. The proposal
  now separates harness testing from a single production replacement.
  The release decision still belongs to the instance's RFC.

---
rfc: "0039"
title: "The end-to-end benchmark"
track: public
status: accepted
implementation: in-progress
authors:
  - Azim Afroozeh (@azimafroozeh)
created: 2026-08-19
updated: 2026-12-04
discussion: "https://github.com/ModernRelay/omnigraph/issues/539"
supersedes: []
superseded_by: []
blocked_on:
  - Target-path benchmark run records
---

# RFC 0039: The end-to-end benchmark

Implementation is landing in independently reviewed slices.
[PR #551](https://github.com/ModernRelay/omnigraph/pull/551) landed the engine's
merge-timing seam; the declarative harness and target-path run records remain in
progress.

## Evidence status of this document

**This document is design intent, not evidence.** No runs on the instrument's target path (the public surface) exist at this writing; prototype runs informed the design, and none are citable until run records land with the harness. This document therefore contains zero measured claims: every number below is a design parameter or a citation of an external benchmark tradition. When target-path runs exist, published numbers enter by citation of run records (defined below), never retyped.

## Summary

Omnigraph gains its ***end-to-end benchmark***: one instrument that drives the public surface and measures both elapsed time and storage calls. Every run applies a workload to a fixture under stated conditions, measuring one system under test; that description (equivalently, one level chosen for every factor in five classes) is persisted as a run record which every published number must cite, and seven protocol rules make a rule-breaking number invalid, or a rule-breaking practice nonconforming, rather than merely unpolished. The instrument runs under two named profiles (a profile is a canonical region of the space of run descriptions, named so it can be invoked without reciting parameters): the micro profile (single-operation synthetic workload, per-phase attribution: it attributes time to mechanisms) and the realistic profile (scheduled realistic workload against a named backend, reporting latency percentiles, throughput, answer quality, and cost: it measures what users feel). End-to-end means over the ***public surface*** (the interfaces omnigraph ships for its users, as opposed to internal seams): both profiles drive it; the micro profile simulates micro-benchmarking through the same door users enter, so its numbers carry the same request path the realistic profile's do. When a realistic number moves, the micro profile says which mechanism moved it. The two profiles are not two instruments: they share the harness, the record schema with its identity keys, and every rule below; they differ only in factor levels.

The whole contract, as one tree (axes and sweep points illustrative; the harness documentation, arriving with the harness PRs, owns the full lists):

```
end-to-end benchmark: one instrument, two profiles
│                        (micro: mechanism attribution · realistic: what users feel)
├── a RUN = a workload applied to a fixture under conditions,
│            measuring one system under test
│            (equivalently: one level per factor, in five classes)
│   ├── 1 Data ─ what is logically stored
│   │   ├── provenance ············· synthetic · corpus-derived
│   │   ├── row count N ············ 1k · 100k · 750k
│   │   ├── table count T ·········· 8 · 50 · 140
│   │   ├── payload bytes per row ·· ~100 B · 4 KiB · 32 KiB
│   │   ├── column shape ··········· scalars · +vector · +blob
│   │   ├── topology skew ·········· uniform · power-law
│   │   └── scale factor SF ········ spec-generator shorthand: sets N, delta size,
│   │                                and history depth jointly, recorded as the
│   │                                resulting levels, never as a factor of its own
│   ├── 2 State ─ how the store got that way (anti-showroom)
│   │   ├── F1 aging ··············· bulk-loaded · thousands of small commits
│   │   ├── F2 index existence ····· none · BTREE · FTS · ANN
│   │   ├── F3 index freshness ····· optimized · rows-stale
│   │   ├── F4 deletion history ···· none · heavy, at equal live rows
│   │   ├── F5 compaction recency ·· optimized · not
│   │   └── history depth ·········· commits per branch
│   ├── 3 Workload ─ what the run does to it
│   │   ├── operation kind ········· query shapes (hops, selectivity, width) · writes · branch controls
│   │   ├── delta size ············· rows actually changed
│   │   ├── read/write mix ········· read-heavy · balanced · write-heavy
│   │   ├── contention shape ······· same-key · distinct-key
│   │   ├── arrival ················ unscheduled single-shot · scheduled steady · scheduled bursty
│   │   └── client count k ········· 1 · 4 · 16
│   ├── 4 Environment ─ where it runs
│   │   ├── backend ················ local FS (filesystem + storage class)
│   │   │                              · MinIO (digest-pinned) · real S3 (region + class)
│   │   ├── network position ······· same-host · same-region · remote
│   │   ├── execution surface ······ embedded engine · server
│   │   └── cache condition
│   │       ├── process lifecycle ·· fresh per repetition · long-running-server
│   │       ├── engine preparation · preparation-only · warmed-by-program
│   │       │                        · reopened-after-program · uncontrolled
│   │       ├── OS page cache ······ uncontrolled · program-conditioned
│   │       └── warm-up program ···· none · named program + iterations
│   ├── 5 Protocol ─ how it is measured
│   │   ├── deadline ··············· none · 30 s · 60 s · 180 s
│   │   ├── attribution ············ per-phase on · off
│   │   ├── schedule ··············· manual · earned per rule 5
│   │   ├── repetition reset ······· none · plain copy · APFS clonefile · S3 version undo
│   │   │                              · clone (an empty clone root over the frozen
│   │   │                                fixture, on a local or object-store world;
│   │   │                                under a server the harness starts, over the
│   │   │                                frozen cluster root)
│   │   │                              · rebuild (a graph loaded through a server the
│   │   │                                harness started for the repetition; the
│   │   │                                records before the clone level, planned
│   │   │                                no more)
│   │   ├── timer ················· monotonic
│   │   └── record contents ········ the run-record contract below
│   └── acquisition quantity ······· requested repetitions
│       (recorded; not a factor, run-spec field, point, or cell identity;
│       observed count + dispersion per rule 3)
├── MEASUREMENTS = what a run outputs (the other half of the record)
│   ├── latency ········ p50 · p95 · p99 per workload operation kind, under rule 3
│   ├── throughput ····· operations/s at declared on-time validity
│   ├── answer quality · judge-free floor: verifiable-answer correctness
│   │                    · multi-hop completion
│   │                    (recall/precision@k: future work)
│   ├── cost ··········· $/query decomposed: requests · egress · compute · tokens
│   ├── storage calls ·· counts per RFC 0031 layer-specific action class
│   │                    (logical for embedded · served/physical where exposed)
│   ├── request timing · per-layer, per-action-class cumulative time
│   │                    · matching calibration per layer-specific action class
│   │                    · concurrency witness (physical layer, where captured:
│   │                      max requests in flight per measured span)
│   └── noise residual · measured floor (A/A) · disturbance flags · per-rep spread
├── the RUN RECORD = the run spec + the measurements
│   ├── persists ··· the run spec (fixture · workload · conditions)
│   │                · the SUT (source commit · build profile · engine configuration)
│   │                · the invocation id · the invocation timestamp · the session id
│   │                · backend identity · machine specification (auto-captured,
│   │                  record-level identity, not a factor)
│   │                · dataset-builder identity (version · parameters · fetch digests)
│   │                · the point-identity canonicalization version · full point_id
│   │                · the readable point_name (display only)
│   │                · acquisition status, requested/observed counts, and
│   │                  nullable terminal failed-repetition index/stage/code
│   │                · per-layer presence statements (counts · calibration
│   │                  · timing · witness)
│   │                · directional labels (rule 3) · claim margins (rule 7)
│   │                · the stamped fixture-manifest reference (embedded)
│   │                · raw result rows (one per repetition)
│   ├── cited by every published number
│   ├── immutable from first publication; never appends repetitions
│   └── sufficient for a stranger to rebuild the run
├── BACKENDS, one job each
│   ├── MinIO ······ repeatable rig: real S3 semantics at local latency;
│   │                sweeps and comparisons run in numbers; never simulates faults
│   ├── real S3 ···· truth: scheduled, budget-capped subset; distributions
│   │                and trend, never single-run headlines
│   └── cross-check  Σ class(count[layer,class] × calibration[layer,class])
│                    ⇒ predicted cumulative time for that same layer, reconciled
│                    against observed cumulative time; any nonzero class without
│                    calibration makes reconciliation unavailable, never partial;
│                    elapsed joins only in serial windows, read from the
│                    concurrency witness (no witness ⇒ no elapsed reconciliation);
│                    logical-only records make no physical fan-out/request claim
├── ADDING A CASE = definition, not wiring
│   ├── new point ······ schema-versioned declarative YAML case definition;
│   │                    its parsed, default-materialized identity projection
│   │                    is its registration; acquisition quantities and
│   │                    display prose do not enter point identity; the
│   │                    Environment levels come from the run, not the case
│   ├── new scenario ··· implements the harness interface; verification
│   │                    has no default; unprovable work cannot be added
│   └── inheritance ···· every rule below applies to every case structurally
└── SEVEN PROTOCOL RULES · violation = invalid number (1-4, 7)
                           · nonconforming practice (5-6)
    ├── 1 open-loop driving ······ scheduled dispatch; on-time validity declared;
    │                              an off-schedule run is invalid, not slow
    ├── 2 release-build guard ···· wall-clock only from release builds, guard-
    │                              enforced; counts are build-profile-independent
    ├── 3 reps + dispersion ······ bare means banned; one complete declared
    │                              cache condition per cell; small samples
    │                              labeled directional
    ├── 4 identity on numbers ···· backend + machine spec named; different
    │                              identities never compare silently
    ├── 5 manual before automatic  a schedule is earned by understood variance,
    │                              never default
    ├── 6 this instrument ········ never gates, at any CI stage; gating stays
    │                              with the counting instruments per RFC 0031
    └── 7 effects clear the floor · a claimed effect exceeds the session's
                                   A/A noise floor by a declared, persisted
                                   margin, or reads "no detected effect"
```

## Motivation

**Counting is specified and arriving; time, cost, and quality have nothing yet.** The repository's measurement foundation is storage-call counting:
[RFC 0031 §11](0031-comparative-cost-harness.md#11-amendment-2026-08-16-the-counting-side-as-built)
records the DST counting golden, the calibrated real-backend ceilings first
explored in PR #503, their implementation evidence, and their division of
roles. Those instruments answer "how many calls"; this RFC builds the next
layer by applying the same discipline to the questions users ask next: "how
fast, at what throughput, at what cost, with what answer quality, on a
realistic workload against a named backend". Stating the rules first, in the
counting instruments' spirit of determinism and checkability, is what lets
those numbers be published with the same confidence the counts already enjoy.

**Unstated rules, not weak systems, are what discredit benchmark numbers.** Benchmark history shows what happens without stated rules. Database benchmarking (LDBC SNB, SIGMOD 2015 and VLDB 2022; "Fair Benchmarking Considered Difficult", DBTest 2018) catalogues the same mistakes recurring for decades: drivers that hide the worst latencies, setup work left untimed, backends left unnamed, debug builds, bare averages. Agent-memory benchmarking (the public LoCoMo scoring disputes) shows where that ends: the harness decides the ranking, not the system, and every number starts a public fight. Both fields agree on the fix: write the rules down before producing numbers, so any reader can check a number against them. This RFC is that write-down, for the one instrument whose numbers leave the repository.

## Guide-level explanation

> Reading convention: a term set in ***bold italics*** is being defined at that exact spot, once. Afterwards it appears in plain text.

### Definitions

In dependency order; each entry depends only on plain English, terms the Summary defines, or entries above it.

- **End-to-end benchmark**: the instrument this RFC specifies. It measures both elapsed time and storage calls per run, and is distinguished from the repository's call-counting instruments by measuring time at all. End-to-end names the path: every run drives omnigraph's public surface, so every number includes the full request path a user pays.
- **Factor** (in the design-of-experiments sense): one parameter under the benchmark's control. A run fixes every factor at one ***level*** (a factor's chosen value): row count is a factor, 100k is a level of it.
- **Acquisition quantity**: a control over how much evidence one invocation collects, not what experiment it performs. The requested repetition count is the initial and only acquisition quantity. Requested and observed counts are persisted, but changing only the requested count keeps the same run spec, point, and cell: a 5-repetition and a 20-repetition invocation add evidence to the same series.
- **The five factor classes**: every factor belongs to exactly one of five classes, named by the question it answers: **Data** (what is logically stored), **State** (how the store got that way), **Workload** (what the run does to it), **Environment** (where it runs), **Protocol** (how it is measured). A run description missing any class is not a run description.
- **Dataset builder**: the versioned program that obtains the logical data a run measures against by generating it, fetching digest-pinned inputs, or transforming pinned inputs. Generated data is reproducible as logical content from the same builder version and parameters; generated identifiers, timestamps, and substrate encodings may make rebuilt fixture bytes differ. Fetched inputs remain pinned by content digest in the ***artifact archive*** (the repository-side, append-only store of fetched inputs), because origins vanish and a digest that resolves to nothing is a citation to nothing; transforms record their pinned inputs. The builder identity (version, parameters, and fetched-input digests) is persisted with every run and determines the logical input, not the physical bytes of a built store.
- **Fixture**: the built store realizing the Data and State classes. Its ***logical fixture identity*** is the dataset-builder identity plus its Data and State levels; this identity enters the run spec and `point_id`. Validation proves the logical content with a logical digest over user-visible content, schema, and structured index inventory, and validates the declared State realization separately. Its ***physical fixture identity*** is the stamped digest and inventory of the exact built store. Physical identity is persisted for audit and reset verification but does not enter `point_id`, so logically equivalent rebuilds remain one measurement series even when their bytes differ. Under the `clone` reset the physical identity is the frozen fixture's object listing (every key with its ETag) and its logical digest; a run opens the frozen fixture read-only, verifies both before the first repetition, and verifies the listing again after the last. Under a server the harness starts at that level the repetitions read the ***frozen cluster root***, the storage root of a cluster, with its ledger and its one graph, into which the fixture was loaded once through the product's own server and which nothing writes afterwards: its physical identity is its object listing, verified at the same two moments, and its logical witness is the row count of every node and edge table against the frozen fixture's.
- **Conditions**: the Environment and Protocol classes taken together: where the run executes and how it is measured.
- **Backend**: the storage world the engine runs against during measurement; always a storage layer (an object-store implementation, local or real), never a harness layer.
- **Backend identity**: the naming a number's storage backend must carry: backend kind plus the filesystem and storage class for a local filesystem, image digest for a local object store, or region and storage class for real S3. Generic words ("local", "disk") are not a backend identity.
- **Run spec**: a run's complete experiment identity: its logical fixture, workload, and conditions (one level for every factor), excluding acquisition quantities and display prose. Before identity is computed, the schema-versioned YAML case is parsed into typed fields and every default is materialized. The authoritative ***point id*** (`point_id`) is the full SHA-256 digest of the versioned canonical serialization of that typed run spec; the canonicalization version and full run spec are persisted, and readers fail closed if equal digests accompany unequal specs. The ***point name*** (`point_name`) is a readable display string only: it may include a short digest, but it is never a key and may collide. Runs sharing a `point_id` are one measurement series; changing only requested repetitions does not create a new point. Repetition reset is a Protocol factor, so the `clone` level and the `rebuild` level are each a new point beside the restore levels and their records a new series; no record of a restore level is reinterpreted. Design of experiments calls the spec a treatment or design point.
- **Scenario**: a named family of run specs sharing one workload shape; a scenario crossed with levels yields specs. (RFC 0037 separately types Scenario inside the DST harness; that narrower sense is unchanged there.)
- **Profile**: a canonical region of the instrument's space of run specs, given a name so it can be invoked without reciting factor levels, and decidable from a spec's levels alone. Two profiles are defined, in exact level names. The **micro profile** is the region where arrival is "unscheduled single-shot", Data provenance is "synthetic", and Protocol attribution is "per-phase on": it attributes cost to mechanisms. The **realistic profile** is the region where arrival is "scheduled steady" or "scheduled bursty" and attribution is "off": it measures what users feel. Both drive the public surface. The engine's merge phase-timing seam has shipped; the first harness runner may consume it through the embedded engine surface while equivalent server exposure remains later API work, without creating a different instrument. A new profile is a definition, not a new instrument.
- **Run**: one execution of the end-to-end benchmark, under at most one profile. A spec falling in neither profile's region is a valid run, named by its full spec; profiles are named regions, not a partition.
- **System under test (SUT)**: what the run measures: the engine's source commit, build profile, and engine configuration (feature flags, enabled techniques, and every admitted effective runtime setting such as the bounded `LANCE_MEM_POOL_SIZE` representation). Deliberately outside the run spec: the spec describes the experiment, the SUT is the subject. The SUT is the product binary of one commit: the `omnigraph` CLI for the embedded surface and `omnigraph-server` for the served one, built from a clean tree with the repository's release packaging spellings; the harness drives that binary as a separate process and never measures an engine linked into itself, so one harness build measures any commit, and the commit, build profile and storage identity it records are read from the binary's own `version --json`. A server the harness starts has no version document of its own: the record names it by the digest of its executable, and its commit and build facts are those the `omnigraph` binary beside it reports. Equal specs with different SUTs compare systems (a fix verdict, a regression); equal SUTs across a sweep compare scaling.
- **Session**: one harness invocation batch on one machine, bounded by a ***session id*** the harness mints at batch start and persists in every record the batch produces.
- **Run record**: the immutable persisted description of one invocation: its run spec plus the measurements produced. One record holds the invocation's repetition rows; repetitions are never separate records and are never appended after publication. A `complete` record has exactly the requested number of fully verified rows. If repetition `k` fails after a non-empty verified prefix, a `censored` record may persist only rows `0..k`, stores `failed_repetition: k` plus a closed stable stage and canonical error-code token, and is permanently ineligible for performance claims; a failure at repetition zero publishes no record. A sample that reached the measured-operation settlement boundary but did not complete verification is not a row. The CLI remains failed when it publishes censored evidence. This prevents trimming or later mutation from shifting a cited percentile. The record is the citation target for every published number, but only records satisfying the complete claim policy may support such a number: acquisition must be complete and every required SUT/build proof, including effective-codegen proof, must be present. Acquisition completeness alone never sets global claim eligibility. The run spec remains the results table's ***natural key*** (a key formed from the data's own attributes rather than assigned), and `point_id` is its canonical persisted identifier: records with equal specs are directly comparable and form one series over time. Requested repetitions is invocation acquisition metadata and observed repetitions are the record's raw rows; neither changes point identity. One record is identified uniquely by an ***invocation id*** the harness mints when the invocation starts: globally unique by format (ULID-class), so identity never rests on clock resolution and the id alone may key derived surfaces; the id and the invocation timestamp (ordering only) are both persisted fields. A record's home is the ***store*** the run names: one local directory or one object-store prefix that holds the clone roots and the cluster roots of the repetitions in flight, the records and the product binaries per commit and, unless the run names another place for them, the frozen fixtures. A record is written there once, by a put that fails when the key exists, so a store's records are append-only by construction; the records of two stores are one series only where rule 4 lets their identities compare.
- **Cell**: one (run spec, SUT) pair's samples: every number in a cell shares every factor level and the subject ("series" is reserved for the spec grain: a point's records over time). Dispersion, cache-condition, and sample-count obligations attach at cell grain.
- **Sweep**: a series of runs varying one factor's level, every other factor pinned. The only shape from which a scaling claim ("cost grows with X") may be read.
- **Showroom fixture**: a store built fresh and clean immediately before measurement. It understates the costs a production store carries, the way a showroom car understates ownership; the State class exists to forbid measuring only showrooms.
- **Fixture-state axes (F1 to F5)**: the five history effects a real store accumulates and a showroom fixture lies about: **F1** fragmentation and aging (the same content bulk-loaded versus written as thousands of small commits), **F2** index existence and type, **F3** index freshness (rows written since the last index optimize), **F4** deletion history (deletion-vector accumulation at equal live rows), **F5** compaction recency.
- **Cache condition**: the complete identity-bearing description of cache preparation before measurement: process lifecycle, engine preparation, OS page-cache condition, and the named warm-up program plus iteration count. These axes do not collapse into one `cold`/`warm` label. **Process-cold** is only a display label for a fresh process per repetition with preparation-only engine state, no declared warm-up program, and an uncontrolled OS page cache; normal engine open and scenario verification-preparation reads may already have populated engine and OS caches. **Warm** runs the named read-only program inside every repetition and measures with the same handle. Its `program-conditioned` OS page-cache level records a treatment—the named reads ran immediately before measurement—not a proof that every touched page remains resident or any statement about pages outside the read set. **Post-reopen** runs that program, drops the handle, and reopens before measurement; it claims a reopened handle, not cache invalidation. A fresh process proves nothing about OS page, device, object-store, or remote-service caches. A page-cache-cold level may be added only together with a named backend/platform control and a post-control eviction witness; absent both, the harness refuses the claim rather than approximating it. **Storage-cold** is neither supported nor representable: even witnessed OS page-cache eviction would not prove device, object-store, or remote-service cache state.
- **Open-loop driver**: a workload driver that dispatches each operation at its scheduled time regardless of whether earlier responses have returned. Its opposite, a closed-loop driver, sends the next request only after the previous response, and therefore pauses exactly when the system stalls, silently deleting the worst latencies from the percentiles (the effect known as coordinated omission).
- **On-time validity rule**: a workload's declared bound on schedule slip under open-loop driving (the LDBC SNB v2 form: 95% of operations start within one second of schedule). A run that cannot sustain its schedule is invalid, not slow.
- **Noise floor**: the per-metric delta distribution between two same-spec, same-SUT invocations inside one session (an A/A pair). A floor is computed per metric and gates claims about that metric only (a floor measured on medians says nothing about a tail percentile); it licenses comparisons at its own spec, the cell it was measured in, and applying it to any other spec is an extrapolation that must be stated as such. ***Disturbance flags*** (recorded indicators that the machine was busy or thermally constrained during a run) travel with the floor. An effect that does not clearly exceed the applicable floor is not a detected effect.

### The factor classes, concretely

The axes and sweep points live in the contract tree above (Summary); this section carries only what the tree cannot: the commitments.

**Fresh fixtures flatter; published numbers report the aged store too.** Separating Data from State is the anti-showroom commitment: fixtures must be buildable at both ends of the fixture-state axes, and a published number reports both ends where they differ materially, since a real store lives between them.

**The tree's field list is normative.** The run record's persisted fields are enumerated in the tree's run-record branch; the field list is normative, not illustrative: a record missing any field is invalid, where conditional fields (marked "where captured") satisfy the requirement by stating their absence. Served records use the explicit evidence substitutions and absences defined below.

**Machine specification is record-level identity, not a factor.** For embedded execution it is auto-captured at run time; served records keep declared server machine facts separate from observed client machine facts, and a server the harness starts runs on the harness's own machine, whose captured specification is the record's. A checked-in case definition cannot assign these record-level facts; keeping it outside the spec lets a definition assign every factor, lets one point's series span machines visibly, and loses nothing: rule 4 already forbids silent cross-machine comparison.

**An embedded fixture is validated once, before measurement.** Every fixture build ends with a validation pass: row counts per table match the spec, declared indexes are present and covering, fetched artifacts match their pinned digests, the declared State realization is checked, and both a logical-content digest and a physical store digest and inventory are computed. Validation ends by writing the ***fixture manifest*** (the logical fixture identity, both digests, the physical inventory, and a validation stamp); a fixture is ***frozen*** exactly when a stamped manifest exists, and run records reference fixtures by their stamped manifests, so a crash between validation and the stamp leaves an unusable build, harmlessly. A fixture that fails validation never freezes. This is deliberately separate from per-run verification (the case interface's verify obligation): fixture validation asks "is the world right?" once; run verification asks "did the run do real work?" every time. A wrong world validates no work, however real.

A frozen fixture lives in the store, or in a ***bases location*** the run names, under a directory for the internal schema version it is written in and at a key derived from its logical fixture identity, the place it lives in and the storage format the fixture is written in (the internal schema version, the Lance writer version, the full-text analyzer generation), never from the source commit that built it: the storage format changes rarely, so one frozen fixture serves every commit that writes that format, and a commit that changes the format gets a fixture of its own, in a directory a listing and a lifecycle rule can tell from the others. A run may name several bases locations: the fixture is looked up in each in the order named, and one that is in none is built in the last, so a run that may not write a shared location names it first and reads what it holds. It is built where it lives, by the harness's own dataset builder (the engine the harness links, whose storage format the key names; the product binary is measured, never asked to build), because a branch inside a graph records its source by full URI and a fixture built at one root and copied to another would read its own branches from the wrong place. A hit lists the frozen fixture, compares every key and ETag with the manifest, opens it read-only and recomputes the logical digest; a mismatch is refused as corruption, never rebuilt in place. Under the `clone` reset no repetition touches the frozen fixture: each one opens an empty clone root over it (the [graph shallow clone RFC](2026-11-10-graph-shallow-clone.md)), in the store, named by the invocation and the repetition index, witnessed empty before the open, removed after the repetition completes and kept for inspection when it fails outside the harness's containment. The storage of a clone is built before the repetition's clock starts, so the one listing of the base it costs is outside every measured step; every step of the program is its own product process over the clone, so a `--- restart` is never the measured step and a restart elsewhere in the program is a no-op.

Read-only served acquisition uses an externally provisioned graph and a typed
deployment receipt binding endpoint digest, graph, dataset recipe/logical
witness, backend and declared server artifact/build facts. It does not remotely
verify those facts or invent an embedded fixture manifest. Client build and
machine observations remain separate; absent server observations stay absent.
Such records are explicitly `declared-deployment` and claim-ineligible. Their
server lifecycle is long-running with no reset, engine preparation is
uncontrolled without an executed read prefix, and server OS page-cache state
is always uncontrolled. A fresh client process proves no server restart or
cache reset. The complete query program must be read-only, including suffixes
and loop bodies, or write only unpublished commits (`as commit`) that the
suffix verifies at their snapshot and drops, so no repetition changes the graph
the next one sees; provisioning and every write that advances a branch head
remain outside acquisition. An unpublished write measures the write's engine
work without its head publication; its receipt records `published: false`.
The served interval includes request serialization on the client, the server's
response encoding and the row decoding on the client; the embedded interval
ends at the engine's Arrow batches, before any JSON rendering. Served and
embedded points are never pooled, and their timings are not comparable beyond
that difference. With zero warm-up reads the measured request also carries the
client's connection setup (TCP, and TLS over HTTPS).

The `rebuild` reset is the level of the records written before a server the
harness starts ran at `clone`; the harness plans no new run under it, and its
records keep their meaning. Under it the harness started the server itself,
once per repetition, and nothing was provisioned beforehand. A repetition applies a
cluster of one graph with the fixture's schema onto an empty root in the
store, a directory of a local store or a prefix of an object store, with
the product's own `omnigraph cluster apply`, starts the build's
`omnigraph-server` on it, executes the dataset recipe through the server,
counts every node and edge table there against the frozen base's rows, runs
the workload, stops the server and removes the root. The process lifecycle is
fresh per repetition and the network position is same-host. The workload may
publish writes and run a measured concurrent block, since no repetition reads
a graph another one wrote. The frozen base is built or found in the store as
for a `clone` point of the same scenario and the server never opens it: it
supplies the logical digest the point binds and the expected row counts, so
what the server holds after the load is witnessed by row count per table,
not by a logical digest. The record's SUT is the product binary with the
digest of the server executable the run started; a started server that names
another source commit than the product binary fails the repetition. The
machine is observed on the harness's host; the backend is probed there for a
local store and declared by the run for an object store, as for a `clone`
point. The storage-call layers are
stated absent as `server-counters-not-exposed`, every repetition row carries
the server process's peak resident memory over its whole life in the
repetition, the dataset load included, and the record is claim-ineligible. The
cluster apply, the dataset load and the server's start and stop are outside
every measured interval; the server OS page-cache state stays uncontrolled.
Over an object store the server renews the lease of its admission while it
serves, and those requests are inside the measured interval.

Under the `clone` reset a server the harness starts loads nothing: it reads
the frozen cluster root as an engine repetition reads the frozen fixture.
The frozen cluster root is built once, by the steps a `rebuild` repetition
takes before its workload: a cluster of one graph with the fixture's schema
applied onto an empty root with the product's own `omnigraph cluster apply`,
the build's `omnigraph-server` started on it, the dataset recipe executed
through the server, and every node and edge table counted there against the
frozen fixture's rows. The server is then stopped, so that nothing holds the
root, and a stamped manifest freezes it as one freezes a fixture: it holds
the root's object listing, the row counts, and the source commit and
server-executable digest of the product that built it. It lives where a
frozen fixture lives and is built there, never copied, for the reason a
fixture is. Its key is derived from the frozen fixture's terms, with the
storage format the building product reports, and from the digest of the
cluster's declaration, which names the workload's actors; the builder's
commit is recorded and never keyed, so every commit that writes that storage
format reads the same bytes. A repetition starts the build's
`omnigraph-server` on an empty clone root under the store's `servers/` with
the frozen cluster root as its base (the [graph shallow clone
RFC](2026-11-10-graph-shallow-clone.md), A server on a clone root), runs the
workload, stops the server and removes the root. The process lifecycle is
fresh per repetition and the network position is same-host. The workload may
publish writes and run a measured concurrent block, since every write lands
in the repetition's own root and no repetition reads a graph another one
wrote. The point binds the frozen fixture's logical digest, as a `rebuild`
point does; what the server reads is witnessed by the row counts taken at the
build and by the listing, which the harness compares with the manifest before
the first repetition and after the last, failing the run on a difference. The
record's SUT, its machine and backend observations, its absent storage-call
layers and its claim-ineligibility are those of a `rebuild` record, and every
repetition row carries the server process's peak resident memory, with no
dataset load in it. The server's start and stop are outside every measured
interval, and with the start the building of the storage, whose listings of
the base follow the base's object count; the server OS page-cache state stays
uncontrolled. Over an object store the lease of the server's admission is
renewed in the clone root, inside the measured interval as under `rebuild`. A
build whose server cannot start on the frozen cluster root, because it takes
no base or cannot read the base's ledger, fails the run with the server's own
refusal; the harness builds no second root for that build.

### Backends

- **Local filesystem**: the developer smoke and calibration backend. Its identity includes the exact filesystem and storage class. Local-only conclusions are provisional under rule 4 and never substitute for the MinIO or real-S3 evidence required for a backend claim.
- **MinIO**: the repeatable rig. Real S3 request semantics at local latency, cheap enough that comparisons and sweeps run in numbers. Never simulates faults; fault injection belongs to the DST harness (RFC 0032, RFC 0037). CI's rig is RustFS, the same request semantics under the same tests.
- **Real S3**: the truth. Scheduled runs on a budget-capped scenario subset produce latency distributions and a regression trend over time, never single-run headline numbers, because a single real-network observation is weather, not climate.

The embedded surface reaches MinIO and real S3 through the `clone` reset: the store is an `s3://` prefix, the frozen fixture a prefix inside it or inside a bases location, and each repetition an empty clone prefix inside the store; the store and the bases locations are of one kind, so one declared backend describes them all. The served surface reaches them through the `rebuild` reset, where each repetition's cluster root is an empty prefix under the store's `servers/`, written by the product's own apply and deleted after the repetition, and through the `clone` reset, where it is an empty clone prefix there over the frozen cluster root. The backend is then named by the store, as rule 4 asks, and no scenario definition names it: a scenario is what is measured, the run says where.

**Wall-clock is one measurement dimension; storage-call counts are the other.** The harness adopts both of RFC 0031's action
vocabularies unchanged. Logical operations use `get`, `put`, `put_part`,
`head`, `list`, `delete`, `copy`, `rename`, and logical multipart
complete/abort. Physical attempts use HTTP `GET`, `HEAD`, `LIST`, `PUT`,
`POST`, and `DELETE`, refined into multipart initiation, part upload,
completion, abort, and copy where RFC 0031 does so. Retries and multipart
fan-out make those layers and vocabularies differ; there is no implicit
logical-to-physical class mapping. The logical layer is mandatory for embedded execution. A served
record may omit it when the public server API exposes no counting seam; it
records `server-counters-not-exposed`, never zero or client-side substitutes,
and remains claim-ineligible. The physical layer is recorded where the backend
seam exposes it, and
a record states per layer whether it is present or absent, never silently
conflating the two. Counts land in the same record beside the timings, as
measurement columns, not gates: RFC 0031's comparator remains the only pinned,
gating count.

The cross-check compares like with like, with every operand recorded. A
***latency calibration*** is a map keyed by `(measurement layer,
layer-specific action class)`: logical keys come only from RFC 0031's logical
vocabulary, and physical keys come only from its physical request vocabulary.
It is measured by the harness under the record's backend identity and
conditions and persisted in the record. No calibration is translated or
shared across layers. For one layer `L`, predicted ***cumulative request time*** is
`Σ class(count[L,class] × calibration[L,class])`. The observed side is the
matching per-operation-class cumulative time at layer `L`; summing those cells
produces the observed layer total. A nonzero counted class without a matching
calibration or observed timing makes reconciliation for that entire layer
unavailable—implementations never drop the class or substitute another
class's calibration. Physical-layer reconciliation includes retry and
multipart fan-out directly in its attempt counts. Logical-only reconciliation
compares logical counts, calibrations, and timings and makes no claim about the
number or duration of physical attempts. It therefore defines neither a
fan-out allowance nor a hidden-physical-request finding. A material residual
may be reported only for a layer whose complete inputs are present, and the
finding names that layer.

Elapsed wall-clock joins the reconciliation only inside a ***serial window***:
a ***measured span*** (one repetition's measured window) whose ***concurrency
witness*** reads one. The witness records the span's maximum number of physical
storage requests simultaneously in flight; logical operations have no such
witness because one logical operation can fan out into concurrent physical
requests. In a serial window cumulative request time is at most elapsed time,
and the gap is attributable non-storage time such as engine compute between
requests. Where the witness exceeds one, cumulative time may exceed elapsed
time by up to the concurrency achieved, so only cumulative-versus-cumulative
reconciles. A single operation is not automatically serial. A record without
the physical layer carries no witness, so elapsed reconciliation is
unavailable rather than assumed. This is the same-ruler pattern recorded in
[RFC 0031 §11](0031-comparative-cost-harness.md#11-amendment-2026-08-16-the-counting-side-as-built).

**Cost is a decomposed, priced column.** The realistic profile's cost column decomposes into storage requests, egress, compute, and, for workloads whose answers involve a language model, token spend; each component is priced against a dated price table recorded with the run, so a cost number carries its own exchange rate the way RFC 0031's pricing does.

### Answer quality: the initial step

**The floor is script-checkable.** The realistic profile's first quality metrics are ***judge-free*** (computable by a script against labeled data, no language model scoring in the loop): answer correctness by exact or containment match on questions with verifiable answers, and multi-hop completion rate (whether a question needing a chain of connected facts got the full chain assembled; the question-list artifact carries, per multi-hop question, its expected chain members, so a script checks assembly against labels rather than judging it). Question lists are versioned repository artifacts, part of the Data class's identity like any dataset. Language-model judges are deliberately excluded from this initial step: the agent-memory tradition's published disputes show judge choice alone can flip rankings, so judge-based scoring waits for the dedicated quality document and its control battery (see Non-goals). Retrieval-level metrics (recall and precision at k against curated evidence sets) are future work: they need per-question evidence-set curation, a real investment that should not gate the first result row (see Future work). This section defines the floor the first published result row must meet; it does not cap what later adds.

### The initial workload: branch merge

**The instrument's first shipped content is branch-merge measurement, under the micro profile.** Branch merge is the branch control that agent workflows depend on, and the operation with a live latency problem, so it is the first workload the instrument must measure well. The initial state comprises four things. **Fixtures:** at minimum one small unindexed shape and one large indexed shape, frozen and reproducible through the dataset builder. **Scenarios:** the delta sweep (does merge cost track the change or the table), the table-count sweeps at pinned and full divergence (the per-table taxes), and an all-diverged composite. **The noise floor:** an A/A pair per session, so every reported effect has its floor. **Baselines:** records on unmodified main, taken before any merge optimization lands, so every future improvement has its before-picture in the same table it will be judged in. Acceptance for the initial state: from its records alone, a reader must be able to determine whether merge wall-clock and merge storage-call counts scale with table size or with delta size; records whose effects sit below the session floor satisfy acceptance as "no detected effect at these scales", which is itself a determination. The named run set and its parameters live in the harness documentation (see Non-goals).

### Adding a case: definition, not wiring

**Protocol compliance is structural.** Authored single-operation workloads use
one `gqt-v1` adapter. Ordinary GQT dataset files describe schema, seed and
preparation; schema-less query files describe reads, the selected operation,
and explicit following verification. Versioned case YAML references those
files and supplies the Protocol levels the case owns: attribution, deadline,
and selected ordinal plus the exact operation header/body echo. The
Environment levels are the run's: the store names the backend, the target
names the execution surface and the network position, and the repetition
reset follows them (`clone` on a store and under a server the harness starts
on a clone root, `none` against a provisioned server; `rebuild`, under a server
the harness started on an empty root and loaded, is planned no more); the harness
materializes every one before identity, so a case definition carries no
environment and one case is one point per environment it runs under. The adapter
refuses moved/changed selectors, ambiguous repeated selections, prefix writes,
and missing explicit verification rather than supplying a default oracle.

The harness freezes contents, derives cache treatment from executed prefix
reads/reopen, and binds final `point_id` only after dataset construction,
cache validation, or served receipt binding supplies its logical witness. Syntax-only planning therefore
reports a pre-build experiment digest, not a final point ID. Paths, display
names, repetition counts, physical tree bytes, and cache hits remain outside
point identity. The current logical-equivalence domain includes all live
branches' current keyed contents and normalized two-parent history topology;
it excludes generated unkeyed edge IDs and historical row images. Registered
fixed sources additionally retain an identity-aware export digest before
preparation. These limits must remain explicit in the record and documentation.

The infrastructure still owns release admission, process/reset containment,
identity, records/archive/projection, dispersion, and deadline enforcement.
A new authored GQT workload needs no Rust scenario module. A future execution
kind outside this adapter's envelope must implement the same protocol
obligations rather than silently approximate unsupported work.

## Reference-level design: protocol rules

Each rule states what it forbids; violating a measurement rule (1 to 4, 7) makes a number invalid, not merely unpolished, and violating a process rule (5, 6) makes the practice nonconforming, with the number-level consequence stated in the rule.

1. **Open-loop driving with on-time validity.** Applies when the workload is scheduled (the realistic profile); a single-operation workload has no schedule to violate. Every scheduled-workload latency or throughput claim comes from an open-loop driver, and each workload declares its on-time validity rule. Numbers from an invalid run are unpublishable.
2. **Release-build guard (wall-clock only).** The benchmark adapter owns this guard even when it shares a production GQT executor with correctness tests; the GQT runner does not acquire benchmark wall-clock. A wall-clock number is recorded only from a release-profile build, and the harness makes recording from any other build profile impossible without deliberately bypassing a guard. Wall-clock numbers from different build profiles never compare. Storage-call counts are the exception by nature: counting is build-profile-independent (the same operations issue the same calls at any optimization level), so counts may be compared across build profiles; this is RFC 0031's timing-versus-counting separation applied per dimension.
3. **Repetitions, dispersion, controlled cache condition.** Every wall-clock cell reports its repetition count and a dispersion measure (percentiles, or median with minimum and maximum); bare means are banned, per DBTest 2018's guidance that means reported without dispersion mislead. A cell declares its complete cache condition, and every repetition must actually execute under it: mixing process lifecycles, engine preparation, page-cache conditions, or warm-up programs invalidates the cell. A tail percentile requires a sample count that supports it: p95 at least 20 samples (RFC 0031's rule), p99 at least 100; smaller-sample cells are directional evidence only, labeled so in the record. The requested repetition count is sample quantity, not cell identity: changing only that target keeps the same point and cell, while every record persists both requested and observed counts.
4. **Identity on every number.** Every published number carries its backend identity and its machine specification; numbers from different backends or machine specifications never compare silently. Conclusions drawn only from a local backend are provisional and labeled so.
5. **Manual before automatic.** The benchmark runs manually until its run-to-run variance is understood; only then may it earn a schedule, because automating un-understood variance automates the production of noise. Numbers produced by a schedule that was not earned this way are unpublishable. All scheduling (nightly MinIO runs, the real-S3 trend series, alerting) is a separate later change gated on that understanding.
6. **This instrument never gates.** GQT parsing, declared result assertions, and benchmark-adapter integrity tests remain ordinary correctness gates; they do not gate on measured performance. No measurement from this instrument gates anything, at any CI stage. Wall-clock never gates because timing variance on shared runners converts a gate into a lottery; this instrument's per-run counts never gate because they are unpinned measurement columns, and turning an unpinned measurement into a gate would recreate the counting golden without its review discipline. Count-based gating belongs to the counting instruments, at the stages RFC 0031 §§6 and 11 assign them (RFC 0031 states its harness is a release gate and an on-demand tool, not a per-PR performance gate, aside from one deliberately bounded structural guard it mandates; this RFC neither adds a gate nor moves one). The number-level consequence: a number produced by this instrument stays a valid measurement even when misused as a gate; the gate is what must be removed.
7. **Effects clear the floor.** Every comparison-bearing claim (a fix's effect, a regression, a difference between systems) must exceed the applicable per-metric noise floor by a declared margin, and the margin is itself persisted: a protocol-level default, or a per-claim declaration recorded beside the citation, never an after-the-fact choice. An effect below floor-plus-margin is reported as "no detected effect", never as a small effect. The floor is itself a recorded measurement, so every effect claim carries its own denominator.

## Relation to existing instruments

**RFC 0031 owns the counting instruments; this RFC adds only above them.** The repository has two other measurement tools: the logical-cost comparator and the real-backend qualifier (both call-counting, both owned by RFC 0031 §§6 and 11, which this RFC adopts by name and re-specifies nothing of). Three tools produce three kinds of number, and this instrument's two profiles differ again, so measurement-bearing prose should name which tool (and, for this one, which profile) a number came from; "the benchmark" unqualified hides exactly the fact a reader needs. One term boundary is restated for visibility: RFC 0037 separately uses "instrument" for one built capability inside the DST harness; that narrower, harness-internal sense is unchanged there, and this RFC's use is always the whole measurement tool. If review finds any sentence here in tension with RFC 0031, RFC 0031 wins and this RFC is the document to fix.

## Non-goals

- **Per-scenario detail of the micro profile.** Its scenario families and standard run sets live in the harness documentation; this RFC governs how any run is recorded and published, not which runs exist.
- **Dataset choice.** LDBC-generated graph, agent-memory-shaped corpus, or both is a later decision; this RFC only requires that whatever is chosen comes through a dataset builder (generated or digest-pinned) and that its identity lands in the Data class.
- **Quality metrics beyond the initial step.** The judge-free floor is specified above; everything past it (language-model judges and their controls, baseline batteries, task-type splits) is a discipline with its own credibility rules and gets its own document.
- **Replacing existing tools.** `helpers::cost`, `benches/scenarios.rs`, and RFC 0031's harness remain the right tools for their jobs.
- **Automation machinery** (gated behind protocol rule 5).

## Invariants & deny-list check

Docs-only methodology RFC: no product behavior, storage format, wire protocol, or API change. No Hard Invariant is touched and no deny-list item is brushed.

## Drawbacks & alternatives

**Discipline overhead is the price; the alternatives cost more.** This RFC has two costs. First, bookkeeping: every run must carry its full spec, where naming a file by hand is easier. Second, and sharper: the validity rules will sometimes reject a run someone liked: a number that broke a rule may not be published, even when it looks good.

Three alternatives were considered and rejected. **No rules:** Motivation documents where that ends. **One RFC for every measurement tool:** the counting tools already have their rules under RFC 0031, and one tool should not have two rulebooks. **Micro and realistic as two separate instruments:** an earlier draft did exactly this; the five-class model then showed the two differ only in factor levels, so the single instrument with two profiles replaced it.

## Reversibility

**Cheap now, hardening at first citation.** Cheap to revise while claims are internal: amending documentation is one PR. It hardens exactly when published claims start citing run records, since a cited record cannot change retroactively without orphaning the claims built on it; rule changes after first publication therefore version the run-record contract rather than editing it in place. A new level of an existing factor is not such a change: the `clone` reset adds one optional field (`base`, the frozen base's evidence) and one system-under-test shape (`product-binary`), both absent from every record of a restore level, it yields new point ids, and every record of a restore level keeps its meaning; no published claim cites a run record yet, so the run-record contract keeps its version. The `rebuild` reset is the same kind of change: it adds one optional field to the `product-binary` shape and to each repetition row (the digest of the server executable), absent from every other record, and it yields new point ids. The `clone` reset under a server the harness starts is that kind of change again: the `base` field then holds the frozen cluster root's evidence, with the source commit and server-executable digest of the product that built it, the `product-binary` shape carries the server executable's digest as under `rebuild`, and it yields new point ids.

## Future work

- **Retrieval-level quality measurement.** Recall and precision at k against curated evidence sets (the labeled ground truth naming, per question, exactly which stored items a correct retrieval returns). The curation of evidence sets is the gating investment; once they exist as versioned Data-class artifacts, these metrics join the result row beside the correctness floor.
- **Extend the queryable result surface.** Canonical JSON records in the immutable-pointer archive are the source of truth. The shipped local projection rebuilds a fresh OmniGraph generation with one run node per invocation and one benchmark-point node per full `point_id`, exposes bounded fixed queries, and projects acquisition status and claim eligibility. Remote publication is `projection export`: the store's records and the catalogs that declared them as graph JSONL under the projection's schema (`projection/schema.pg`, with the catalog's `Catalog`, `Suite`, `Scenario`, `Fixture` and `Workload` beside the runs, and `Revision` and `Machine` for what built and hosted them), loaded by `omnigraph load --mode merge` into a graph wherever `omnigraph` addresses one, read by the stored queries beside the schema (2026-11-22). Multi-user policy, richer stored comparisons, and time-travel citation UX remain later work; the projection stays disposable and rebuildable from the archive, and the exported graph from the store.
- **Automated running and result management** (schedules, trend storage, alerting), gated behind protocol rule 5 and owned separately from this specification.

## Unresolved questions

- Harness code location (workspace crate versus extension of an existing bench surface): left to the first landing PR.
- The dataset decision (see Non-goals).
- The real-S3 schedule's budget cap and scenario subset (decidable only after manual runs establish variance, rule 5).
- Whether the quality-metrics document amends this RFC or stands alone.

## Decision log

- 2026-11-14: **The `clone` reset level, the store, and the product binary as the SUT**, from the implementation of the graph shallow clone RFC's third rollout phase. Rewritten sentences, each named by the text it replaces: the contract tree's `repetition reset` line gains the `clone` level and the `new point` entry the sentence on Environment levels; Definitions, Fixture, gains the sentence after "even when their bytes differ"; Definitions, Run spec, gains "Repetition reset is a Protocol factor …" before the design-of-experiments sentence; Definitions, System under test, gains "The SUT is the product binary of one commit …" between "the SUT is the subject" and "Equal specs"; Definitions, Run record, gains "A record's home is the store …" at its end; the embedded-fixture paragraph gains the paragraph "A frozen fixture lives in the store …"; Backends gains RustFS as CI's rig and the paragraph "The embedded surface reaches MinIO and real S3 …"; Adding a case replaces "supplies infrastructure: backend, reset, attribution, deadline, and selected ordinal" with the Protocol levels the case owns and the sentence on the run's Environment levels; Reversibility gains "A new level of an existing factor is not such a change …". Rejected: keying the frozen fixture by the engine's source digest, which made every commit rebuild its fixture and no two commits share a base; uploading a fixture built elsewhere, which a branch's absolute source references forbid; a scenario that names its environment, which multiplied the catalog by its environments; measuring an engine linked into the harness, which tied the measured commit to the harness's own build.
- 2026-11-20: **The `rebuild` reset level and the server the harness starts**, from the implementation of the measured concurrent block against a server. Rewritten sentences, each named by the text it replaces: the contract tree's `repetition reset` line gains the `rebuild` level; Definitions, Run spec, replaces "the `clone` level is a new point" with the two levels; Definitions, System under test, gains "A server the harness starts has no version document of its own …" before "Equal specs"; the factor classes replace "Read-only served records use" with "Served records use", gain the clause on a server the harness starts in the machine-specification paragraph, and gain the paragraph "Under the `rebuild` reset the harness starts the server itself …"; Backends replaces "A read-only served record may omit it" with "A served record may omit it"; Adding a case replaces "`none` against a server" with the two server levels; Reversibility gains "The `rebuild` reset is the same kind of change …". Rejected: a writing block on a provisioned server, where every repetition would read the rows the one before it wrote; a writing block through one `omnigraph` process per statement on a store, which is several writer processes on one graph root, a topology the deployment guide tells operators not to run. Left for later: a server over a clone of the frozen fixture, which gives every commit the same bytes at any size and needs the clone operation the graph shallow clone RFC names as its own product change.
- 2026-11-22: **The results graph: the projection's schema as a file, the catalog in it, and `projection export`**, from the benchmark lab's need to read its series without a server or a script. Rewritten sentences, each named by the text it replaces: Future work, "Extend the queryable result surface", replaces "Multi-user policy, remote publication, richer stored comparisons" with the export paragraph. The schema moves from a string in `projection.rs` to `projection/schema.pg`, which the rebuild, the export and `omnigraph init --schema` read as one text; it gains `Catalog`, `Suite`, `Scenario`, `Fixture`, `Workload`, `Revision`, `Machine`, `Level` and `Campaign` with the edges `Declares`, `Groups`, `Uses`, `Executes`, `Defines`, `Ran`, `Has`, `Built`, `MeasuredBy`, `Hosted` and `Produced`; the stored queries live beside it as `.gq` files, and one GQT case runs each as written. A `Scenario` and a `Suite` are keyed by their names and a point by the digest of its run's spec, so an edited scenario stays one node and what was measured stays apart on the points; each run names the scenario it ran, since two case names may measure one point; a point's spec is also written as `Level` rows, one per field, so a query holds any of them fixed. Rejected: a scenario keyed by a digest of its catalog entry, which no record carries, so no run could be tied to a version and an edit returned every run of the scenario once per version; a `--graph` on the harness that writes the graph itself, which would give the harness a location and a credential, where `omnigraph load` already has targets; the archive's own layout as the export's source, which the store does not have (`records/<sha256>.json` is flat); a schema in a Rust string beside a copy in the corpus case, drift between them unchecked. Not changed: the archive and the store as the authority, the disposable generation and its fixed queries.
- 2026-11-23: **The `rebuild` reset level over an object store**, from the implementation of the server the harness starts over an `s3://` store. Rewritten sentences, each named by the text it replaces: the paragraph "Under the `rebuild` reset the harness starts the server itself …" replaces "onto an empty local root" with a root in the store of either kind, replaces "Machine and backend are observed on the harness's host" with the two ways a backend is observed, and gains the sentence on the lease at its end; Backends gains "The served surface reaches them through the `rebuild` reset …" after the sentence on the embedded surface; Definitions, Run record, replaces "the clone roots of the repetitions in flight" with the clone roots and the cluster roots. No field is added: the backend is already a factor of the point, so a served point over an object store is a new `point_id` by its backend alone. Rejected: the first boot from a bootstrap receipt, a library call that would write the cluster with the engine linked into the harness, where the System under test definition asks for the measured commit's own binary, and that deploys the graph in a second step through the running server.
- 2026-12-02: **Bases in places of their own, and the format in a fixture's path**, from runs that must read fixtures they may not write. Rewritten sentences, each named by the text it replaces: Definitions, Run record, replaces "that holds the frozen fixtures, the clone roots and the cluster roots of the repetitions in flight, the records and the product binaries per commit" with the clone roots, the records and the binaries first and the fixtures "unless the run names another place for them"; the paragraph "A frozen fixture lives in the store …" gains the bases location, the directory for the internal schema version, the place among the key's terms, the sentence "A run may name several bases locations …", and the store as the place of a clone root in its clone sentence; Backends replaces "the frozen fixture a prefix inside it, and each repetition an empty clone prefix beside it" with the bases location, the clone prefix inside the store and the one-kind clause. Rejected: copying a built fixture into each run's store, which the key's place term and a branch's absolute source references forbid; building in the first location that takes a write, which has the harness read a storage refusal as an answer where the order of the locations already says it; a location or an id of their own for the clone roots, which only the run that opens them reads and deletes: a run that wants them apart, or under an id, names a store of its own.
- 2026-12-03: **The `clone` reset level under a server the harness starts**, from the cost of the `rebuild` level, whose every repetition applies a cluster and loads the fixture through the server, so that a repetition's setup follows the fixture's size. Rewritten sentences, each named by the text it replaces: the contract tree's `repetition reset` line gains the frozen cluster root in its `clone` entry; Definitions, Fixture, gains "Under a server the harness starts at that level …" at its end; the factor classes gain the paragraph "Under the `clone` reset a server the harness starts loads nothing …" after the `rebuild` paragraph; Backends replaces "through the `rebuild` reset: each repetition's cluster root is an empty prefix" with the two levels; Adding a case replaces "`rebuild` against a server the harness starts" with the two levels of a started server; Reversibility gains "The `clone` reset under a server the harness starts is that kind of change again …". The level needs a server that takes a base at its start, which the graph shallow clone RFC's amendment of the same day decides (its Rollout, phase 3); the harness selects the level once that server and its own route have landed, and a server it starts runs at `rebuild` until then. Rejected: a branch per repetition on a provisioned server, which writes the fixture's own root, so a repetition does not start from the bytes the one before it started from, and which cannot carry a scenario that names its own branches; a clone of the frozen fixture as the one graph of a new cluster, which needs a cluster that declares a graph as a clone, the product operation the graph shallow clone RFC leaves to an RFC of its own; a frozen cluster root keyed by the commit that built it, which would give every commit a root of its own and no two commits the same bytes. Left for later: removing the `rebuild` level's route, since a load can be a measured step on a clone root; a provisioned server keeps `none` and its refusals.
- 2026-12-04: **The harness's served route at `clone`, and the `rebuild` route retired**, from the landing of the server that takes a base (the graph shallow clone RFC's Rollout, phase 3) and of the harness's route over it. Rewritten sentences, each named by the text it replaces: the contract tree's `rebuild` entry gains "the records before the clone level, planned no more"; the paragraph "Under the `rebuild` reset the harness starts the server itself …" opens with the sentence that names it the level of the records before `clone` and moves to the past tense; Adding a case replaces "`rebuild` under a server the harness starts on an empty root and loads" with the level as planned no more. The harness's one server flag is `--server`: a URL names a provisioned server, no value or a path the build's `omnigraph-server` the run starts; `--server-product` is removed. The frozen cluster root is an entry of a base's shape beside the bases, keyed by the base's key and the declaration's digest, with the row counts named by the base manifest's digest it carries; the record's `base` field carries it as `cluster`. Rejected: keeping the `rebuild` route for a load measured through the server, since the catalog's load scenarios measure the load as a step, which a clone root admits; removing the `rebuild` spelling from the run-record contract, which would orphan the records of 2026-11-20 to 2026-12-03, where "every record of a restore level keeps its meaning" holds for them as well. Not changed: the `rebuild` paragraph's definition, so those records read as written.

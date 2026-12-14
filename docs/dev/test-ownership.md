# Test ownership

**Audience:** anyone looking for the suite, fixture or command that owns a behavior
**Authority:** the detailed ownership reference; the rules and the short map
are in [testing.md](testing.md)

Find the existing owner here, run it as a clean baseline, and extend it
instead of creating a parallel fixture.

## Test layout

Loose integration suites share a `tests/integration/main.rs` root, with one
`mod <name>;` per suite. Run one suite with `--test integration <name>::`, and
one test with `--test integration <name>::<test> -- --exact`; a CI job that
needs a module's test names it that way too, since nextest and libtest report
it as `<name>::<test>`. Custom harnesses and tests that need process isolation
remain under `tests/` as separate binaries: a file that arms failpoints for the
whole process, re-executes its own binary (`current_exe`), mutates the process
environment, or, for the server's `multi_graph.rs`, exhausts the process-wide
export budget and must not share a binary with the other export tests.

| Package | Primary owners | Shared support |
|---|---|---|
| `omnigraph-compiler` | In-source parser, catalog, type-checking, lowering, and lint tests | Module-local fixtures |
| `omnigraph-planner` | In-source optimizer/cost tests and `tests/integration/query_plan.rs`, `tests/integration/registry.rs`, `tests/integration/lower_walk.rs`; plan assertions over real snapshots live in GQT | `PlanSource` fixtures for metadata and refusal states |
| `omnigraph-storage` | In-source control-object storage, CAS, locking, and URI tests | Module-local fixtures |
| `omnigraph-seams` | In-source tests of the seam type: slot scopes, the guard, the decision behaviors; `tests/failpoint_names_guard.rs`, the source walk over the engine, core, catalog, cluster and DST crates and the `.gqt` corpus that keeps every seam catalogued, crossed and armed | None |
| `omnigraph-core` | In-file `#[cfg(test)]` tests of the error type, branch names, branch control, Lance clone, metadata, full-text compatibility and instrumentation | Module-local fixtures |
| `omnigraph-catalog` | In-source tests: `crates/omnigraph-catalog/src/tests.rs` for `__manifest` publication, state and lineage, plus in-file tests in `migrations.rs` and `retention.rs` | Module-local fixtures; `omnigraph-core`'s `test-util` helpers |
| `omnigraph-engine` | `crates/omnigraph/tests/` plus focused in-source tests | `tests/helpers/` and `tests/fixtures/` |
| `omnigraph-policy` | In-source Cedar policy parsing and evaluation tests | Module-local fixtures |
| `omnigraph-cluster` | In-source lifecycle, deployment and admission tests; `tests/failpoints.rs`; `tests/identity_recovery.rs`; `tests/s3_cluster.rs` | Module-local fixtures |
| `omnigraph-mcp` | In-source protocol, settings, catalog and bounded-result tests | Module-local fixtures |
| `omnigraph-server` | `crates/omnigraph-server/tests/` | `tests/support/mod.rs` |
| `omnigraph-cli` | In-source application, runtime, parsing, output and transport tests plus `crates/omnigraph-cli/tests/` | `tests/support/mod.rs` |
| `omnigraph-skill` | In-source `src/lib.rs`: the embedded table is sorted and `file` finds every path. The CLI owns the rest. In-source `crates/omnigraph-cli/src/skill.rs` holds the skill's command index (`references/commands.md`) and condensed reference (`SKILL.md`) to the clap tree and its storage-format line to `omnigraph version`; `integration/cli_schema_config.rs` owns `skill export` and `skill show`, including byte identity with `skills/omnigraph`; `scripts/check-docs.py` holds `metadata.version` and the declared HTTP contract to the CLI | None |
| `omnigraph-dst` | `crates/omnigraph-dst/tests/` (`scenarios.rs`, `integration/lane_b.rs`, `integration/torn_init.rs`) plus in-source proofs | Crate-local fixtures. Deterministic simulation; needs `--cfg tokio_unstable` (the workspace `.cargo/config.toml` sets it for every build; the default workspace gate excludes the crate by name). Run from `crates/omnigraph-dst`: its `[env]`-only `.cargo/config.toml` supplies the pool trio that `require_pool_env` asserts at process start. `#[ignore]`d tests are fleet/hunt instruments driven by the DST workflows |
| `omnigraph-bench` | In-source configuration tests, the local-route agreement tests (`routes_agree` in `src/gqt_tests.rs`: one scenario on the direct, object-store and read-through routes with the same verification and equal storage calls) and `crates/omnigraph-bench/tests/` | Checked-in cases and suites under `benchmarks/` |
| `omnigraph-gqt-core` | In-source format, expectation and ordinary execution tests | Shared parser and executor used by the GQT runner and benchmark harness |
| `omnigraph-gqt` | `tests/gq_logic_tests.rs`, one libtest test per `.gqt` case (`datatest-stable`, `harness = false`), plus runner self-tests and the corpus layout check | The `.gqt` corpus under `crates/omnigraph-gqt/cases/`; author-marked slow cases under `crates/omnigraph-gqt/cases_slow/`, run by the `GQT slow nightly` workflow and never by `cargo test`; format in RFC 0045 |

Test helpers that another crate's tests reach are gated `#[cfg(any(test, feature = "test-util"))]`; `forbidden_apis.rs::split_crate_test_util_is_enabled_only_by_dev_dependencies` says why and refuses a production enable.

`tests/forbidden_apis.rs` walks the engine, `omnigraph-core` and `omnigraph-catalog` sources; a line that carries the sentinel comment `// forbidden-api-allow: <reason>`, on the line itself or the line above, is exempt from the lexical deny-list only (the structural graph-write guard still counts it), so every exemption shows up in review.

## Engine ownership

The engine integration suite is grouped by behavior, not implementation module:

| Concern | Existing owners |
|---|---|
| Initialization and representative journeys | `integration/lifecycle.rs`, `integration/end_to_end.rs`, `integration/composite_flow.rs`, `integration/consistency.rs` |
| Query results and operators | `integration/aggregation.rs`, `integration/literal_filters.rs`, `integration/ordering.rs`, `integration/traversal_indexed.rs`, `integration/traversal_adaptive.rs`, `integration/proptest_equivalence.rs`; `failpoints.rs` owns the graph index build gate (concurrent misses build once), whose seams are process-wide; the `.gqt` corpus lives in `omnigraph-gqt` (`crates/omnigraph-gqt/cases/`) |
| V2 execution and memory | `integration/engine_v2.rs`, `integration/engine_v2_memory.rs`; `integration/repro_issue_703.rs` and `integration/repro_issue_723.rs` own ignored scale symptoms |
| Frozen engine v1, the reference | `crates/omnigraph-reference-engine/tests/frozen.rs` pins every source file's bytes; `forbidden_apis.rs` owns that `omnigraph-gqt` is the crate's only dependent and that its source names neither the engine nor the planner; the crate has no other tests, and a `.gqt` step's `--- expect same as v1` compares v2's rows with its answer |
| V2 plan nodes' operators and the execution report | In-source `engine/report/tests.rs` owns which operator each node builds and what its row says (`ran`, `actual_rows`, `drained`); `crates/omnigraph-planner/tests/integration/lower_walk.rs` owns the walk's order and refusals; the `ran` lines of `--- expect plan` read the report of the case's own run |
| V2 plan sufficiency: the bound plan alone reproduces a run | `crates/omnigraph/tests/integration/engine_v2_plan_replay.rs` (see [Plan replay](#plan-replay)): one query per node kind with a switch or a ladder, replayed twice through `Session::replay_bound_plan` from its serialized replay envelope, equal rows, the same trace and the same search decisions required; `crates/omnigraph-planner/tests/integration/bound_plan.rs` owns the serialized form; in-source `engine/search.rs` tests own the declared ladder's stepping; `engine/plan_source.rs` tests own that the assumed memory limit sizes the plan, the lowering and the pool |
| V2 plan acceptance: every read plan checked against its checked query | In-source `crates/omnigraph-planner/src/validate/tests.rs` owns one broken plan per check (binding, traversal and search identity, predicate retention and origin, block strategy, row cut, order and tie-break including fused and grouped searches, projection and score origin, hydration, declared policies, full-text prerequisites), the key-narrowing conjunct admitted only with its re-derived id, exact-fragment membership over admitted and excluded forms, the derivation's rules and rejections (hydrated members included), entry parity under an exhausted limit, and the `instrument:` derivation cost curve; `engine/plan_source/key_tests.rs` owns the narrowed key on a real snapshot and its refusal when edited; `integration/engine_v2_plan_replay.rs` owns that a saved plan failing well-formedness or a requirement is a bad request at the replay door; `validate/replay.rs` and `validate/budget.rs` tests own decoding limits, version refusals and budget charges; `integration/engine_v2.rs::every_read_door_shares_one_acceptance` owns that the run, both explain doors and the inspected run accept one plan and refuse alike; GQT cases claim the scope with `validation scope <scope>` in `--- expect plan` |
| V2 scrubbed replay: no input beside the bound plan and the snapshot reaches execution | `engine_v2_scrubbed_replay.rs` owns the mechanism (the `std::env` grep over `crates/omnigraph/src/engine/`, the replay under an ambient memory limit and an ambient `OMNIGRAPH_EXPAND_INDEXED_MAX_FRONTIER` the plan did not capture, `ann_nprobes` as a plan field, the `profile` rows); `integration/engine_v2_plan_replay.rs` owns the snapshot pins (an edge write or an insert after planning refuses the replay); the inventory cases `cases/v2/planner/input_*.gqt` own one input class each (`engine`, `ann_nprobes`, index build state), and the clock class is owned by `integration/engine_v2_plan_replay.rs`; `integration/engine_v2_memory.rs` owns `ran id_lookup` under a refused build |
| V2 declared switches: the report names the side a run took | `cases/v2/planner/switch_ran_on_the_report.gqt` (the `ran` line of `--- expect plan`); in-source `engine/report/tests.rs` owns the switch's row and a scan whose plan declares no fallback |
| V2 cost decisions: the explain document records each | `cases/v2/planner/cost_decisions_in_the_explain_document.gqt` (the `decision` lines of `--- expect plan`): each recording pass on both of its choices; the runner's `validate_decisions` holds every inspected query's records to the document's own physical plan; `integration/engine_v2.rs::explain_records_frontier_estimates_and_honors_the_traversal_pin` owns the row form's `decisions` row and a pinned mode's absence |
| V2 cost decisions: the profile makes each again from the rows the run counted | `cases/v2/planner/cost_decisions_made_again_from_counted_rows.gqt` (the `from` of the `decision` lines of `--- expect plan`): one decision per recording pass, three of them turned by the counted rows; `cases/v2/planner/cost_decisions_made_again_under_dst_replay.gqt` owns the same clause under a DST seed, a run and its replay agreeing; `engine_v2_scrubbed_replay.rs::profile_rows_carry_the_report_in_the_explain_row_schema` owns the rows' place and keys in the profile |
| Search and physical indexes | `search.rs`, `integration/scalar_indexes.rs`, `lance_surface_guards.rs`, `integration/rrf_prefilter_gate.rs` (the rrf plan gate's differential oracle and fences), `integration/repro_issue_563.rs` (`#[ignore]`d overflow-scale symptom tier) |
| Writes, validation, schema, and policy | `writes.rs`, `integration/validators.rs`, `schema_apply.rs`, `policy_engine_chassis.rs` |
| Branches, snapshots, diffs, and merges | `integration/branching.rs`, `integration/point_in_time.rs`, `integration/changes.rs`, `integration/merge_truth_table.rs`, `integration/merge_fast_forward.rs` |
| Recovery and crash windows | `integration/recovery.rs`, `failpoints.rs` (including the `live_handle_*` liveness owners: a live handle writes again once faults stop, without reopening), `detached_commit_matrix.rs` (the RFC 0067 writer × window × fault × recovery-actor matrix over the insert, multi-table, load, cleanup, ensure-indices, full-text-rebuild, merge, schema-apply, optimize, system-column-upgrade and Blob put and clear writers; the same-handle liveness actor runs by default and `OMNIGRAPH_MATRIX=full` adds the other-process and cleanup actors), in-source manifest/recovery tests |
| Writer epoch: the row, the check, the holder and the claim | In-source `crates/omnigraph-catalog/src/tests.rs` (`v17_…`) owns the row's round trip, the check's outcomes, the claim's one version, two claims racing, the branch-identity precondition and the refusal below stamp 17, a second process being a publisher with a holder registry of its own; `failpoints.rs` (`branch_claim_…`) owns the door across two real processes through the child-process helper, since the holder is process-wide: a parked publish fenced, a claim above a late write, the race, a recreated branch, a lost acknowledgement, an in-doubt claim, a write whose future is dropped after its commit, a replaced owner's delete that matches nothing in its view and its claim left in doubt, a branch its own process deletes, and what an owner reads of a bound branch another process deleted, until its next write; `policy_engine_chassis.rs` owns the `branch_claim` gate; `integration/write_cost.rs`, `integration/write_cost_s3.rs` and `integration/branch_control_cost.rs` own that a write on a held bound branch issues the requests of an unclaimed one less its head probes, and that a claim costs one publish; `integration/warm_read_cost.rs` (`held_bound_branch_…`) owns that a read there issues no probe, that a second handle of the owner process reaches its publish without one, and that a held branch that is not the bound one is read as before its claim; in-source `v17_the_holder_version_follows_each_landed_publication` owns the version the skip compares and its withdrawal by a failed or dropped attempt; `forbidden_apis.rs` owns that the claim alone writes the row and the holder, that a held head moves only where its version is recorded or withdrawn, and that a branch is retired only where its holder is dropped; DST `WorldOp::WriterClaim` (`Scenario::writer_claims`, fault-free universes only) runs claims among random operations of one process, and the `WriterClaim` rows of the [storage-cost golden](#dst-storage-cost-golden) pin a first claim's object-store calls; the `.gqt` case `held_branch_owner_reads_its_own_writes_across_restart.gqt` owns that the branch's owner reads back its own writes before and after a restart, through the `# writer: held` header pin ([GQT README](../../crates/omnigraph-gqt/README.md#plan-expectations)), which is how a case runs on a held branch; `held_branch_owner_reads_a_write_whose_publish_stays_in_doubt.gqt`, `held_branch_contended_writes_land_and_are_read.gqt` and `held_branch_write_that_fails_before_its_publish_changes_nothing.gqt` own a held publish left in doubt, held writes under contention, and a held write that fails before its publish followed by one that matches nothing; gqt-core's `writer_header_…` tests own the pin's one value, its refusal on `--store` and the runner's claim, and the bench's `raw_dataset_plan_…` and `writer_pin_is_refused_on_a_workload_file` tests the refusal of a dataset recipe and of a workload file |
| Maintenance and substrate fences | `integration/maintenance.rs`, `lance_surface_guards.rs`, `integration/lance_version_columns.rs`, `forbidden_apis.rs` |
| Export and lineage | `integration/export.rs`, `integration/lineage_projection.rs` |
| Legacy-vintage graphs (`id`/`src`/`dst` spellings, born at the current stamp) | `integration/legacy_columns.rs` — load, query, export round trip, evolution; needs `--features failpoints` |
| System-column upgrade (RFC 0040 step 3: respelling in place on a supported standalone graph; vintage is independent of the storage stamp) | `system_column_upgrade.rs`: check and execute, preflight refusals, every window before the manifest commit leaving no residue, a complete contract and table state after a post-commit failure, same-handle retry, the control-object cost; needs `--features failpoints` |
| Cost and benchmark contracts | `integration/write_cost.rs`, `integration/write_cost_s3.rs`, `integration/warm_read_cost.rs`, `integration/branch_control_cost.rs`, `integration/merge_cost.rs`, `integration/changes_cost.rs`, the checkpoint/head lookup instruments, the correlated-block strategy instrument `integration/anti_join_cost.rs`, the GQT benchmark adapter tests in `omnigraph-bench`, and, for the exact storage calls of one operation, the [DST storage-cost golden](#dst-storage-cost-golden) |

Use `tests/helpers/mod.rs` for the standard graph, snapshots, row reads, Blob selectors, and bounded Blob collection. Recovery helpers belong in `tests/helpers/recovery.rs`; object-store counters belong in `tests/helpers/cost.rs`; graphs whose rows trip the ordered-scan sorter cap belong in `tests/helpers/wide_rows.rs`.

`integration/changes_cost.rs` owns the change-feed cost boundary: transaction-footprint
candidate scans, bounded page work, and caught-up versus backlog polling curves.

### Recovery and failpoints

Crash tests must cover the writer and the user-visible reopening behavior:

- `tests/failpoints.rs` owns crash windows around durable effects: after a detached effect and before publication, where the graph is unchanged, and after publication, where the pin is complete;
- `tests/detached_commit_matrix.rs` owns the writer × window × fault × recovery-actor matrix under one oracle;
- `tests/integration/recovery.rs` owns manifest-only contract admission, ignored orphan schema artifacts and read-only opens without writes; a sidecar from an older build refuses read-write but not read-only open. Read-write open of a local root retains its temporary create-if-absent capability probe;
- `tests/lance_surface_guards.rs` owns the Lance detached-commit facts the pin and the collector depend on;
- the writer's normal integration owner proves pre-effect failures leave no residue.

To add a seam, follow the module doc of `crates/omnigraph-seams/src/lib.rs`
(Adding a decision seam); `crates/omnigraph-seams/tests/failpoint_names_guard.rs`
checks every seam is catalogued, crossed and armed.

The collector retry owners in `failpoints.rs` exercise each sweep window
on file, RustFS/S3 and Azurite. The between-manifests fixture also reopens
through `open_with_io_scope`, covering served file I/O's separate Lance
provider. The DST dead-staging pin exercises the census, hunt and fleet
constructors; its maintenance sensitivity owner requires a failed deferred
cleanup retry to fail the universe. Neither local emulators nor shared-memory
DST qualify live Azure lease loss or delayed accepted writes.

When adding a new writer, update all of these layers. See [recovery.md](recovery.md).

### Blob behavior

Blob coverage is deliberately split:

- engine `integration/end_to_end.rs`, `integration/branching.rs`, and in-source Blob tests own logical cell selection, snapshots, integrity, ranges, external classification, and write admission;
- engine `integration/export.rs` owns export's batched managed Blob read (one read per Blob column per batch, in request order, shared by the change-feed baseline) and `integration/changes.rs` the change images' reads;
- engine `integration/maintenance.rs` owns Blob compaction (the batch derived from a row's summed Blob columns, fragments with deleted rows, per-task sizing in `integration/maintenance.rs::optimize_sizes_each_compaction_task_from_its_own_fragments`, external references counting nothing in `integration/maintenance.rs::optimize_does_not_size_a_blob_batch_by_external_references`);
- cluster tests own persisted external-source policy and serving projections;
- server `integration/data_routes.rs`, `integration/auth_policy.rs`, and `integration/openapi.rs` own GET/HEAD, auth, conditions, ranges, redirects, backpressure, and schema drift;
- CLI `integration/cli_data.rs` owns `blob get/stat/put/clear`; `integration/parity_matrix.rs` compares embedded and remote results; `integration/system_remote.rs` owns a put's or clear's lost delivery through the fault proxy.

Do not exercise a server promise solely through the engine facade. The complete contract is summarized in [blob.md](blob.md).

### Lance compatibility

The guards pin only substrate behavior Omnigraph actually depends on: version and row columns, transaction witnesses, primary-key conflict filters, branch/ref cleanup, the stock-cleanup sweep of old files used only by detached versions (with the attached manifest timestamp preceding the file and the file preceding the seven-day cutoff), index coverage and segment ownership, stable row IDs, native V2 vector ordering, Blob reads through compaction, and the detached-commit privacy, twin replay and self-conflict rules that RFC 0067 builds on. A persisted layout still needs its own format decision.

Qualify a dependency bump in both debug and release profiles: upstream unstable
capabilities can have different gates under `debug_assertions`. Run the native
surface guards in each profile, then the affected write, schema, branch,
search, maintenance, Blob and bounded-memory owners listed in
[the compatibility fences](lance-fences.md). Keep the
canonical workspace, GQT, Clippy and configured object-store gates as separate
evidence; a local file pass does not qualify S3 or Azure.

Experimental-overlay fixtures keep their positive debug checks and assert
release refusal with unstable opt-ins absent. The collector owner also runs
cleanup and proves that the original and overlay inventories remain intact;
the planning-cost owner continues its modern and legacy cases after refusal.
Do not enable experimental capabilities to make release qualification pass.

Cross-version evidence must begin with bytes written by the genuine predecessor,
not a current fixture with a changed writer version. Check indexed and uncovered
search, nullable vectors, managed Blob payloads, branches and historical reads
before and after candidate writes, compaction and cleanup. Restore a whole-root
backup and read the candidate-written root with the predecessor before claiming
a qualified rollback. This is independent of graph-stamp conversion; unchanged
V2_2 files and an unchanged graph stamp do not establish reader compatibility
on their own.

The core `captured_provider` test runs isolated subprocesses because native
provider environment snapshots are process-wide. It exercises S3 and Azure
control-object and native Lance reads/conditional creates against fake HTTP
endpoints, destination aliases and ambient-option drift, including cached Azure
options and rotating credential providers. Storage's `binding` unit tests own
option classification and fixed defaults; these are not live-cloud qualification.
The engine's `bound_storage.rs` (S3-configured, run by the RustFS job; its own
binary because it re-executes itself) carries a bound handle's whole workload
past that capture: a child whose ambient endpoint variables name a recording
decoy, with unsigned requests and disabled conditional puts, runs writes, the
`@card` live re-read, a racing publish, a branch create, merge and delete,
historical CSR and commit-addressed reads, the change feed, export and
maintenance, and the decoy must see no request. The in-source
`changes::enumerate` test owns the change feed's fresh re-prove session.

### Plan replay

Query behavior has two test tiers. A `.gqt` case owns what is visible in rows, counts, result column types, or errors. A Rust test owns what the format cannot express: mechanism, scale, process environment, concurrency. The claim that a v2 run is a function of its bound plan and the snapshot is of the second kind: no case reaches the replay door. On every successful rows step the GQT runner also checks the report, the pins, the result schema and the bound plan's serialization round trip (`check_bound_plan_round_trip` and its neighbours in `crates/omnigraph-gqt-core/src/lib.rs`). The mapping from plan nodes to operators needs no check here: its rule is in [execution.md](execution.md#v2-plan-lowering-one-node-one-operator).

`crates/omnigraph/tests/integration/engine_v2_plan_replay.rs` owns the replay; its module doc says how each test replays.

GQT also owns the public ANN diagnostics contract; see the
[GQT plan assertions](../../crates/omnigraph-gqt/README.md#plan-expectations).
Rust retains controlled partition layouts and independent native-counter oracles
in `search.rs`, plus synthetic missing/zero/unknown/maximum metric inputs and
replay separation in `engine/search.rs` and `engine/report/tests.rs`.

What `--- expect plan` and its `ran` lines read is on `Inspection` in `crates/omnigraph-gqt-core/src/lib.rs`; `crates/omnigraph-gqt-core/src/report.rs` reads the report rows.

## Server and CLI ownership

Each suite's module doc says what it owns. CLI suites are modules of the CLI's
`integration` binary, by plane:

| Plane | Suite |
|---|---|
| Data commands, Blob commands, `studio` | `cli_data` |
| Cluster lifecycle, admission, managed deployment, organizations | `cli_cluster` |
| Deployment journeys over the spawned binary | `cli_cluster_e2e` |
| Stored queries | `cli_queries` |
| Schema, config, the agent skill, exit statuses | `cli_schema_config` |
| Cross-version rebuild and storage upgrade | `crossversion_upgrade` |
| Embedded and remote parity | `parity_matrix` |
| Local and remote system journeys, lost delivery | `system_local`, `system_remote` |
| The stdio MCP bridge | `cli_mcp` |

Keep `OMNIGRAPH_HOME` hermetic by using `tests/support::cli()` or `cli_process()`.
Query semantics remain in GQT, not duplicated in these CLI boundary tests.

Server suites are organized by public route: `auth_policy`, `catalogue_routes`, `data_routes`, `mcp`, `schema_routes`, `stored_queries`, object-store coverage in `s3` and the generated contract in `openapi` in the `integration` binary, and `multi_graph`, `boot_settings` and `operation_routes` as their own binaries. Cluster integration binaries are `tests/failpoints.rs`, `tests/identity_recovery.rs` and `tests/s3_cluster.rs`. Extend these owners instead of adding a second server fixture to the MCP crate.

In-source owners in the CLI:

- output and application tests: write and flush failures, baseline file-lock
  custody through cursor flush, transfer receipt failures after a single
  dispatched write, raw stream failures without mixed diagnostics, failed
  result delivery preserving an applied schema and its actor with one
  publication, an undeliverable target line before writable open,
  mutation-scope and maintenance diagnostics, full-text rebuild publication
  and actor retention, init and lint output failures, direct cluster apply
  output failures (the original receipt, the released lock, one deployment
  result, stable graph history), completion and partial-write failures,
  single-result stdout, delivered refusal statuses, and interactive and
  machine-mode dispatch with the JSON refusal on stdout; the binary's channel
  barrier test proves reported failures do not wait for blocked runtime work;
- `blob_cli`: bounded stdin capture and interrupted reads;
- the served adapter: identity delivery before POST and receipt and timeout
  output failures without resubmission; served cluster tests keep typed
  refusals through failed hints;
- operator schema and routing: whole-document validity, independent
  profile and target defaults, single-identity managed profiles, standalone
  auth selection, immutable target-to-profile bindings, read-only YAML and
  parent directories with writable private credential state, relocation of
  legacy state, and explicit profile creation versus default-profile login;
- credential sources: bounded stdin/env/file/exec acquisition, no fallback,
  helper failures and secret redaction; target tests own static set/remove,
  no-network/no-helper/noninteractive status and pipe-only export before
  secret acquisition;
- managed authentication and lifecycle: independent profile sessions,
  principal and session collision refusal, refresh coordination, logout cache
  clearing, original-identity recovery, zero, one and multiple active
  organizations at login, refresh when the access token expires during
  selection, revocation after an abandoned choice, the pre-dispatch diagnostic
  gates, and accepted-identity recovery output when stderr fails; a provider
  response that does not fit the published sign-in configuration is never
  reported as a saved credential's fault; the client and managed-auth fixtures
  delay discovery or a later request past credential expiry and assert that
  no authenticated operation is dispatched; standalone flat-auth fixtures keep
  distinct-target identity isolation, including two targets sharing an
  endpoint;
- transport: prefix boundaries, no redirects, explicit proxy selection, CA
  capture and unsupported trust combinations; extend the shared served-client
  fixtures across managed and standalone graph commands;
- `commands/local`: version, skill and embedding output; `skill.rs` exact
  file delivery and its broken-pipe exception; credential replacement during
  discovery never changes the token of an already captured invocation;
- `commands/mcp`: framing, binding and narrowing rules, and that the bridge
  names no server or MCP implementation crate; `commands/studio`: the link
  format, each platform's opener behind an injected command runner, desktop
  entry lookup and `Exec` expansion; `target_identity`: the `home` and
  `binding` digests.

The ignored `cli_cluster_e2e::native_aws_s3_takeover` owns candidate
qualification against regional AWS S3 with real server processes and IAM
roles; the RustFS CI job runs its offline fixture tests
([server state transitions and recovery](../decisions/2026-11-29-server-state-transitions-and-recovery.md)).
`omnigraph-config` in-source tests own the operator file's grammar as read,
including the checked-in JSON Schema's agreement with the types. CLI in-source
`operator_schema` tests own the agreement of those rules with what the CLI
executes, and `integration/cli_schema_config.rs` owns `config validate` and
the edits refusing a field the CLI does not know.

In-source owners in the server and below: the MCP adapter owns canonical
protocol-refusal projection, including lost and oversized write results;
`registry` owns capture and close ordering, drain-only deployment deadlines,
affected activation scope, schema identity and candidate bounds; `operations`,
`ingress` and the MCP adapter own detached execution and output lifetimes; the
same owners cover coherent schema and query batch activation, which is not
generic native settlement; `deployment` suspends observer read futures across
owner start, finish and complete turnover. Cluster `tests.rs` pins no-reset
ledger conversion, captured source bytes, exact-ID lookup, bounded results and
exact applied schema identity after receipt eviction; `admission.rs` pins
lifetime exclusion and exact reconciliation admission;
`deployment/bootstrap_fault_tests/admission_stamps.rs` owns the admission
stamp faults: which conditional write lands first, an interruption between
the ledger and operation-record stamps, and the next owner's records and
retry count. Engine
`tests/schema_apply.rs` owns strict prepared publication and settlement
proofs, with actor checks in `tests/policy_engine_chassis.rs`; catalog tests
own numeric CAS; the storage in-source contract owns bounded same-GET bytes
and tokens.

The system tests start workspace binaries on ephemeral localhost ports. Set `OMNIGRAPH_SKIP_SYSTEM_E2E=1` only in constrained local sandboxes; CI's configured owners must not skip.

### Log capture

A test that asserts on what a subscriber receives installs that subscriber
on its own thread (`tracing::subscriber::set_default`, `with_default` or
`with_subscriber`): the server's lib tests use `test_log_capture::Capture`,
and the DST TRACE-diff instruments use `trace::capture_trace`. Each such
test binary also installs, before any test runs, a global subscriber that
enables nothing and answers every callsite `Interest::sometimes()`, the
`keep_callsite_interest_dynamic` constructor in
`crates/omnigraph-cluster/src/lease.rs`, `crates/omnigraph-server/src/lib.rs`, and
`crates/omnigraph-dst/tests/scenarios.rs`.

The global subscriber is needed because tracing caches whether a callsite is
enabled once for the whole process, from the dispatchers registered at the
time. While one scoped subscriber is the only one registered, a callsite
first hit on another thread, one with no subscriber, is cached as never,
and every later event from it is dropped on every thread, the capturing
one included, until a dispatcher is next registered
([#1560](https://github.com/ModernRelay/omnigraph/issues/1560)). With the
global subscriber always registered, no callsite is cached as never, so
every event asks its own thread's subscriber. A new test binary that
captures logs adds the same constructor. Do not work around the cache in
one test by touching a callsite before capturing.

A subscriber scoped to one future also misses what the runtime does outside
that future's polls. tracing-subscriber's registry releases a closing span's
parent through the thread's default subscriber, so a span closed outside its
own subscriber's scope leaves its parent open, and the parent is never
exported. A detached task therefore carries its request's subscriber and
closes its span inside its last poll, as `OperationRuntime`'s
`spawn_operation` does in `crates/omnigraph-server/src/operations.rs`. The
global subscriber ignores the release it receives otherwise, so the leak
shows as a missing span, never as a panic.

### Predecessor binaries

A cross-version test runs an older Omnigraph beside the current tree. Each
older binary is one row of
[`.github/predecessors.toml`](../../.github/predecessors.toml), named by what
it is (`stamp-13`, `lance-11`, `release-0.11.0`): its source, either a release
tag that `scripts/install.sh` installs against a pinned SHA256 or a commit
built in its own checkout with a pinned toolchain; the binaries it provides;
the version its `omnigraph --version` must report; and the condition under
which it is retired. The file's header lists the fields.

A test asks for a row with `support::predecessors::predecessor("<row>")`
(`crates/omnigraph-cli/tests/support/predecessors.rs`). It reads the manifest
that `OMNIGRAPH_PREDECESSORS` names, else `target/predecessors/manifest.json`,
and applies one rule: a provisioned row is returned once its binaries exist
and report the row's version; a row the manifest lacks prints
`skipping: predecessor <row> is not provisioned` and returns `None`, or fails
the test when the manifest was provisioned with `--require`.

`scripts/predecessors.py provision` installs or builds rows into
`target/predecessors/` and writes that manifest, naming every row stored
there; a stored row is reused while its registry entry and version still
match. To run every cross-version case locally, provision once:

```bash
python3 scripts/predecessors.py provision --all
```

Then run the cases as usual, for example
`cargo dev-test --test integration crossversion_upgrade::`. Name rows instead
of `--all` to provision fewer: a source row builds a debug CLI from scratch
(about 25 minutes cold) in a temporary directory outside the repository, so
only the predecessor's own Cargo configuration applies, and removes it
afterwards.

In CI a job names the rows it needs with the `./.github/actions/predecessors`
action (`rows:`, and `require: true` where a skipped journey must fail), which
caches them by what they are made from. A new predecessor is a row and a
`rows:` entry, never a build step. `scripts/predecessors.py --self-test`, run
by `Check Workflow Action Pins`, requires every row to be asked for by a test
and every row a test or workflow names to exist: a row no test asks for is
retired.

### Cross-version rebuild and storage upgrade

The cross-version rebuild owner, `integration/crossversion_upgrade.rs`, runs each predecessor case against a row of the [predecessor registry](#predecessor-binaries) and skips it when the row is not provisioned, so a local `cargo test -p omnigraph-cli --test integration crossversion_upgrade::` is green even while CI's `V5 ↔ V10 Format Fence` is red. To run the fence locally, provision its row and run the exact case:

```bash
python3 scripts/predecessors.py provision stamp-5
cargo test --locked -p omnigraph-cli --test integration crossversion_upgrade::current_v10_refuses_and_rebuilds_genuine_v5_and_v5_refuses_v10 -- --exact --nocapture
```

The v6↔v10 fence works the same way with the `release-0.10.0` row. The stamps between them are described in [versioning](versioning.md#current-storage-contract). The v0.9 journey (`release-0.9.0`) is a different case, a fully exercised v6 graph — branches, edges, vectors, full-text and blobs — that the current binary refuses and that is rebuilt from a 0.9 export; `Test Workspace` provisions both rows and runs both journeys on every pull request that changes engine input. The v3 (`release-0.7.2`) and v4 (`release-0.8.1`) cases run only where a row is provisioned.

The separate `Storage Upgrade Compatibility` CI job requires the
`storage_upgrade` cases of `integration/crossversion_upgrade.rs` (the report on a fresh
graph, the cluster-path refusal and the six genuine journeys:
`genuine_lance11_storage_upgrade_round_trip`,
`genuine_v13_storage_upgrade_preserves_history`,
`genuine_v0_11_0_storage_upgrade_preserves_history`,
`genuine_v0_11_0_storage_upgrade_after_predecessor_cleanup`,
`genuine_v0_10_0_to_stamp_8_storage_upgrade_preserves_history` and
`genuine_v0_10_0_to_stamp_9_by_default_storage_upgrade_preserves_history`), the engine
`db::upgrade::tests`, `lance_version_columns` and `forbidden_apis`. Missing
cases, empty runs and skipped required cases fail the job.

The job provisions its four rows with `require: true`, so a journey whose row
is missing fails instead of skipping. To run the crossversion scope locally,
provision the same rows and run its cases:

```bash
python3 scripts/predecessors.py provision stamp-13 lance-11 release-0.10.0 release-0.11.0
cargo dev-test --test integration crossversion_upgrade:: -- --test-threads=1
```

The job itself runs the exact `storage_upgrade` names
`check-storage-upgrade-ci.py --list-cases crossversion --compiled` takes from a
`-- --list` of the same feature graph, and checks the log against them
([ci.md](ci.md)).

`db/upgrade/tests.rs` owns the `upgrade_storage` protocol over
`legacy::write::LegacyHistory`, the test-only writer of
`omnigraph-catalog` that replays scripted publishes: `create` in the stamp-13
overwrite order, `create_stamped` in the flat shape of stamps 8 and 9, for
which the test module also writes the three root schema objects. It covers
the reports (`already_current` with no write on a fresh graph,
`unsupported_source`, `unsupported_target`, the pending-marker reports,
`--check` leaving the store untouched), conversion and equivalence of main,
named refs and fresh forks, the pre-fence refusals and bounds, every seam
interrupted and rerun, and the post-upgrade reads: commit list and change feed
across the upgrade, numeric snapshots below it, merges on a legacy base,
retired refs, leftover merge-input tags and `cleanup`. The census, plan,
locator codecs and legacy read arms are owned by the `legacy_` tests of
`omnigraph-catalog` (`tests.rs`, `history.rs`). A fixture cannot drift from
the predecessor unnoticed only because the genuine journey is required; change
both together. Keep ordinary-open refusal for all pre-v14 stamps.
`schema_apply.rs`, `system_column_upgrade.rs` and historical-read owners cover
atomic contract publication, first-touch retry and current-contract historical
reads. The catalog tests own row uniqueness, projection and validation;
`lance_surface_guards.rs` owns the filtered packed-record scan. See the
[support matrix](versioning.md#storage-upgrade-support-matrix).

## Commands

The `cargo dev-*` aliases build every loop below on the canonical graph's one
feature set, and new worktrees can start from a cloned warm `target/`; see
[local builds](local-builds.md).

Focused iteration:

```bash
cargo test -p omnigraph-engine --test integration traversal_indexed::
cargo test -p omnigraph-engine --test writes multi_statement
cargo test -p omnigraph-server --test integration data_routes::
cargo test -p omnigraph-cli --test integration cli_data::
cargo test -p omnigraph-cluster --test failpoints --features failpoints
cargo test -p omnigraph-bench --locked
```

GQT commands run from any directory inside the checkout; the workspace Cargo
configuration enables the DST runtime that corpus files request:

```bash
cargo test -p omnigraph-gqt --locked                            # complete corpus and harness tests
cargo test -p omnigraph-gqt --test gq_logic_tests issue_563      # matching case names
cargo test -p omnigraph-gqt --test gq_logic_tests -- --list      # one line per case
cargo run -p omnigraph-gqt --bin omnigraph-gqt -- cases/dst_restart_preserves_rows.gqt --measure   # store requests per step under DST
cargo run -p omnigraph-gqt --bin omnigraph-gqt -- cases/concurrent_read_beside_publish.gqt --measure   # a `--- concurrent scripted` block: sessions overlap under its `order:` line, one cost row per session
cargo run -p omnigraph-gqt --bin omnigraph-gqt -- cases/dst_restart_preserves_rows.gqt --measure --baseline /tmp/gqt-cost.tsv --write-baseline   # record a cost baseline anywhere on disk; --baseline alone prints the delta
cargo run -p omnigraph-gqt --bin omnigraph-gqt -- --store file:///path/to/graph /path/to/queries.gqt
cargo run -p omnigraph-gqt --bin omnigraph-gqt -- --check cases/   # every format error of every case, each with its code and fix; runs nothing
```

Every case is its own libtest test named `case::<relative/path>.gqt`, registered
at run time (`datatest-stable`), so the ordinary name filter selects cases, a
case-only pull request needs no Rust change, and `cargo-nextest` sees each
case (an IDE's test-results view lists cases from the
libtest-shaped output; no per-case gutter runnable exists, since no source
item does). `--test-threads=<n>` bounds how many cases run
concurrently (default: the machine's available parallelism). Each case fails
when it runs past the `timeout_ms` its `--- runner` section declares; the field
is required, and the required corpus under `cases/` refuses a value above
10000 (`corpus_timeout`) before the case runs; a case under `cases_slow/` may
declare up to 600000.
No environment variable changes a budget: a set
`OMNIGRAPH_GQ_CASE_TIMEOUT_SECS` makes every case fail with `invalid_case`. On
a loaded host, run fewer cases at once with a lower `--test-threads`.
`OMNIGRAPH_GQ_BLESS=1` rewrites the failing step's expect rows, or its shape
lines, in place (local workflow only, never CI). Every rows step carries a `--- expect shape`
section, one `<name>: <type>` line per result column in `.pg` property syntax
(`p.age: I32?`), checked against the executed result before the rows, and the
executed schema is also checked against the compiler's inferred schema, so a
wrongly typed column fails even when every cell is null (RFC 0045
§Comparison semantics). Every `ok`/`FAIL` line carries the case's elapsed
time, and a case over budget leaves the corpus: it moves to
`crates/omnigraph-gqt/cases_slow/`, the nightly slow tier
([GQT README](../../crates/omnigraph-gqt/README.md#slow-cases)), when the
format can express it, and a symptom the format cannot express belongs in a
`heavy-repro:` `#[ignore]`d test in a
`crates/omnigraph/tests/integration/repro_issue_*.rs` module. A name filter
that matches no case is libtest's ordinary green zero-test run; read the
`filtered out` count.

GQT plan assertions also pin stored expression types and conversions:
`type $p.age: I64?`, `cast $p.age: I64? -> F64?`, and `no cast $p.age`.
Positive type claims require a match and compare every non-cast node with the
same rendered expression; cast claims compare the child and target types.
Every successful rows step validates the typed explain trees and compares
explain before and after the executed bound plan's serialization round trip.
The root and node-object schema checks remain direct stored-field comparisons.
`block aggregate sum($c.amount): sum(I64?) exact_integer round_to_nearest -> F64?`
pins the block's leaf implementation independently from comparison casts.
Every rows step also requires both `typed_left` and `typed_right`, validates
block signature/spec agreement, and directly compares the stored block tree
and spec after serialization. Planner saved-plan tests mutate CountRows types,
aggregate signatures, specs, comparison casts and bounds without reading rows.

Canonical workspace graph:

```bash
cargo test --workspace --exclude omnigraph-gqt --exclude omnigraph-gqt-served --exclude omnigraph-dst --locked \
  --features omnigraph-engine/failpoints,omnigraph-cluster/failpoints
cargo test -p omnigraph-gqt --locked --lib --test runner_dispatch
```

The feature-superset command compiles the current tree with failpoint hooks present but inert unless a test enables one; it also runs the seams crate's seam guard, the check a cases-only change can turn red (CI runs it again in `GQT (ordinary)`, where `Test Workspace` is skipped). The separate `GQ Logic Tests` context owns GQT: the `runner_dispatch` command above covers dispatch (CI also runs it with `RUSTFLAGS` cleared to prove unavailable-DST refusal), and the complete corpus command runs both execution targets. Neither command substitutes for the other. Also run formatting and both workspace Clippy graphs plus configured GQT Clippy; [ci.md](ci.md) lists the exact gates.

AWS server support has a separate feature owner:

```bash
cargo test -p omnigraph-server --features aws
```

Google Cloud Storage owners: `omnigraph-storage`'s
`conditional_contract_gcs_when_configured` and
`contract_suite_gcs_when_configured`, and the engine's
`integration/gcs_storage.rs`, against a real bucket. No public emulator
enforces generation preconditions, so CI runs `gs://` on `omnigraph-storage`'s
simulated bucket (`gcs_conditions_on_the_object_generation_not_the_etag_issue_1461`
and the `.gqt` cases that declare `storage: google-cloud-storage`). That proves
the generation plumbing, not Google's service.

### OpenAPI

`crates/omnigraph-server/tests/integration/openapi.rs` regenerates the specification in memory and compares it with `openapi.json`. For an intentional API change:

```bash
OMNIGRAPH_UPDATE_OPENAPI=1 \
  cargo test -p omnigraph-server --test integration openapi::openapi_spec_is_up_to_date
```

Commit the generated file with the API change. CI checks drift; it never updates the file.

## Cost tests and benchmarks

The active performance workload definitions live in GQT under
[`benchmarks/`](../../benchmarks/README.md). Unsupported maintenance, real
concurrency, historical HTTP and streaming instruments are preserved in
[`benchmarks/deferred/`](../../benchmarks/deferred/README.md), outside Cargo
discovery.
[Read-only served acquisition](../../crates/omnigraph-bench/README.md#served-read-only-acquisition)
is available for GQT query and traversal workloads.

### DST storage-cost golden

`crates/omnigraph-dst/cost_table.txt` records the exact object-store calls of
each labeled operation on deterministic memory storage: `l.` verbs reach Lance
(`__manifest`, `__history` and the table datasets), `a.` verbs the control
objects behind `StorageAdapter`. `dst_bench_cost_count_golden` in
`crates/omnigraph-dst/tests/scenarios.rs` builds the table from a seeded run of
random operations and from labeled scenarios (`labeled_cost_rows`), refuses a
build that does not replay identically, and compares it with the file, so a
cost change fails as a named line. The direct CLI admission rows count the
cluster adapter requests at the simulated S3 bucket, including the single
ledger stamp for a new command and the reads when it reuses that admission.
The `DST pinned suite` job of `dst.yml` runs
it on every pull request that changes engine input, as a reporting context.

Add or update a row when:

- a change adds an operation whose storage cost is part of its contract, or
  changes what an existing one reads or writes: a route, a page or
  continuation, a write path, a maintenance step. Add a labeled scenario that
  measures that one operation on a reopened handle, with setup and
  verification under `_`-prefixed labels, as `merge_history_cost_rows` does;
- the contract is that a cost stays flat in something (history depth, live
  branches, rows): record the operation at two sizes of it under two labels,
  as `MergeTargetHistory2` and `MergeTargetHistory32` do. Equal rows show the
  claim in the golden itself.

The golden pins exact counts on one backend. It does not replace the curve
tests in `crates/omnigraph/tests/` (`write_cost.rs`, `warm_read_cost.rs`,
`changes_cost.rs` and the other cost owners above), which assert a shape (flat
or growing) through the `IoCounts` harness; a storage-cost contract has both.
Query operator cost belongs to GQT (`--measure`), and wall time and memory to
the benchmark harness. A request threshold on one step is a `.gqt` case: its
`--- expect requests` section bounds the step's store requests under DST,
each line at most or exactly, and fails it outside a line ([GQT README](../../crates/omnigraph-gqt/README.md#request-expectations));
`insert_on_main_stays_within_its_request_caps.gqt` is the first.

### Benchmark harness

The harness's contract is in the
[benchmark harness README](../../crates/omnigraph-bench/README.md) and the
[benchmark catalog](../../benchmarks/README.md). This section records how its
evidence is produced and which tests own it. The harness, the host inside it
and the driver inside the host are named in the README's
[architecture section](../../crates/omnigraph-bench/README.md#architecture).

Served read-only programs use a pre-provisioned graph and fresh client workers.
They do not reset the long-running server. The selected HTTP request and result
materialization are timed; expectations remain outside the interval. Server
identity comes from a declared deployment receipt, while server storage counts
and RSS remain absent. Client build, machine and RSS evidence stay separate.

A run under `--store` with `--server` naming no URL loads the fixture once
into a frozen cluster root through the build's `omnigraph-server`, then starts
that server for every repetition on an empty clone root over it and runs the
workload there, a measured block included
([a server per repetition](../../crates/omnigraph-bench/README.md#a-server-per-repetition)).
The record names the server binary's digest, the frozen cluster root and each
repetition's server peak RSS; server storage counts remain absent.

`gqt_tests.rs` owns public pair/directory discovery, selection, engine receipts,
index preparation, and mixed archive/projection coverage. `gqt_served_tests.rs`
owns served admission, client/server evidence separation, protocol containment
and measured HTTP callback ordering. `gqt_concurrent_tests.rs` owns the
measured block: one point per swept value, the looped block's observation
with and without a warmup, the concurrent record, the run settings, the
readback of two labels by their own key columns, the block's failure routes
(a failed statement, a dealt stream that runs out, an acknowledged row
missing at the readback), a free-running block beside the measured one, and
the one-point routes' refusal of a sweep; `driver` owns the driver's
counting, service-time buckets and percentile arithmetic, and `projection` the
claim eligibility of a concurrent record. `gqt_owned_server_tests.rs` owns the
server per repetition against a stand-in HTTP server holding the seeded rows:
the block and the readback over HTTP, which conflict is run again (a 409 that
names a read-set conflict and applied nothing, up to the host's bound) and
which is not, a failed block left unsettled, a refusal that repeats a token
reaching the parent redacted, a seeded graph whose node or edge rows differ
from the base at the frozen cluster root's build, the planning and run-option
refusals (the older `rebuild` level planned for its records and run no more),
the record's round trip and projection with and without the frozen cluster
root, and the server process's start, with and without a base, readiness,
build identity, log tails and stop. `store.rs` owns the frozen cluster root's
entry: built once by the closure the run hands in, found by the next run,
keyed by the base and the declaration, refused on a stray object and built in
the last location named. The two ignored tests of
`gqt_owned_server_tests.rs`,
`a_clone_repetition_runs_against_the_builds_own_server` and
`every_statement_kind_runs_against_the_builds_own_server`, run a repetition
against the built `omnigraph` and `omnigraph-server`, which they take from
the test executable's profile directory; `tests-slow-nightly.yml` enrolls
both, after the compile that leaves the binaries there.
`rustfs_integration_a_clone_repetition_runs_against_the_builds_own_server_over_a_bucket`
runs one repetition with the same two binaries over a prefix of a bucket:
the apply onto the prefix, the lock read from `cluster status`, the server
started on the prefix, and the root's deletion. It returns early without
`OMNIGRAPH_S3_TEST_BUCKET`, and the RustFS job of `ci.yml` enrolls it after
the call that leaves the binaries in `target/debug`. In CI the benchmark
reads the RustFS version and digest from `OMNIGRAPH_S3_TEST_RUSTFS_IMAGE`,
the exact image the job starts. Local tests without that variable use a
synthetic benchmark identity. The release tests of
`tests/integration/cli.rs` named `the_server_route_…` own the owner loop end
to end, the frozen cluster root's build and reuse included. Each returns early unless the build is release and
`OMNIGRAPH_BENCH_PRODUCT` and `OMNIGRAPH_BENCH_SERVER_PRODUCT` name the
build's `omnigraph` and `omnigraph-server`, and the store's volume has to pass
the backend qualification (APFS on macOS, XFS on EC2 instance-store NVMe on
Linux), which CI's Linux runners do not; no workflow runs them. `dataset_identity`,
`dataset_cache`, and `dataset_worker` own logical history, cache integrity,
and contained building; `gqt_runner`, `gqt_supervisor`, and `gqt_protocol` own
operation boundaries and worker admission. `registered_fixture`, `reset`, and
`environment` retain byte-copy, stable-path, and backend qualification checks.
The retired `real_graph_run` and Rust fixture builder remain test oracles,
with no production execution route.

Process-effective machine evidence is captured in each isolated repetition
worker immediately before it declares readiness. All repetitions in a run must
match exactly; the CLI does not reuse a session-start machine snapshot.

Keep measurement fixtures separate from production schemas and recovery state.

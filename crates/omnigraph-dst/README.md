# omnigraph-dst

Deterministic simulation testing for omnigraph. One **universe** = one seeded,
single-threaded, in-memory world driving a real `Omnigraph` through its
production write path. Everything — scheduler tie-breaks, identity (ULIDs),
the wall clock, the workload, storage faults, crash timing — derives from one
root seed, so a failing seed replays exactly (compared at report grain; see
Deferred work) — in the pinned suite and the deterministic nightly arms. The
`wild` concurrent arms and the real-process-death instruments (lane B, defined
under Failure models below) deliberately trade exact replay for real timing;
their failures are evidence (seed row, oplog, judge dump), not transcripts.

The engine keeps only three passthrough seams (`omnigraph::dst_ids`,
`omnigraph::dst_clock`, `omnigraph::dst_gate`); this crate owns everything
else (the `slatedb-dst` pattern). Default per-package builds compile the seam
override machinery out entirely (the non-default `dst` feature; a
`--workspace` invocation unifies it in through this crate, which is why CI
lints the `-p` shape — release artifacts build with `-p` and stay clean). The
one residual default-build footprint is the write queue's release-epoch
bookkeeping — the per-release counter that orders lock releases for the
scheduler seam (TODO(#527), a v2 issue).

## Run

```bash
cd crates/omnigraph-dst   # its [env]-only .cargo/config.toml supplies the pool trio
cargo test
# fast simulations that keep assertions:
cargo test --profile dst
# reproduce a CI failure (each universe logs its seed line):
OMNIGRAPH_DST_SEEDS=17689751483034105621 cargo test dst_v11_parallel_seed_fleet
```

Reproduction env vars by lane: `OMNIGRAPH_DST_SEEDS` (comma-separated
literal seeds) drives the concurrent fleet and the seed-fleet tests;
the nightly deterministic fleet uses `DST_FLEET_SEED_BASE` +
`DST_FLEET_SEEDS` (an interval) — both spellings appear verbatim in the
failing job's log line.

The required `--cfg tokio_unstable` (it gates tokio's seeded scheduler,
`Builder::rng_seed`) comes from the workspace `.cargo/config.toml` for every
build; an env `RUSTFLAGS` replaces that list, so never set one without the
cfg. The pool trio (`env_knobs::QUIESCE_ENV`) still needs the crate directory
or an explicit export, as `dst.yml` does. The `failpoints` feature is a
default of this crate.

## Shared execution and storage lifetime

`environment::run_universe(&environment, &scenario)` runs one complete scenario
under one selected root seed. `UniverseEnvironment` creates resources inside
the seeded runtime; `UniverseScenario` owns the operation loop and checks.
Rust recipes and GQT use this executor with their respective scenario types.
The ordinary GQT engine target retains its ordinary runtime.

`MemoryEnvironment` supplies a fresh control-object adapter and an empty owned
Lance graph namespace. It refuses nonempty or actively owned namespaces.
The same resources survive an `Omnigraph` reopen within a scenario. Teardown
clears only the owned Lance prefix, through the raw provider after scenario
observations, and releases the adapter. This preserves a fresh graph, not a
reset of shared-backend ETag counters or incomplete multipart state.

`UniverseRun` records the execution phase, primary outcome, and cleanup outcome
separately. Setup guards partial acquisitions; scenario errors and panics still
run teardown. Panic payloads remain available to the Rust caller. The caller
owns process-start settings, failpoint registration, isolation, wall deadlines,
and containment of hung or killed workers. GQT still executes each replay in a
fresh child process and verifies the frozen inputs and observations.

The existing `harness::run_universe(root, &Scenario)` and
`harness::run_universe_caught` calls translate `Scenario.seed` into the explicit
environment. The four child streams retain their draw order; `FaultPlan.seed`
continues to select the independent storage-fault stream. Rust fault wrappers,
counters, and final census remain available through prepared resources.

## What a universe checks (the oracles)

The five GROUPS below are the reader's map; the enforced census counts
22 oracles at detector grain (`src/detectors.rs`, the generated
`detector_census.txt`).

1. **Differential model** — persons *and* edges mirrored in a `BTreeMap`/
   `BTreeSet`, updated only on `Ok` ops; the graph must equal the model
   **continuously** (every third op), at final reopen (durability), and
   through the read-only open path (third view). Edge equality doubles as the
   referential-integrity oracle.
2. **Two-sided crash contract** — a crashed op is atomic (state is exactly
   model or exactly model+op) and recovery may roll forward but never roll
   back a committed write (lost-acknowledgement semantics).
3. **OCC invariant** — no two commits share a `graph_commit_id`.
4. **Replay meta-test** — same scenario ⇒ byte-equal `UniverseReport`s,
   including commit ids and the raw row-ordered JSON of a full
   compiler→engine query.
5. **Conservation** — batched two-statement transfers preserve the balance
   sum (multi-statement atomicity).

## Failure models (the three, plus the two lanes)

Three distinct instruments, complementary — none subsumes another:

1. **Fault plans** (weather): seeded errors, latency and lost acknowledgements
   in the adapter realm and, when enabled, Lance's provider. The adapter also
   models text corruption, lost or misdirected writes, and bounded staleness;
   each verb needs a workload that reaches its supported methods. Seeded
   engine-effect failures use existing pre-publication decision seams.
   Lance-call weather retains the semantic oracles but is outside strict replay.
2. **Crash-window hunt**: a named failpoint (53 in `catalog::CRASH_WINDOWS`)
   armed at a seeded op index. Aimed — guarantees a specific dangerous
   moment is exercised.
3. **Crash-state enumeration** (ALICE-style): kill at completion #k for
   every k, judge each cut against the exact-worlds model. Complete over
   cuts, not probabilistic.

Two delivery lanes for the kill itself: **lane A** (in-process simulated
crash: the storage wrapper stops forwarding, same process judges) and
**lane B** (real death: a parent spawns `dst_child`, waits on the fsync'd
barrier line at completion #k, SIGKILLs, then recovers and judges from the
oplog). Lane B ships as a labeled preview; see `src/lane_b.rs`
and `tests/integration/lane_b.rs`.

## Fault axes

- **Crash windows**: `Scenario::crash_at` arms a named engine failpoint at a
  seeded op index. The ignored `dst_hunt_crash_window_sweep` test sweeps the
  53 windows in `catalog::CRASH_WINDOWS`. A window
  inside `cleanup`'s per-table pass defers that table instead of failing the
  op; the universe records `deferred:<window>@op<i>` and runs the obligation
  pass a crashed cleanup gets. A window whose precondition is an earlier
  crash's aftermath names that crash in `harness::setup_crash_for`;
  `Scenario::setup_crash` schedules it before the window, and the reach
  census, the hunt and the fleet all use it. A setup attempt that succeeds,
  is legally rejected or defers cleanup work leaves setup pending; the
  target starts matching after a recorded crash. The active dead-staging pin
  exercises the same constructors as the hunt and fleet, including the
  hunt's probe pass. Returned table errors are attributed; native-fork
  reconciliation failures reported only through tracing are outside this
  deferral channel. Windows no universe can cross are named with their
  reasons in `harness::REACH_EXPECTED_DARK`: the reach census asserts that
  list, and the hunt and the fleet do not schedule its windows.
- **Injected storage faults**: `Scenario::faults` installs a seeded `FaultPlan`
  on the adapter and optionally Lance. Latency uses virtual time. Lance supports
  errors, latency and lost acknowledgements; adapter text corruption and
  staleness do not extend to Lance or binary graph-index artifacts.
- **Engine-effect failures**: `FaultPlan::engine_effect_error_pct` selects an
  existing pre-publication seam from a separate seeded stream. The atomicity
  and live-handle owners require counted delivery and full report replay;
  the latter also requires later model-changing writes without reopening.
  These process-wide decision seams require serialized scenario ownership.

## Known limits

Racing-writer determinism is blocked on the upstream Lance deterministic-mode
proposal (4 flag-gated items) — the
`#[ignore]`d instruments flip on when it lands. Crash-mode universes and engine-effect weather use process-wide decision
seams and must be serialized within a test process.

## Deferred work (#527 review)

Known limits raised in the PR #527 review are deferred deliberately.
Three carry an in-repo mechanism that fires if their premise breaks: a
tripwire test (multipart bypass), a typed exclusion
(`write_census::CUT_COVERAGE_EXCLUSIONS`), and a source guard
(process-env mutation). The rest — instance-owned entropy/ID/clock
sources, full-trace replay comparison, logical turns for finish/timeout
edges, a compile-fail guard on the `dst` feature boundary — are tracked
by issue only; until those land, strict-replay claims are scoped to the
report projection and the labeled deterministic arms. The open items are
tracked in #1751; the full "Deferred to v2" table is in the original RFC text
of ADR 0037, in Git history
(`git log -- docs/rfcs/0037-deterministic-simulation-harness.md`).

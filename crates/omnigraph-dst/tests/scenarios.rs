// The crate is `#![cfg(tokio_unstable)]`-gated (tokio's seeded scheduler
// RNG); without the flag the lib compiles EMPTY, so this file must vanish
// with it or the build fails on unresolved imports.
#![cfg(tokio_unstable)]
#![recursion_limit = "256"]

//! DST scenario suite — an omnigraph graph living entirely in memory.
//!
//! Answers the harness's store-injection question: can the
//! engine init, load, query, and REOPEN against (a) an injected in-memory
//! `StorageAdapter` for control objects and (b) Lance's `shared-memory://`
//! provider for the graph manifest and table datasets — with no local filesystem
//! involved anywhere?
//!
//! The two realms are SEPARATE stores under one root URI (omnigraph-storage's
//! InMemory vs Lance's SHARED_BACKENDS map). Reopen-through-a-fresh-handle is
//! what proves both realms persist across handles within the process — the
//! property a crash/recovery simulation needs.

use std::sync::Arc;

use omnigraph_dst::fixtures::*;
use omnigraph_dst::fixtures::{count_rows, dst_seeds, person_rows};
use omnigraph_dst::harness::{Scenario, run_universe};
use omnigraph_dst::rand::SplitMix64;
use omnigraph_dst::{catalog, trace};
use serial_test::serial;

use omnigraph::Session;
use omnigraph::db::{InitOptions, Omnigraph};
use omnigraph::loader::LoadMode;
use omnigraph::settings::SessionSettings;
use omnigraph::storage::{ObjectStorageAdapter, StorageAdapter};

/// The test binary's global subscriber, installed before any test runs: it
/// enables nothing and keeps every callsite's process-wide cached interest
/// dynamic, so `trace::capture_trace` records every event its thread emits,
/// whichever thread hit the callsite first
/// ([log capture](../../../docs/dev/testing.md#log-capture)).
#[ctor::ctor(unsafe)]
fn keep_callsite_interest_dynamic() {
    use tracing::subscriber::{Interest, NoSubscriber};
    use tracing_subscriber::filter::dynamic_filter_fn;
    use tracing_subscriber::layer::SubscriberExt as _;

    // No registry: a span closed outside its own subscriber's scope releases
    // its parent through this one, which must ignore an id it never issued.
    let keeper = NoSubscriber::new()
        .with(dynamic_filter_fn(|_, _| false).with_callsite_filter(|_| Interest::sometimes()));
    // Nothing else runs before `main`, so the global default is unset; a
    // constructor must not panic, so a refusal is ignored, not unwrapped.
    let _ = tracing::subscriber::set_global_default(keeper);
}

fn session(db: Omnigraph) -> Session {
    Session::from_defaults(Arc::new(db), SessionSettings::default())
}

/// Seeded-runtime smoke: the tokio_unstable `rng_seed` current-thread
/// runtime makes `select!` tie-breaks a pure function of the seed.
#[test]
#[serial]
fn dst_seeded_runtime_reproducible_select() {
    fn branch_sequence(seed: u64) -> Vec<u8> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()))
            .build_local(Default::default())
            .expect("seeded current-thread runtime builds");
        runtime.block_on(async {
            let mut picks = Vec::with_capacity(64);
            for _ in 0..64 {
                // Both branches always-ready: the winner is the scheduler
                // RNG's tie-break — the exact nondeterminism rng_seed pins.
                let pick = tokio::select! {
                    _ = std::future::ready(()) => 0u8,
                    _ = std::future::ready(()) => 1u8,
                };
                picks.push(pick);
            }
            picks
        })
    }

    let a1 = branch_sequence(42);
    let a2 = branch_sequence(42);
    let b = branch_sequence(43);
    assert_eq!(a1, a2, "same seed must replay the same select tie-breaks");
    assert!(
        a1.contains(&0) && a1.contains(&1),
        "both branches should win sometimes (sanity: ties are actually random)"
    );
    assert_ne!(a1, b, "different seeds should diverge over 64 rounds");
}

/// HARNESS META-TEST — the determinism contract, checked not believed:
/// same scenario, fresh universes ⇒ IDENTICAL reports including commit ids
/// (the installed identity seam makes ids comparable across runs).
#[test]
#[serial]
fn dst_harness_same_seed_identical_universes_including_ids() {
    let sc = Scenario {
        seed: 11,
        ops: 30,
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-h-a", &sc);
    let b = run_universe("shared-memory://dst-h-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "same seed must replay byte-identical reports",
    );

    let c = run_universe(
        "shared-memory://dst-h-c",
        &Scenario {
            seed: 12,
            ops: 30,
            ..Default::default()
        },
    );
    assert_ne!(a.commit_ids, c.commit_ids, "different seed, different ids");
}

/// CRASH/RECOVERY SIM — the DST payload omnigraph actually needs: die in a
/// chosen window mid-write, prove invisibility + recovery convergence, and
/// prove the whole crash simulation REPLAYS identically from its seed.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_harness_crash_recovery_deterministic() {
    let _scenario = omnigraph::seams::FailScenario::setup();
    let sc = Scenario {
        seed: 21,
        ops: 24,
        crash_at: Some((
            7,
            omnigraph::seams::catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE.name(),
        )),
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-hc-a", &sc);
    assert_eq!(a.crashes, 1);
    let b = run_universe("shared-memory://dst-hc-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "the crash simulation must replay identically",
    );
}

/// THE HUNT — TARGETED SCHEDULING: run over the whole failpoint catalog,
/// scheduling each window's crash only ON an op whose kind matches the
/// window's family (`window_matches`) — a blind fixed op index made 736 of
/// 873 universes misses by construction. A window whose precondition is an
/// earlier crash's aftermath gets that setup crash first
/// (`setup_crash_for`), and a hit is the window's own verdict
/// (`window_hit`), never the setup's. Windows in
/// `harness::REACH_EXPECTED_DARK` are not scheduled; the reach census owns
/// them. Families the workload has no op for are reported as
/// "unschedulable" so the coverage report says WHY each dark window is
/// dark. Any panic is a find.
#[cfg(feature = "failpoints")]
#[test]
#[ignore = "hunt: targeted-scheduling catalog run; run explicitly with -- --ignored"]
fn dst_hunt_crash_window_sweep() {
    let _scenario = omnigraph::seams::FailScenario::setup();

    // Per schedulable window: a (seed × skip) matrix — different seeds sample
    // different op streams, skip k schedules the crash on the (k+1)-th
    // family-matching op so deep path-dependent windows (adopt vs rewrite
    // merge routes) see several distinct matching ops — stopping at first hit.
    let mut hit: Vec<&str> = Vec::new();
    let mut never_reached: Vec<&str> = Vec::new();
    let mut unschedulable: Vec<&str> = Vec::new();
    let mut expected_dark: Vec<&str> = Vec::new();
    let mut universes = 0usize;
    for (w, window) in catalog::CRASH_WINDOWS.iter().enumerate() {
        // The reach census proves these dark; scheduling them only burns cells.
        if omnigraph_dst::harness::expected_dark_reason(window).is_some() {
            expected_dark.push(window);
            continue;
        }
        if !omnigraph_dst::harness::workload_can_reach(window) {
            unschedulable.push(window);
            continue;
        }
        let mut hit_any = false;
        'attempts: for seed in [7u64, 8, 9, 10, 11, 12] {
            for skip in [0usize, 1, 2, 3] {
                let sc = hunt_window_scenario(seed, window, skip);
                let root = format!("shared-memory://dst-hunt-{w}-{seed}-{skip}");
                let report = run_universe(&root, &sc);
                universes += 1;
                if window_hit(&report, window) {
                    // Print the per-hit reconcile verdict for the ledger.
                    println!(
                        "dst hunt verdict: {window} seed={seed} skip={skip} ops={} {:?} issues={:?}",
                        sc.ops, report.reconcile_verdicts, report.known_issues
                    );
                    hit_any = true;
                    break 'attempts;
                }
            }
        }
        if hit_any {
            hit.push(window);
        } else {
            never_reached.push(window);
        }
    }

    // CROSSING-PROBE pass over the dark windows: record-only callbacks tell
    // "crossed-but-ABSORBED" (the engine heals the injected failure — branch
    // post_native ambiguity classifiers) apart from genuinely never reached
    // (workload/path gap).
    let mut absorbed: Vec<&str> = Vec::new();
    let mut dark: Vec<&str> = Vec::new();
    for (w, window) in never_reached.drain(..).enumerate() {
        let mut crossed_any = false;
        'probe: for seed in [7u64, 8, 9, 10] {
            for skip in [0usize, 1] {
                let sc = Scenario {
                    probe_only: true,
                    ..hunt_window_scenario(seed, window, skip)
                };
                let root = format!("shared-memory://dst-probe-{w}-{seed}-{skip}");
                let report = run_universe(&root, &sc);
                universes += 1;
                if report.crossed {
                    crossed_any = true;
                    break 'probe;
                }
            }
        }
        if crossed_any {
            absorbed.push(window);
        } else {
            dark.push(window);
        }
    }

    println!(
        "HUNT COMPLETE ({universes} universes): {} hit, {} crossed-but-absorbed, {} never reached, {} unschedulable, {} expected dark",
        hit.len(),
        absorbed.len(),
        dark.len(),
        unschedulable.len(),
        expected_dark.len()
    );
    println!("hit: {hit:?}");
    println!("crossed-but-absorbed (self-healing verified live): {absorbed:?}");
    println!("never reached (workload/path gap): {dark:?}");
    println!("unschedulable (need schema/init workload ops): {unschedulable:?}");
    println!("expected dark (harness::REACH_EXPECTED_DARK, not scheduled): {expected_dark:?}");
    assert!(
        !hit.is_empty(),
        "coverage assertion: the hunt must actually reach SOME windows"
    );
}

/// Did the universe's scheduled crash land on `window`? A crashed op
/// records `crash:<window>@op<i>` and a cleanup the window left owing a
/// table records `deferred:<window>@op<i>`; a setup crash names its own
/// window, so it never counts for the target.
fn window_hit(report: &omnigraph_dst::harness::UniverseReport, window: &str) -> bool {
    report.reconcile_verdicts.iter().any(|(tag, _, _)| {
        tag.strip_prefix("crash:")
            .or_else(|| tag.strip_prefix("deferred:"))
            .and_then(|rest| rest.split_once('@'))
            .is_some_and(|(hit, _)| hit == window)
    })
}

/// Both hunt passes use the same setup and op stream; the probe changes
/// only whether the target window injects a failure.
fn hunt_window_scenario(seed: u64, window: &'static str, skip: usize) -> Scenario {
    Scenario {
        seed,
        ops: 24,
        setup_crash: omnigraph_dst::harness::setup_crash_for(window),
        crash_on_match: Some((window, skip)),
        // Widen only where required, preserving branch-verb frequency elsewhere.
        wide: omnigraph_dst::harness::window_needs_wide(window),
        schema_ops: omnigraph_dst::harness::window_needs_schema_ops(window),
        ..Default::default()
    }
}

/// The fleet's window arm: the window's milestone recipe woven into the
/// seeded stream, its setup crash first when it has one
/// (`setup_crash_for`), and the window's crash on the first matching op
/// after it.
fn fleet_window_scenario(seed: u64, window: &'static str) -> Scenario {
    Scenario {
        seed,
        ops: 30,
        setup_crash: omnigraph_dst::harness::setup_crash_for(window),
        crash_on_match: Some((window, 0)),
        reach_target: Some(window),
        wide: omnigraph_dst::harness::window_needs_wide(window),
        schema_ops: omnigraph_dst::harness::window_needs_schema_ops(window),
        ..Default::default()
    }
}

/// Regression for the schema-add poisoned traversal originally reduced
/// from seed 4040 op[17]. Adding an optional property after a mutation must
/// preserve exact node and edge content on the live, refreshed, and reopened
/// handles. This focused sequence passes with Lance 11; randomized schema-op
/// qualification remains separate from the unchanged wide-workload sampler.
#[test]
#[serial]
fn dst_schema_add_property_after_mutation_preserves_traversal() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build_local(Default::default())
        .expect("runtime");
    runtime.block_on(async move {
        let root = "shared-memory://dst-schema-add-traversal";
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(
                root,
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("load");
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "w3")], &[("$age", 69)]),
        )
        .await
        .expect("one mutation before the schema apply is the whole trigger");

        let mut expected_persons = fixture_persons();
        expected_persons.insert("w3".to_string(), 69);
        let expected_persons: Vec<_> = expected_persons
            .into_iter()
            .map(|(name, age)| (name, age, -1))
            .collect();
        let mut expected_knows = fixture_knows();
        expected_knows.sort();

        let evolved = omnigraph_dst::fixtures::schema_with_extras(1);
        Box::pin(db.apply_schema(&evolved))
            .await
            .expect("apply_schema (add optional Person prop) reports success");

        let persons = query_main(&db, MUTATION_QUERIES, "all_persons", &Default::default())
            .await
            .expect("plain node scan works after the apply");
        assert_eq!(persons.num_rows(), 5);

        assert_eq!(
            person_rows(&db).await,
            expected_persons,
            "live handle preserves exact node content after schema apply"
        );
        assert_eq!(
            knows_pairs_on(&db, "main").await,
            expected_knows,
            "live handle preserves exact edge content after schema apply"
        );

        Box::pin(db.refresh()).await.expect("refresh");
        assert_eq!(
            person_rows(&db).await,
            expected_persons,
            "refreshed handle preserves exact node content"
        );
        assert_eq!(
            knows_pairs_on(&db, "main").await,
            expected_knows,
            "refreshed handle preserves exact edge content"
        );

        drop(db);
        let db2 = session(
            Omnigraph::open_with_storage(root, storage)
                .await
                .expect("reopen"),
        );
        assert_eq!(
            person_rows(&db2).await,
            expected_persons,
            "reopened handle preserves exact node content"
        );
        assert_eq!(
            knows_pairs_on(&db2, "main").await,
            expected_knows,
            "reopened handle preserves exact edge content"
        );
    })
}

/// Kills init at each window and replays the birth outcome twice.
/// Error-return cleanup is covered separately in `tests/integration/torn_init.rs`.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_birth_contract_sweep() {
    use omnigraph_dst::harness::{BirthOutcome, run_birth_universe};
    let _scenario = omnigraph::seams::FailScenario::setup();

    #[allow(clippy::type_complexity)]
    let cases: [(&'static str, &dyn Fn(&BirthOutcome) -> bool, &str); 2] = [
        (
            omnigraph::seams::catalog::INIT_POST_MANIFEST_CREATE.name(),
            &|o| *o == BirthOutcome::DiedThenOpensClean,
            "DiedThenOpensClean (post-#495 init-cleanup fix)",
        ),
        (
            omnigraph::seams::catalog::INIT_AFTER_COORDINATOR_INIT.name(),
            &|o| *o == BirthOutcome::DiedThenOpensClean,
            "DiedThenOpensClean (post-#495 init-cleanup fix)",
        ),
    ];

    for (window, expect, label) in cases {
        for replay in 0..2 {
            let root_owned = format!("shared-memory://dst-birth-{window}-{replay}");
            let root: &'static str = Box::leak(root_owned.into_boxed_str());
            let outcome = run_birth_universe(root, window);
            println!("BIRTH {window} [{replay}]: {outcome:?}");
            assert!(
                expect(&outcome),
                "birth contract CHANGED at {window}: expected {label}, got {outcome:?} \
                 — engine fix landed (update this pin) or a NEW birth class appeared"
            );
        }
    }
}

/// OPEN-CRASH contract (active): an injected failure during open
/// must be EFFECT-FREE — the next open succeeds with data intact (asserted
/// inside the runner). `open.before_schema_contract_read` is on the open
/// path and dies; `schema_reload.before_contract_read` is NOT on the plain
/// open path (it belongs to the schema-reload verb — reachable once schema
/// ops re-enter the workload after the harness fix), pinned honestly as
/// not-dying so we learn if that ever changes.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_open_crash_is_effect_free() {
    use omnigraph_dst::harness::run_open_crash_universe;
    let _scenario = omnigraph::seams::FailScenario::setup();
    assert!(
        run_open_crash_universe(
            "shared-memory://dst-opencrash-contract",
            omnigraph::seams::catalog::OPEN_BEFORE_SCHEMA_CONTRACT_READ.name(),
        ),
        "open.before_schema_contract_read is no longer hit on the open path"
    );
    assert!(
        !run_open_crash_universe(
            "shared-memory://dst-opencrash-reload",
            omnigraph::seams::catalog::SCHEMA_RELOAD_BEFORE_CONTRACT_READ.name(),
        ),
        "schema_reload.before_contract_read started firing on the PLAIN open path — \
         update the birth/open sweeps (it was reload-verb-only when pinned)"
    );
}

/// TIME-TRAVEL ORACLE pin: a plain 30-op universe must
/// record a substantial main history (every head advance paired with the
/// model's state at that moment), re-read EVERY recorded commit through
/// `ReadTarget::Snapshot` at final audit (snapshot equality: persons via raw
/// scan + edges via a real traversal), pass the conservative Person
/// graph diff check over every adjacent pair — and replay identically,
/// history commit ids included.
#[test]
#[serial]
fn dst_v17_time_travel_history_replays() {
    let sc = Scenario {
        seed: 33,
        ops: 30,
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-tt-a", &sc);
    // History length is workload-dependent (truncated at every cleanup —
    // see run_universe's truncation note); >= 2 proves recording is alive
    // (baseline + at least one post-horizon advance).
    assert!(
        a.history_commits.len() >= 2,
        "history recording looks dead (got {} entries)",
        a.history_commits.len()
    );
    let b = run_universe("shared-memory://dst-tt-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "time-travel universe must replay identically",
    );
}

/// SESSION-CLASSIFIER HONESTY PROOF: the bystander-coherence
/// classifier is a pure function — feed it synthetic views and every
/// anomaly class must trigger exactly where designed. No engine involved.
#[test]
fn dst_session_classifier_honesty() {
    use omnigraph_dst::harness::{SessionAnomaly, classify_bystander_view};
    fn p(n: &str, a: i64, v: i64) -> (String, i64, i64) {
        (n.to_string(), a, v)
    }
    let s0 = (vec![p("a", 1, 1)], vec![]);
    let s1 = (vec![p("a", 1, 1), p("b", 2, 2)], vec![]);
    let states = vec![s0.clone(), s1.clone()];

    // Lawfully behind, first observation → index 0.
    assert_eq!(
        classify_bystander_view((&s0.0, &s0.1), &states, None),
        Ok(0)
    );
    // Lawful advance 0 → 1.
    assert_eq!(
        classify_bystander_view((&s1.0, &s1.1), &states, Some(0)),
        Ok(1)
    );
    // Staying put is lawful (monotone, not strictly increasing).
    assert_eq!(
        classify_bystander_view((&s1.0, &s1.1), &states, Some(1)),
        Ok(1)
    );
    // A view no state ever had → FabricatedState.
    let fabricated = (vec![p("z", 9, 9)], Vec::<(String, String)>::new());
    assert_eq!(
        classify_bystander_view((&fabricated.0, &fabricated.1), &states, None),
        Err(SessionAnomaly::FabricatedState)
    );
    // Serving s0 after having served s1 → NonMonotonicRead.
    assert_eq!(
        classify_bystander_view((&s0.0, &s0.1), &states, Some(1)),
        Err(SessionAnomaly::NonMonotonicRead)
    );
    // Duplicate states resolve to the NEWEST index (monotone-friendly).
    let dup_states = vec![s0.clone(), s1.clone(), s0.clone()];
    assert_eq!(
        classify_bystander_view((&s0.0, &s0.1), &dup_states, Some(1)),
        Ok(2)
    );
}

/// SESSION-ORACLE pin — the session oracle live in a full universe: the
/// bystander gets checked on the verification cadence + after maintenance
/// + at final quiesce (trail non-empty, monotone by construction since the
/// classifier enforced it), and the whole universe — session checks
/// included — replays identically.
#[test]
#[serial]
fn dst_sessions_agree_and_replay() {
    let sc = Scenario {
        seed: 44,
        ops: 24,
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-sess-a", &sc);
    assert!(
        !a.bystander_trail.is_empty(),
        "the session oracle never ran (empty bystander trail)"
    );
    // Print which history index the idle handle observed at each check.
    println!(
        "BYSTANDER TRAIL: {:?} (history len {})",
        a.bystander_trail,
        a.history_commits.len()
    );
    let b = run_universe("shared-memory://dst-sess-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "session-oracle universe must replay identically",
    );
}

#[test]
#[serial]
fn dst_maintenance_commit_uses_execution_branch() {
    for (seed, op) in [(228_301, 13), (228_317, 9)] {
        // Both streams generate Optimize for b0, but maintenance acts on main.
        // Cut its second physical write regardless of earlier control writes.
        let prefix = run_universe(
            &format!("shared-memory://dst-maintenance-prefix-{seed}"),
            &Scenario {
                seed,
                ops: op,
                die_at_write: Some(usize::MAX),
                ..Default::default()
            },
        );
        let write = prefix.writes_observed + 2;
        let report = run_universe(
            &format!("shared-memory://dst-maintenance-commit-{seed}"),
            &Scenario {
                seed,
                ops: 30,
                die_at_write: Some(write),
                ..Default::default()
            },
        );
        assert!(report.crash_state_hit);
        assert_eq!(
            report.maintenance_reruns, 1,
            "the cut must exercise maintenance"
        );
        assert!(report.reconcile_verdicts.iter().any(|(tag, outcome, _)| {
            tag == &format!("crash-state:write#{write}@op{op}") && outcome == "Applied"
        }));
    }
}

/// PHYSICAL-CHANNEL ORACLE, honesty proof — FLIPPED on the #474 fix
/// (self-loop edges are ordinary visible edges; issue #474, fixed in PR #476): seed 10's
/// op stream opens with insert w2 → add_friend(w2, w2), the old ghost
/// shape. The self-loop must now read back through the QUERY channel like
/// any edge (the mid-run world differential asserts it), the ghost set
/// must be EMPTY, and physical == logical at the final audit. This pin
/// keeps the dead class dead: a reappearing nonempty ghost delta means the
/// engine regressed to storing rows traversal hides.
#[test]
#[serial]
fn dst_v16_physical_oracle_pins_ghost_delta() {
    let sc = Scenario {
        seed: 10,
        ops: 2,
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-export-a", &sc);
    assert_eq!(
        a.ghost_edges,
        Vec::<(String, String)>::new(),
        "post-#474 there is no physical-vs-logical edge delta: a nonempty \
         ghost set means stored-but-traversal-hidden rows came back"
    );
    let b = run_universe("shared-memory://dst-export-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "raw-oracle universe must replay identically",
    );
}

/// Wide workloads preserve every oracle and strict replay, including cleanup
/// after deleting and recreating a logical branch name.
#[test]
#[serial]
fn dst_v14_wide_workload_replays() {
    for (seed, ops) in [(4040, 36), (10009, 30)] {
        let sc = Scenario {
            seed,
            ops,
            wide: true,
            ..Default::default()
        };
        let a = run_universe(&format!("shared-memory://dst-wide-{seed}-a"), &sc);
        let b = run_universe(&format!("shared-memory://dst-wide-{seed}-b"), &sc);
        omnigraph_dst::harness::assert_strict_replay(
            &a,
            &b,
            "wide universe must replay identically",
        );
        assert!(a.verified > 0);
        assert!(!a.commit_ids.is_empty());
    }
}

/// TRACE-DIFF HUNT — the instrument that NAMES the residual concurrent leak:
/// rerun the racing-actors universe pair until a divergence is caught, then
/// diff the TRACE logs; the first meaningfully differing line is the site.
#[test]
#[ignore = "trace-diff hunt for the residual concurrent leak; run explicitly"]
fn dst_trace_diff_hunt() {
    for attempt in 0..15 {
        let root_a = format!("shared-memory://dst-td-{attempt}-a");
        let root_b = format!("shared-memory://dst-td-{attempt}-b");
        // Roots must be 'static for the universe fn; a tiny deliberate
        // Box::leak per attempt is fine in a test.
        let root_a: &'static str = Box::leak(root_a.into_boxed_str());
        let root_b: &'static str = Box::leak(root_b.into_boxed_str());
        let (a, log_a) = trace::capture_trace(|| concurrent_universe(root_a, 1234));
        let (b, log_b) = trace::capture_trace(|| concurrent_universe(root_b, 1234));
        if a == b {
            println!("attempt {attempt}: universes agreed, retrying for a divergence");
            continue;
        }
        println!(
            "attempt {attempt}: DIVERGENCE CAUGHT (commits {} vs {})",
            a.1, b.1
        );
        match trace::first_trace_divergence(&log_a, &log_b, 8) {
            Some((line, ctx)) => {
                println!("{ctx}");
                panic!("trace divergence located at line {line} — see context above");
            }
            None => {
                panic!(
                    "reports diverged but traces are digit-equivalent — \
                     leak is below TRACE visibility; next: add tracing to the suspect path"
                );
            }
        }
    }
    println!("no divergence in 15 attempts — leak may be fixed or rarer than 1/15");
}

/// CROSS-PROCESS REPLAY PROBE — the TRUE determinism contract: same seed +
/// SAME root + fresh process ⇒ identical universe. (The in-process A/B
/// comparator necessarily uses different roots, whose names hash differently
/// into per-process maps — an asymmetry the real replay use-case never has.)
/// Driven by an external runner that invokes this test in N processes and
/// diffs the REPORT lines.
#[test]
#[ignore = "cross-process probe; driven by the external pair-runner"]
fn dst_probe_print_report() {
    // The full deterministic-mode flag: backoff jitter off, slot picker
    // deterministic, spawn_cpu inline, deletion-file ids counted. (Without
    // it: 6 distinct outcomes across 12 processes — the unpatched baseline.)
    // When DST_TRACE_FILE is set, capture the full TRACE log for the
    // cross-process differ (the instrument that names the residual leak).
    if let Some(path) = std::env::var_os("DST_TRACE_FILE") {
        let (report, log) =
            trace::capture_trace(|| concurrent_universe("shared-memory://dst-proc-probe", 1234));
        std::fs::write(path, log).expect("write trace file");
        println!("REPORT:{report:?}");
    } else {
        let report = concurrent_universe("shared-memory://dst-proc-probe", 1234);
        println!("REPORT:{report:?}");
    }
}

/// Diagnostic for the entropy shim (mad-turmoil experiment): call the OS
/// entropy symbol directly and print the bytes. With DST_ENTROPY_SEED set,
/// two FRESH PROCESSES must print IDENTICAL bytes — that proves link-time
/// interposition is live and installed; real libc entropy could never repeat.
#[test]
#[ignore = "entropy-shim diagnostic; run explicitly in fresh processes"]
fn dst_entropy_shim_diagnostic() {
    unsafe extern "C" {
        fn getentropy(buf: *mut u8, buflen: usize) -> i32;
    }
    let mut buf = [0u8; 16];
    let rc = unsafe { getentropy(buf.as_mut_ptr(), 16) };
    println!("ENTROPY:{rc}:{buf:?}");
    let state = std::collections::hash_map::RandomState::new();
    use std::hash::{BuildHasher, Hasher};
    let mut h = state.build_hasher();
    h.write(b"probe");
    println!("RANDOMSTATE:{}", h.finish());
}

/// SWARM-IN-MINIATURE — a seed fleet: every seed is a distinct universe with
/// a distinct workload shape; every universe must satisfy every oracle.
#[test]
#[serial]
fn dst_harness_swarm_five_seeds() {
    for seed in [101u64, 102, 103, 104, 105] {
        let sc = Scenario {
            seed,
            ops: 10 + (seed % 23) as usize,
            ..Default::default()
        };
        let root = format!("shared-memory://dst-hs-{seed}");
        let report = run_universe(&root, &sc);
        assert!(!report.commit_ids.is_empty(), "seed {seed}: no commits?");
    }
}

/// Extract the sorted `name` column of node:Person — the workload's
/// observable end state (ULID row ids deliberately NOT compared: they are
/// fresh per run until the IdGenerator seam exists — alpha-normalization
/// by omission).
async fn person_names_sorted(db: &Omnigraph) -> Vec<String> {
    use arrow_array::{Array, StringArray};
    let mut names = Vec::new();
    for batch in read_table(db, "node:Person").await {
        let col = batch
            .column_by_name("name")
            .expect("Person has a name column");
        let col = col.as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..col.len() {
            if col.is_valid(i) {
                names.push(col.value(i).to_string());
            }
        }
    }
    names.sort();
    names
}

/// Seeded random workload through the REAL write path (mutations = real
/// commits, OCC, manifest publishes) against a fresh in-memory root.
/// Returns the observable end state.
async fn run_seeded_workload(root: &str, seed: u64, ops: usize) -> Vec<String> {
    let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
    let db = session(
        Omnigraph::init_with_storage(root, TEST_SCHEMA, storage, InitOptions::default())
            .await
            .expect("init workload root"),
    );
    db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
        .await
        .expect("seed data");

    let mut rng = SplitMix64(seed);
    // Small closed name alphabet — collisions and delete-then-reinsert on
    // purpose (the shared-alphabet trick from proptest_equivalence).
    let names = ["w0", "w1", "w2", "w3", "w4", "w5", "w6", "w7"];
    for _ in 0..ops {
        let name = names[rng.below(names.len() as u64) as usize];
        let age = rng.below(90) as i64;
        let op = rng.below(3);
        let result = match op {
            0 => {
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", name)], &[("$age", age)]),
                )
                .await
            }
            1 => {
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "set_age",
                    &mixed_params(&[("$name", name)], &[("$age", age)]),
                )
                .await
            }
            _ => {
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "remove_person",
                    &mixed_params(&[("$name", name)], &[]),
                )
                .await
            }
        };
        // Ops on absent names may legitimately no-op; hard errors must not
        // happen on this fault-free workload.
        result.expect("fault-free workload op must not error");
    }
    person_names_sorted(&db).await
}

/// Observable end state incl. ages and commit count — the concurrent
/// experiment compares (name, age) pairs, not just names, because final ages
/// depend on the ORDER interleaved actors' ops landed: schedule-sensitive by
/// construction, so equality across same-seed runs demonstrates schedule
/// determinism, not just data determinism.
async fn end_state(db: &Omnigraph) -> (Vec<(String, i64)>, usize) {
    use arrow_array::{Array, Int32Array, StringArray};
    let mut pairs = Vec::new();
    for batch in read_table(db, "node:Person").await {
        let names = batch
            .column_by_name("name")
            .expect("name column")
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();
        let ages = batch
            .column_by_name("age")
            .expect("age column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .clone();
        for i in 0..names.len() {
            if names.is_valid(i) {
                let age = if ages.is_valid(i) {
                    ages.value(i) as i64
                } else {
                    -1
                };
                pairs.push((names.value(i).to_string(), age));
            }
        }
    }
    pairs.sort();
    let commits = db.list_commits(Some("main")).await.unwrap().len();
    (pairs, commits)
}

/// One concurrent actor: its own engine handle on the SHARED root, its own
/// derived RNG stream, interleaving with siblings at every await point
/// under the seeded scheduler. An OCC loser's conflict is a LEGAL outcome
/// when handles race on one root — retried (bounded); every other error is
/// a real failure.
async fn actor_workload(db: Session, actor_seed: u64, ops: usize) {
    let mut rng = SplitMix64(actor_seed);
    let names = ["w0", "w1", "w2", "w3", "w4", "w5", "w6", "w7"];
    for _ in 0..ops {
        let name = names[rng.below(names.len() as u64) as usize];
        let age = rng.below(90) as i64;
        let op = rng.below(3);
        let mut attempts = 0u32;
        loop {
            let result = match op {
                0 => {
                    mutate_main(
                        &db,
                        MUTATION_QUERIES,
                        "insert_person",
                        &mixed_params(&[("$name", name)], &[("$age", age)]),
                    )
                    .await
                }
                1 => {
                    mutate_main(
                        &db,
                        MUTATION_QUERIES,
                        "set_age",
                        &mixed_params(&[("$name", name)], &[("$age", age)]),
                    )
                    .await
                }
                _ => {
                    mutate_main(
                        &db,
                        MUTATION_QUERIES,
                        "remove_person",
                        &mixed_params(&[("$name", name)], &[]),
                    )
                    .await
                }
            };
            match result {
                Ok(_) => break,
                Err(err) => {
                    // Two species observed so far, both `kind: Conflict`:
                    // ReadSetChanged (graph-head authority moved) and
                    // ExpectedVersionMismatch (stale table view). The legal
                    // set is the conflict KIND, not one detail shape.
                    let is_occ_conflict = format!("{err:?}").contains("kind: Conflict");
                    assert!(is_occ_conflict, "only OCC conflicts are legal: {err:?}");
                    attempts += 1;
                    assert!(attempts < 64, "OCC retry budget exhausted for {name}");
                    tokio::task::yield_now().await;
                }
            }
        }
        tokio::task::yield_now().await;
    }
}

/// THE three-actor experiment: three actors racing on one root under the seeded
/// single-threaded scheduler. Same root seed ⇒ same actor seeds ⇒ same ops —
/// but the INTERLEAVING is the scheduler's, and final ages + commit order are
/// interleaving-sensitive. If two same-seed universes agree, the whole system
/// (engine + write queue + Lance-in-memory) is schedule-deterministic at the
/// observable level under the harness config.
fn concurrent_universe(root: &'static str, seed: u64) -> (Vec<(String, i64)>, usize) {
    let mut seeds = SplitMix64(seed);
    let runtime_seed = seeds.next_u64();
    let actor_seeds = [seeds.next_u64(), seeds.next_u64(), seeds.next_u64()];
    let runtime = tokio::runtime::Builder::new_current_thread()
        // Lance's commit path needs timers (commit.rs timeout); the clock is
        // VIRTUAL (start_paused) so sleep ordering is deterministic and
        // compressed.
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("seeded runtime");
    runtime.block_on(async move {
        // Identity + clock seams installed: ULIDs and wall-time reads in this
        // universe come from the seed tree / logical clock.
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(seeds.next_u64()),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(
                root,
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init shared root"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("seed data");
        drop(db);

        let mut handles = Vec::new();
        for actor_seed in actor_seeds {
            let actor_db = session(
                Omnigraph::open_with_storage(root, storage.clone())
                    .await
                    .expect("actor handle on shared root"),
            );
            handles.push(tokio::task::spawn_local(actor_workload(
                actor_db, actor_seed, 12,
            )));
        }
        for handle in handles {
            handle.await.expect("actor task join");
        }

        let db = session(
            Omnigraph::open_with_storage(root, storage)
                .await
                .expect("post-run handle"),
        );
        end_state(&db).await
    })
}

#[test]
#[ignore = "KNOWN NONDETERMINISM, root-caused: \
lance-core backoff.rs:65 draws unseeded rand::rng() jitter inside commit-retry \
and sleeps real tokio timers; global lance-cpu runtime (utils/tokio.rs:52) runs \
off the seeded thread. Diverges ~half of runs under cross-handle contention. \
Un-ignore after the Lance jitter seam (upstream PR) or a libc entropy shim."]
fn dst_concurrent_same_seed_same_universe() {
    // Quiesce config, rayon half: one-thread global pool ⇒ any rayon work
    // Lance does during writes runs sequentially and deterministically.
    // Must run before anything builds the global pool (env read at build).
    // Neutralize lance-core's unseeded backoff draws (jitter + slot) —
    // the root cause named in the #[ignore] note above.

    let a = concurrent_universe("shared-memory://dst-spike-c-a", 1234);
    let b = concurrent_universe("shared-memory://dst-spike-c-b", 1234);
    assert_eq!(
        a, b,
        "same seed, fresh universes, racing actors: end state + commit count must match"
    );

    let c = concurrent_universe("shared-memory://dst-spike-c-c", 4321);
    assert_ne!(
        a.0, c.0,
        "different seed should reach a different end state"
    );
}

/// Semantic-level seed replay: the same seeded workload replayed in a
/// fresh root must reach the SAME observable end state. (Weaker than the
/// TRACE-level rerun-diff — that needs the IdGenerator/clock seams first —
/// but already covers the full real write path: commits, OCC, publishes.)
#[tokio::test]
#[serial]
async fn dst_same_seed_same_end_state() {
    let a = run_seeded_workload("shared-memory://dst-replay-a", 7, 40).await;
    let b = run_seeded_workload("shared-memory://dst-replay-b", 7, 40).await;
    assert_eq!(a, b, "same seed, fresh roots: end states must match");

    let c = run_seeded_workload("shared-memory://dst-replay-c", 8, 40).await;
    assert_ne!(a, c, "different seed should reach a different end state");
}

#[tokio::test]
#[serial]
async fn dst_memory_graph_end_to_end() {
    let uri = "shared-memory://dst-spike-s1";
    let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());

    // Init + load + index, all in memory.
    let db = session(
        Omnigraph::init_with_storage(uri, TEST_SCHEMA, storage.clone(), InitOptions::default())
            .await
            .expect("init on shared-memory root"),
    );
    db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
        .await
        .expect("load test data");
    db.ensure_indices_as(None).await.expect("ensure indices");

    let persons = count_rows(&db, "node:Person").await;
    assert!(persons > 0, "loaded graph must have Person rows");

    // Mutate through the normal write path so a commit happens in-memory.
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "DstSpike")], &[("$age", 1)]),
    )
    .await
    .expect("insert through write path");
    assert_eq!(count_rows(&db, "node:Person").await, persons + 1);

    // Reopen through a FRESH handle sharing only the adapter + the process:
    // proves both storage realms persist independent of the first handle.
    drop(db);
    let db2 = session(
        Omnigraph::open_with_storage(uri, storage)
            .await
            .expect("reopen on shared-memory root"),
    );
    assert_eq!(
        count_rows(&db2, "node:Person").await,
        persons + 1,
        "reopened handle must see the committed mutation"
    );
}

/// Seeded failures after detached effects or before manifest publication.
/// Full model checks, atomicity arbitration and strict replay stay enabled;
/// Lance-call weather has a separate owner outside strict replay.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_v11_fault_injection_atomicity_and_replay() {
    let _scenario = omnigraph::seams::FailScenario::setup();
    let sc = Scenario {
        seed: 71,
        ops: 30,
        faults: Some(omnigraph_dst::harness::FaultPlan {
            seed: 7100,
            error_pct: 15,
            engine_effect_error_pct: 35,
            read_error_pct: 10,
            latency_pct: 30,
            max_latency_ms: 7,
            lance_realm: false,
            ack_loss_pct: 0,
            client_retry: false,
            ..Default::default()
        }),
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-fault-a", &sc);
    let b = run_universe("shared-memory://dst-fault-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "faulty universes must replay identically",
    );
    assert!(
        a.engine_effects_injected > 0 && a.legal_rejections >= a.engine_effects_injected,
        "counted engine effects must fail workload operations: {a:?}"
    );
    assert!(a.verified > 0);

    for (window, fault_seed) in [
        ("mutation.post_table_commit", 0),
        ("graph_publish.before_commit_append", 1),
    ] {
        for persistent in [false, true] {
            let probe = Scenario {
                seed: 71,
                ops: 1,
                reach_target: Some(window),
                crash_on_match: (!persistent).then_some((window, 0)),
                probe_only: !persistent,
                probe_window: persistent.then_some(window),
                faults: Some(omnigraph_dst::harness::FaultPlan {
                    seed: fault_seed,
                    engine_effect_error_pct: 100,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let first = run_universe(
                &format!("shared-memory://dst-effect-probe-{window}-{persistent}-a"),
                &probe,
            );
            assert!(
                first.crossed,
                "effect probe {window}: crossing was suppressed"
            );
            assert_eq!(first.engine_effects_injected, 0);
            assert_eq!(first.crashes, 0);
            assert!(
                first.end_state.iter().any(|(name, _, _)| name == "mm1"),
                "effect probe {window}: the observed insert did not publish"
            );
            let second = run_universe(
                &format!("shared-memory://dst-effect-probe-{window}-{persistent}-b"),
                &probe,
            );
            omnigraph_dst::harness::assert_strict_replay(
                &first,
                &second,
                "effect weather must preserve crossing-probe replay",
            );
        }
    }
}

/// Historical instrument for adapter-read schedules, excluded from the suite.
/// Current serving no longer reads schema files.
#[test]
#[serial]
#[ignore = "instrument: bounded-staleness seed search — run explicitly"]
fn dst_staleness_seed_search() {
    for seed in 251u64..291 {
        let sc = Scenario {
            seed,
            ops: 30,
            faults: Some(omnigraph_dst::harness::FaultPlan {
                seed: seed * 100,
                stale_read_pct: 15,
                stale_list_pct: 15,
                max_lag_ticks: 4,
                ..Default::default()
            }),
            ..Default::default()
        };
        let a = match omnigraph_dst::harness::run_universe_caught(
            &format!("shared-memory://dst-s25-search-{seed}-a"),
            &sc,
        ) {
            Ok(report) => report,
            Err(panic) => {
                println!(
                    "seed {seed}: RED {}",
                    omnigraph_dst::harness::panic_message(&*panic)
                );
                continue;
            }
        };
        let b = match omnigraph_dst::harness::run_universe_caught(
            &format!("shared-memory://dst-s25-search-{seed}-b"),
            &sc,
        ) {
            Ok(report) => report,
            Err(panic) => {
                println!(
                    "seed {seed}: RED on replay {}",
                    omnigraph_dst::harness::panic_message(&*panic)
                );
                continue;
            }
        };
        let replays = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            omnigraph_dst::harness::assert_strict_replay(&a, &b, "search")
        }))
        .is_ok();
        println!(
            "seed {seed}: bite={} commits={} replay={}",
            a.stale_reads_served + a.stale_lists_served,
            a.commit_ids.len(),
            replays
        );
    }
}

/// the UNBOUNDED-staleness probe (instrument): every read and
/// listing served maximally old. Expectation from the sequential legality
/// structure: the engine's CAS refuses stale-based writes (typed
/// conflicts), the world likely FREEZES — legal refusals, safety oracles
/// green on the frozen truth. This instrument records that shape (and
/// would catch the far worse alternative: the engine ACCEPTING writes
/// based on ancient reads — model divergence would red inside the run).
#[test]
#[serial]
#[ignore = "instrument: unbounded-staleness first contact — run explicitly"]
fn dst_unbounded_staleness_probe() {
    let sc = Scenario {
        seed: 252,
        ops: 20,
        faults: Some(omnigraph_dst::harness::FaultPlan {
            seed: 25_200,
            stale_read_pct: 100,
            stale_list_pct: 100,
            max_lag_ticks: 1_000_000,
            ..Default::default()
        }),
        ..Default::default()
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_universe("shared-memory://dst-s25-unbounded", &sc)
    }));
    match outcome {
        Ok(r) => println!(
            "dst staleness unbounded probe: SURVIVED — commits={} stale_reads={} \
             stale_lists={} legal_rejections={} (frozen-world shape if commits \
             stayed at setup level)",
            r.commit_ids.len(),
            r.stale_reads_served,
            r.stale_lists_served,
            r.legal_rejections
        ),
        Err(panic) => println!(
            "dst staleness unbounded probe: ORACLE RED — {}",
            omnigraph_dst::harness::panic_message(&*panic)
        ),
    }
}

/// LANCE-REALM FAULT INJECTION: the same `FaultPlan` weather
/// reaches Lance's own table IO (data/txn files, commit protocol) through
/// the provider interposed in the engine's store registry. The injector
/// must actually fire in the Lance realm (`lance_realm_injected > 0` —
/// structurally zero without the interposition); run_universe panics on
/// any oracle violation, so a green run IS the atomicity verdict.
///
/// REPLAY IDENTITY IS DELIBERATELY NOT ASSERTED HERE (2026-08-11):
/// injected Lance-realm errors trigger Lance retry loops whose backoff
/// draws jitter from `rand::rng()` (`lance-core utils/backoff.rs:65`), and
/// pool threads race the harness thread for entropy-shim stream position
/// (the shim's documented "draw order binds" limitation) — so retry
/// OUTCOMES, not just counters, can flip between same-seed runs. This is
/// the exact leak the prepared upstream Lance deterministic-mode
/// contribution closes (ADR 0037, Determinism: what remains, item 1);
/// once it lands, assert two-run `replay_normalized` equality here.
#[test]
#[serial]
fn dst_lance_realm_faults_bite_and_oracles_hold() {
    let sc = Scenario {
        seed: 73,
        ops: 30,
        faults: Some(omnigraph_dst::harness::FaultPlan {
            seed: 7300,
            error_pct: 12,
            read_error_pct: 6,
            latency_pct: 25,
            max_latency_ms: 5,
            lance_realm: true,
            ack_loss_pct: 0,
            client_retry: false,
            ..Default::default()
        }),
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-lance-fault", &sc);
    assert!(
        a.lance_realm_injected > 0,
        "lance-realm faults should actually bite (injected={})",
        a.lance_realm_injected
    );
    assert!(a.verified > 0);
}

/// Availability panel under a short, harsh fault plan (issue #554's
/// descendant). The 13 seeds once wedged a live handle on its own failed
/// attempt's recovery sidecar; since ADR 0067 no writer arms a recovery
/// operation, so nothing can wedge and every seed must run green under the
/// same weather — any red here is a genuine availability or oracle
/// regression. ops is deliberately SHORT and error_pct HIGH so retry
/// chains die instead of rescuing a commit.
#[test]
#[serial]
fn dst_availability_panel_survives_harsh_faults_issue_554() {
    const PANEL: [u64; 13] = [0, 4, 10, 11, 14, 15, 17, 20, 22, 23, 25, 26, 28];
    for seed in PANEL {
        let sc = Scenario {
            seed,
            ops: 10,
            faults: Some(omnigraph_dst::harness::FaultPlan {
                seed: seed * 100,
                error_pct: 80,
                lance_realm: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let root = format!("shared-memory://dst-keep-serving-554-{seed}");
        omnigraph_dst::harness::run_universe_caught(&root, &sc).unwrap_or_else(|panic| {
            panic!(
                "seed {seed}: {}",
                omnigraph_dst::harness::panic_message(panic.as_ref())
            )
        });
    }
}

// The arbitration-widening regression pin
// (`dst_keep_serving_widened_arbitration_no_false_reds` and its seed
// search) retired with ADR 0067's last sidecar writer: a keep-serving
// deferral needs a live handle refused on a pending recovery operation,
// and no writer the workload reaches arms one any more (the 0..60 search
// found no seed entering the shape). The keep-serving machinery itself
// (`Scenario::keep_serving_ops`, the watch, the widened two-op
// arbitration) followed once every sidecar writer was gone.

/// ACK-LOSS: the inverse fault direction — the write HAPPENED, but you're
/// told it failed (a dropped S3 200). Injected AFTER delegation on every
/// adapter-realm write class — effect durable, marked error returned —
/// which pressure-tests retry idempotency: a retried insert against its
/// own durable success; a retried CAS whose expected version its own first
/// attempt advanced (self-collision). Ack-loss ONLY, adapter realm ⇒
/// fully deterministic ⇒ strict replay identity is asserted.
#[test]
#[serial]
fn dst_ack_loss_bite_and_replay() {
    let sc = Scenario {
        seed: 79,
        ops: 30,
        faults: Some(omnigraph_dst::harness::FaultPlan {
            seed: 7900,
            error_pct: 0,
            read_error_pct: 0,
            latency_pct: 0,
            max_latency_ms: 1,
            lance_realm: false,
            ack_loss_pct: 100,
            client_retry: false,
            ..Default::default()
        }),
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-ackloss-a", &sc);
    let b = run_universe("shared-memory://dst-ackloss-b", &sc);
    println!(
        "dst ack-loss: {} acks lost, {} legal rejections, {} checks",
        a.acks_lost, a.legal_rejections, a.verified
    );
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "ack-loss universes must replay identically",
    );
    assert!(
        a.acks_lost > 0,
        "acknowledgements should actually be lost (acks_lost={}); the adapter realm's routine \
         writes are Optimize's CSR persist since ADR 0067 removed the sidecars and the reaper \
         moved to the Lance realm, so every one of them loses its ack here",
        a.acks_lost
    );
    assert!(a.verified > 0);
}

// The ack-loss client-retry pin (`dst_ack_loss_client_retry` and its seed
// search) retired with ADR 0067's last sidecar writer: the standard
// workload's only adapter-realm write whose lost acknowledgement failed an
// op was the recovery sidecar, so no fault seed can exercise a client
// retry any more (the search enumerated 80 schedules with zero retries).
// The lost-acknowledgement contract of the manifest CAS itself is owned by
// the failpoint suite (`GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT` cells per
// writer); the Lance-realm ack-loss verb below brings the shape back under
// seeded schedules.

/// LANCE-REALM ACK-LOSS: the follow-up the retirement note above names.
/// Write-class calls of Lance's own table IO — data files, txn files, and
/// the `__manifest` dataset's commit puts, the graph-publication door
/// itself — have their acknowledgement lost AFTER the store applied them.
/// Under ADR 0067 nothing becomes graph-visible before the manifest
/// commit, a failed attempt is presumed aborted, and a promotion replay is
/// refused over its own twin, so every schedule must land in a state the
/// arbitration accepts ("reconcile arbitrates which picture holds"): an
/// op whose publication landed durably arbitrates Applied, one that died
/// staging arbitrates NotApplied, and a client retry runs against its own
/// durable-but-denied commits and must converge. Green oracles here ARE
/// the presumed-abort verdict under seeded weather. Replay identity is
/// deliberately not asserted (the lance-realm replay-envelope note above).
#[test]
#[serial]
fn dst_lance_realm_ack_loss_bites_and_oracles_hold() {
    let sc = Scenario {
        seed: 89,
        ops: 30,
        faults: Some(omnigraph_dst::harness::FaultPlan {
            seed: 8900,
            lance_realm: true,
            ack_loss_pct: 18,
            client_retry: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    let r = run_universe("shared-memory://dst-lance-ackloss", &sc);
    println!(
        "dst lance ack-loss: {} lance acks lost, {} adapter acks lost, {} client retries, {} legal rejections, {} checks",
        r.lance_acks_lost, r.acks_lost, r.client_retries, r.legal_rejections, r.verified
    );
    assert!(
        r.lance_acks_lost > 0,
        "lance-realm acknowledgements should actually be lost (lance_acks_lost={})",
        r.lance_acks_lost
    );
    // The client-retry path must actually be exercised, not merely enabled: a
    // lost ack of a staging (data/txn) write fails its op and the harness
    // replays it against its own durable success, which must converge. (Lost
    // acks of the `__manifest` commit itself instead read back as success in
    // the engine and never reach a retry — the publisher's ambiguity arm.)
    assert!(
        r.client_retries > 0,
        "the client-retry path should actually fire (client_retries={})",
        r.client_retries
    );
    assert!(r.verified > 0);
}

/// One live handle handles seeded effect failures without reopening.
/// Counted failures and later model-changing writes must both occur;
/// the full oracle stack and strict replay stay enabled.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_fault_storm_on_one_live_handle_keeps_writing() {
    let _scenario = omnigraph::seams::FailScenario::setup();
    let sc = Scenario {
        seed: 103,
        ops: 30,
        keep_handle: true,
        faults: Some(omnigraph_dst::harness::FaultPlan {
            seed: 10300,
            error_pct: 12,
            engine_effect_error_pct: 35,
            read_error_pct: 6,
            latency_pct: 10,
            max_latency_ms: 3,
            ack_loss_pct: 12,
            client_retry: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-live-handle-a", &sc);
    let b = run_universe("shared-memory://dst-live-handle-b", &sc);
    println!(
        "dst live handle: {} reopens, {} legal rejections, {} engine effects, {} later writes, {} acks lost, {} client retries, {} checks",
        a.reopens,
        a.legal_rejections,
        a.engine_effects_injected,
        a.writes_after_engine_effect,
        a.acks_lost,
        a.client_retries,
        a.verified
    );
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "live-handle universes must replay identically",
    );
    assert_eq!(
        a.reopens, 0,
        "the whole storm must run on one never-reopened handle"
    );
    assert!(
        a.engine_effects_injected > 0 && a.legal_rejections >= a.engine_effects_injected,
        "the storm must deliver counted failures on the live handle: {a:?}"
    );
    assert!(
        a.writes_after_engine_effect > 0,
        "the same handle must publish model-changing data after a delivered fault: {a:?}"
    );
    assert!(a.verified > 0);
}

/// Additive schema applies interleave the seeded workload and publish their
/// contract atomically. Branchy schedules require the mono-branch refusal;
/// the full oracle stack and strict replay check accepted applies.
#[test]
#[serial]
fn dst_schema_ops_randomized_oracles_hold_and_replay() {
    let sc = Scenario {
        seed: 7,
        ops: 30,
        schema_ops: true,
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-schema-ops-a", &sc);
    let b = run_universe("shared-memory://dst-schema-ops-b", &sc);
    println!(
        "dst schema ops: {} applies sampled, {} legal rejections, {} checks",
        a.schema_applies, a.legal_rejections, a.verified
    );
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "schema-op universes must replay identically",
    );
    assert!(
        a.schema_applies > 0,
        "the schema face should actually emit (schema_applies={})",
        a.schema_applies
    );
    assert!(a.verified > 0);
}

/// Writer claims interleave the wide, schema-applying workload on one
/// process: every claim answers 1 and every later publish on a claimed
/// branch passes the fence check, under the full oracle stack and replay.
#[test]
#[serial]
fn dst_writer_claims_randomized_oracles_hold_and_replay() {
    let sc = Scenario {
        seed: 6,
        ops: 60,
        wide: true,
        schema_ops: true,
        writer_claims: true,
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-writer-claims-a", &sc);
    let b = run_universe("shared-memory://dst-writer-claims-b", &sc);
    println!(
        "dst writer claims: {} claims, {} writes on a claimed branch, {} legal rejections, {} checks",
        a.writer_claims, a.writes_on_claimed, a.legal_rejections, a.verified
    );
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "writer-claim universes must replay identically",
    );
    assert!(
        a.writer_claims > 0 && a.writes_on_claimed > 0,
        "the claim face should emit and a later write should land on a claimed branch \
         (writer_claims={}, writes_on_claimed={})",
        a.writer_claims,
        a.writes_on_claimed
    );
    assert!(a.verified > 0);
}

/// SCHEMA-APPLY CRASH WINDOWS under the randomized workload: a failure at the
/// effect gate or detached table commit, judged by reconcile,
/// recovery reopen and the full oracle stack (bite-and-replay).
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_schema_apply_crash_windows_bite_and_replay() {
    let _s = omnigraph::seams::FailScenario::setup();
    let cells: [(&str, u64, usize, bool); 2] = [
        ("schema_apply.post_table_commit", 7, 30, true),
        ("schema_apply.post_lock_pre_effect", 7, 30, true),
    ];
    for (window, seed, ops, dies) in cells {
        // Crossing proof first: same seed, record-only callback on the seam
        // (`probe_only` swaps the injection for observation — same-seam
        // probe_window + crash_on_match would double-install the seam).
        let probe = Scenario {
            seed,
            ops,
            schema_ops: true,
            crash_on_match: Some((window, 0)),
            probe_only: true,
            ..Default::default()
        };
        let probed = run_universe(
            &format!("shared-memory://dst-schema-probe-{window}"),
            &probe,
        );
        assert!(
            probed.crossed,
            "schema cell {window}: the seam must actually be walked"
        );
        let sc = Scenario {
            seed,
            ops,
            schema_ops: true,
            crash_on_match: Some((window, 0)),
            ..Default::default()
        };
        let first = run_universe(&format!("shared-memory://dst-schema-crash-{window}-a"), &sc);
        assert_eq!(
            first.crashes > 0,
            dies,
            "schema cell {window}: dying vs absorbing shape (crashes={})",
            first.crashes
        );
        let second = run_universe(&format!("shared-memory://dst-schema-crash-{window}-b"), &sc);
        omnigraph_dst::harness::assert_strict_replay(&first, &second, "schema cell: strict replay");
    }
}

/// Persisted adapter lies during schema-changing workloads reach optimize's
/// binary graph-index artifact. Loss or misdirection must be delivered;
/// text-only corruption does not cover this artifact.
#[test]
#[serial]
fn dst_schema_weather_persisted_lies_detected_or_harmless() {
    let sc = Scenario {
        seed: 101,
        ops: 30,
        schema_ops: true,
        faults: Some(omnigraph_dst::harness::FaultPlan {
            seed: 10100,
            corrupt_write_pct: 10,
            lose_write_pct: 8,
            misdirect_write_pct: 8,
            ..Default::default()
        }),
        ..Default::default()
    };
    let a =
        omnigraph_dst::harness::run_universe_caught("shared-memory://dst-schema-weather-a", &sc);
    let b =
        omnigraph_dst::harness::run_universe_caught("shared-memory://dst-schema-weather-b", &sc);
    match (a, b) {
        (Err(a), Err(b)) => {
            let ma = omnigraph_dst::harness::panic_message(a.as_ref());
            let mb = omnigraph_dst::harness::panic_message(b.as_ref());
            for message in [&ma, &mb] {
                // Require the engine's exact control-plane refusal string. A
                // looser `contains("schema")` would also pass on a genuine
                // DET_LEGAL_CLAIM oracle violation (whose text names "schema
                // apply"), masking a real red as the intended refusal arm.
                assert!(
                    message.contains("does not match the recorded schema state"),
                    "the death must be the engine's typed control-plane refusal, \
                     not an oracle violation, got: {message}"
                );
            }
            assert_eq!(ma, mb, "the refusal arm must be deterministic");
            println!(
                "dst schema weather: refusal arm — {}",
                ma.lines().next().unwrap_or("")
            );
        }
        (Ok(a), Ok(b)) => {
            println!(
                "dst schema weather: harmless arm — {} applies, {} corrupted, {} lost, {} misdirected",
                a.schema_applies, a.writes_corrupted, a.writes_lost, a.writes_misdirected
            );
            omnigraph_dst::harness::assert_strict_replay(
                &a,
                &b,
                "schema-weather universes must replay identically",
            );
            assert!(
                a.writes_corrupted + a.writes_lost + a.writes_misdirected > 0,
                "the persisted-tier write verbs should actually bite again \
                 (corrupted={} lost={} misdirected={})",
                a.writes_corrupted,
                a.writes_lost,
                a.writes_misdirected
            );
        }
        _ => panic!("the two same-seed universes took different arms — nondeterministic outcome"),
    }
}

/// CRASH-STATE ENUMERATION (sampled; ALICE-style crash-state
/// enumeration, mechanism: kill-at-kth-write). Failpoints test the
/// hand-marked windows; the COMPLETE set of crash states is one per durable
/// write (memory dies with the process — only storage-write boundaries
/// matter). A count-only probe (`die_at_write = usize::MAX`) learns the
/// workload's total durable-write count W across BOTH realms (one counter,
/// the interposition); then each sampled k manufactures crash
/// state #k — "writes 1..k-1 landed, #k and everything after lost" — and
/// recovery plus the full oracle stack judge it. Full k = 1..=W is the
/// `dst_crash_state_enumeration_full` instrument.
#[test]
#[serial]
fn dst_crash_state_enumeration_sampled() {
    // Seed 11, not 77: seed 77's first ops are all maintenance (empty
    // model deltas — the two crash hypotheses coincide); seed 11 leads
    // with a real mutation whose recovery sidecar is durable inside the
    // sampled head, so atomicity AND the recovery obligation are
    // non-vacuously exercised.
    let base = Scenario {
        seed: 11,
        ops: 3,
        ..Default::default()
    };
    let probe = run_universe(
        "shared-memory://dst-kill-probe",
        &Scenario {
            die_at_write: Some(usize::MAX),
            ..base.clone()
        },
    );
    let w = probe.writes_observed;
    assert!(w > 0, "probe must observe workload writes");
    assert!(!probe.crash_state_hit, "count-only probe must never die");

    // Sample: the full head (early writes are the manifest/commit spine),
    // then a stride through the tail. Deterministic in W alone.
    let mut ks: Vec<usize> = (1..=w.min(10)).collect();
    let stride = (w / 8).max(1);
    let mut k = 10 + stride;
    while k <= w {
        ks.push(k);
        k += stride;
    }
    for k in &ks {
        let sc = Scenario {
            die_at_write: Some(*k),
            ..base.clone()
        };
        let r = run_universe(&format!("shared-memory://dst-kill-{k}"), &sc);
        assert!(
            r.crash_state_hit,
            "k={k} <= W={w}: the crash state must be manufactured"
        );
    }
    println!(
        "dst crash-state enumeration (sampled): W={w}, {} crash states judged",
        ks.len()
    );

    // Replay identity for a mid-enumeration death.
    let sc = Scenario {
        die_at_write: Some(w.min(7)),
        ..base
    };
    let a = run_universe("shared-memory://dst-kill-replay-a", &sc);
    let b = run_universe("shared-memory://dst-kill-replay-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "crash-state universes must replay identically",
    );
}

/// WRITE CENSUS honesty proof (an oracle must demonstrably go
/// red under seeded blindness): a write planted DIRECTLY on the store —
/// around every wrapper, recorded by nothing — must surface in the
/// bottom-count listing as a key the census never saw. This proves the
/// from-below channel actually sees bypass writes; without it the
/// zero-unrecorded green is trust, not evidence.
#[test]
#[serial]
fn dst_write_census_bottom_listing_sees_bypass_write() {
    let adapter = std::sync::Arc::new(omnigraph::storage::ObjectStorageAdapter::in_memory());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    rt.block_on(async {
        omnigraph_dst::write_census::arm();
        // The seeded blindness: a direct store write, no wrapper in the path.
        omnigraph::storage::StorageAdapter::write_text(
            adapter.as_ref(),
            "shared-memory://dst-census-blind/planted.json",
            "{}",
        )
        .await
        .expect("plant bypass write");
        let keys = adapter.dst_list_all_keys().await.expect("bottom listing");
        let recorded = omnigraph_dst::write_census::harvest().expect("census armed");
        let recorded_set: std::collections::BTreeSet<String> = recorded
            .iter()
            .map(|c| omnigraph_dst::write_census::normalize_adapter_uri(&c.uri))
            .collect();
        let orphans: Vec<&String> = keys
            .iter()
            .filter(|k| !recorded_set.contains(k.as_str()))
            .collect();
        assert_eq!(
            orphans.len(),
            1,
            "the bottom listing must expose exactly the planted bypass write; got {orphans:?}"
        );
        assert!(
            orphans[0].ends_with("planted.json"),
            "the orphan must be the planted key, got {orphans:?}"
        );
    });
}

/// Permanent canary for the recovery-obligation oracle's observation
/// channel: `recovery_residue` must SEE a planted file under
/// `__recovery/` — an engine-side rename of the sidecar directory would
/// otherwise turn the oracle into a silent list-of-nothing forever.
#[test]
#[serial]
fn dst_residue_channel_sees_planted_file() {
    let storage: std::sync::Arc<dyn omnigraph::storage::StorageAdapter> =
        std::sync::Arc::new(omnigraph::storage::ObjectStorageAdapter::in_memory());
    let root = "shared-memory://dst-residue-channel";
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    rt.block_on(async {
        assert!(
            omnigraph_dst::harness::recovery_residue(&storage, root)
                .await
                .is_empty(),
            "clean root must read empty"
        );
        storage
            .write_text(&format!("{root}/__recovery/planted.json"), "{}")
            .await
            .expect("plant sidecar-shaped file");
        let seen = omnigraph_dst::harness::recovery_residue(&storage, root).await;
        assert_eq!(
            seen.len(),
            1,
            "the residue channel must see the planted file (dir moved or list broken?)"
        );
    });
}

/// INSTRUMENT — the FULL crash-state enumeration: every k in
/// 1..=W over the standard 30-op workload. Zero violations =
/// verified-complete for this workload path (every gap it executes,
/// marked or not). Run explicitly:
///   cargo test -p omnigraph-dst dst_crash_state_enumeration_full -- --ignored --nocapture
#[test]
#[serial]
#[ignore = "instrument: full ALICE-style crash-state enumeration (W universes, minutes)"]
fn dst_crash_state_enumeration_full() {
    let base = Scenario {
        seed: 11,
        ops: 30,
        ..Default::default()
    };
    let probe = run_universe(
        "shared-memory://dst-kill-full-probe",
        &Scenario {
            die_at_write: Some(usize::MAX),
            ..base.clone()
        },
    );
    let w = probe.writes_observed;
    println!("dst crash-state enumeration: W={w}");
    for k in 1..=w {
        let sc = Scenario {
            die_at_write: Some(k),
            ..base.clone()
        };
        let r = run_universe(&format!("shared-memory://dst-kill-full-{k}"), &sc);
        assert!(
            r.crash_state_hit,
            "k={k} <= W={w}: the crash state must be manufactured"
        );
    }
    println!("dst crash-state enumeration: all {w} crash states judged, zero violations");
}

/// MAINTENANCE-OBLIGATION ORACLES, the active pin. Crash each maintenance
/// op kind at a ledger-proven window (the hunt's own hit cells), and
/// require: the obligation pass RAN (`maintenance_reruns` >= 1 is the bite
/// evidence) and the universe replays strictly.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_maintenance_obligations_bite_and_replay() {
    let _s = omnigraph::seams::FailScenario::setup();
    let cells: [(&str, u64, usize); 3] = [
        ("optimize.before_compact", 7, 24),
        ("cleanup.pre_gates", 7, 24),
        ("ensure_indices.post_table_effect", 9, 24),
    ];
    for (window, seed, ops) in cells {
        let sc = Scenario {
            seed,
            ops,
            crash_on_match: Some((window, 0)),
            ..Default::default()
        };
        let first = run_universe(&format!("shared-memory://dst-s20-{window}-a"), &sc);
        assert!(
            first.crashes > 0,
            "s20 cell {window}: the scheduled maintenance death must fire"
        );
        assert!(
            first.maintenance_reruns >= 1,
            "s20 cell {window}: the obligation pass must actually run (bite)"
        );
        let second = run_universe(&format!("shared-memory://dst-s20-{window}-b"), &sc);
        omnigraph_dst::harness::assert_strict_replay(
            &first,
            &second,
            "s20 cell {window}: strict replay",
        );
    }
    for keep_handle in [false, true] {
        let report = run_universe(
            &format!("shared-memory://dst-s20-returned-cleanup-{keep_handle}"),
            &returned_cleanup_error_scenario(keep_handle),
        );
        assert_eq!(report.crashes, 0, "this route returns an ordinary error");
        assert!(!report.crash_state_hit);
        assert!(
            report.lance_realm_injected > 0,
            "storage faults must be delivered"
        );
        assert_eq!(
            report.maintenance_reruns, 1,
            "the one failed Cleanup must receive its clean convergence pass"
        );
        assert!(
            report
                .reconcile_verdicts
                .iter()
                .any(|(context, _, _)| context.starts_with("fault@op"))
        );
        assert_eq!(report.reopens == 0, keep_handle);
    }
}

/// DEAD-STAGING MANIFEST WINDOW, the active pin. The census recipe, fleet
/// arm and ordinary hunt all need a real setup crash before they can reach
/// the dead staging. A deferred cleanup is a target hit, and its obligation
/// rerun must leave no dead staging. Every selected universe replays strictly.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_dead_staging_sweep_window_is_reached_and_retried() {
    let _s = omnigraph::seams::FailScenario::setup();
    let window = omnigraph::seams::catalog::CLEANUP_SWEEP_PRE_DEAD_MANIFEST_DELETE.name();
    let census = Scenario {
        seed: 40_052,
        ops: 30,
        setup_crash: omnigraph_dst::harness::setup_crash_for(window),
        probe_window: Some(window),
        reach_target: Some(window),
        ..Default::default()
    };
    let hunt_probe = Scenario {
        probe_only: true,
        ..hunt_window_scenario(9, window, 0)
    };
    for (label, probe) in [("census", census), ("hunt", hunt_probe)] {
        let a = run_universe(&format!("shared-memory://dst-dead-{label}-probe-a"), &probe);
        assert!(a.crossed, "{label}'s cleanup must cross {window}");
        assert_eq!(a.crashes, 1, "{label}: only the setup crash dies");
        let b = run_universe(&format!("shared-memory://dst-dead-{label}-probe-b"), &probe);
        omnigraph_dst::harness::assert_strict_replay(&a, &b, &format!("{label} probe"));
    }

    for (label, stopped) in [
        ("fleet", fleet_window_scenario(40_052, window)),
        ("hunt", hunt_window_scenario(9, window, 0)),
    ] {
        let a = run_universe(
            &format!("shared-memory://dst-dead-{label}-stop-a"),
            &stopped,
        );
        assert!(
            a.reconcile_verdicts.iter().any(|(tag, verdict, channel)| {
                tag.starts_with(&format!("deferred:{window}@"))
                    && verdict == "Deferred"
                    && channel == "cleanup"
            }),
            "{label}: stopped cleanup leaves the table owed: {:?}",
            a.reconcile_verdicts
        );
        assert_eq!(a.crashes, 1, "{label}: only the setup dies");
        assert_eq!(
            a.maintenance_reruns, 2,
            "{label}: setup and deferred cleanup each get an obligation pass"
        );
        println!("dead-staging {label} verdicts: {:?}", a.reconcile_verdicts);
        let b = run_universe(
            &format!("shared-memory://dst-dead-{label}-stop-b"),
            &stopped,
        );
        omnigraph_dst::harness::assert_strict_replay(&a, &b, &format!("{label} stop"));
    }
}

/// Matching an op family does not prove its setup seam ran. These three
/// milestones perform two effectful mutations, then cleanup; neither mutation
/// crosses the no-effect seam, so the dependent cleanup must stay unarmed.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_setup_crash_waits_for_a_crossed_window() {
    let _s = omnigraph::seams::FailScenario::setup();
    let target = "cleanup.pre_gates";
    let sc = Scenario {
        seed: 7,
        ops: 3,
        setup_crash: Some(("mutation.post_no_effect_pre_gate", 0)),
        crash_on_match: Some((target, 0)),
        reach_target: Some(target),
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-setup-miss-a", &sc);
    assert_eq!(
        a.crashes, 0,
        "an uncrossed setup must not arm the target: {:?}",
        a.reconcile_verdicts
    );
    assert!(!window_hit(&a, target));
    let b = run_universe("shared-memory://dst-setup-miss-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(&a, &b, "uncrossed setup");
}

/// A recorded setup crash arms its target, so the setup window must be one
/// that is crossed only once the aftermath exists. In hunt cell seed 5 the
/// first EnsureIndices has nothing to build: it still crosses the index
/// build's pre-manifest window, but not `ensure_indices.post_table_effect`,
/// the setup `setup_crash_for` names, so no setup is recorded and the
/// dead-staging target stays unarmed. An index build also rebuilds an index
/// whose coverage lags, so a cell whose rows reach an indexed table before
/// that EnsureIndices has work and is no witness.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_setup_crash_needs_its_aftermath() {
    let _s = omnigraph::seams::FailScenario::setup();
    let window = omnigraph::seams::catalog::CLEANUP_SWEEP_PRE_DEAD_MANIFEST_DELETE.name();
    let pre_manifest = Scenario {
        setup_crash: Some((
            omnigraph::seams::catalog::ENSURE_INDICES_POST_PHASE_B_PRE_MANIFEST_COMMIT.name(),
            0,
        )),
        ..hunt_window_scenario(5, window, 0)
    };
    let a = run_universe(
        "shared-memory://dst-setup-aftermath-pre-manifest",
        &pre_manifest,
    );
    assert_eq!(
        (a.crashes, window_hit(&a, window)),
        (1, false),
        "the cell's index build has nothing to build yet crosses the pre-manifest \
         window, so a setup there arms the target with no staging: {:?}",
        a.reconcile_verdicts
    );

    let named = hunt_window_scenario(5, window, 0);
    let a = run_universe("shared-memory://dst-setup-aftermath-a", &named);
    assert_eq!(
        a.crashes, 0,
        "an index build with nothing to build must not record the setup: {:?}",
        a.reconcile_verdicts
    );
    assert!(!window_hit(&a, window));
    let b = run_universe("shared-memory://dst-setup-aftermath-b", &named);
    omnigraph_dst::harness::assert_strict_replay(&a, &b, "setup without its aftermath");
}

#[cfg(feature = "failpoints")]
fn returned_cleanup_error_scenario(keep_handle: bool) -> Scenario {
    Scenario {
        seed: 7,
        ops: 3,
        reach_target: Some("cleanup.pre_gates"),
        keep_handle,
        faults: Some(omnigraph_dst::harness::FaultPlan {
            read_error_pct: 100,
            lance_realm: true,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// SENSITIVITY PROOF (a green oracle is worthless until
/// it has been proven able to fail). `fail_maintenance_rerun` arms a REAL
/// engine failpoint around the obligation rerun; the universe must go red
/// NAMING the obligation. Canary-validates the convergence channel.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_sensitivity_maintenance_rerun_failure_is_red() {
    let _s = omnigraph::seams::FailScenario::setup();
    let mut cases = ["optimize.before_compact", "cleanup.pre_gates"]
        .into_iter()
        .map(|window| {
            (
                window.to_string(),
                Scenario {
                    seed: 7,
                    ops: 24,
                    crash_on_match: Some((window, 0)),
                    ..Default::default()
                },
            )
        })
        .collect::<Vec<_>>();
    cases.extend([false, true].into_iter().map(|keep_handle| {
        (
            format!("returned-cleanup-{keep_handle}"),
            returned_cleanup_error_scenario(keep_handle),
        )
    }));
    // A cleanup the window left owing a table is judged like a crashed one.
    cases.push((
        "deferred-cleanup".to_string(),
        Scenario {
            seed: 7,
            ops: 24,
            crash_on_match: Some(("cleanup.sweep_pre_manifest_delete", 0)),
            reach_target: Some("cleanup.sweep_pre_manifest_delete"),
            ..Default::default()
        },
    ));
    for (case, mut sc) in cases {
        sc.fail_maintenance_rerun = true;
        let result = omnigraph_dst::harness::run_universe_caught(
            &format!("shared-memory://dst-s20-red-{case}"),
            &sc,
        );
        let Err(panic) = result else {
            panic!("s20 sensitivity [{case}]: a failing rerun MUST redden the universe");
        };
        let msg = omnigraph_dst::harness::panic_message(panic.as_ref());
        assert!(
            msg.contains("MAINTENANCE OBLIGATION"),
            "s20 sensitivity: the red must name the obligation, got: {msg}"
        );
        let violation = panic
            .downcast_ref::<omnigraph_dst::detectors::Violation>()
            .expect("s20 sensitivity: the red must be a detector-tagged Violation");
        assert_eq!(
            violation.detector,
            omnigraph_dst::harness::DET_MAINTENANCE,
            "s20 sensitivity: wrong detector tag"
        );
        assert!(
            msg.contains("detector=Store(Query)/MaintenanceObligations"),
            "s20 sensitivity: the rendered row must carry the detector field, got: {msg}"
        );
        if case == "deferred-cleanup" {
            assert!(
                msg.contains("deferred:cleanup.sweep_pre_manifest_delete@op"),
                "s20 sensitivity: the red must come from the owed table's pass, got: {msg}"
            );
        }
    }
}

/// The predict-triage instrument: the census left 3 windows whose
/// milestone-constructed merges made `predict_merge` say REJECT while the
/// engine ACCEPTED. Rerun exactly those census cells with the prediction
/// reason log on (`DST_PREDICT_LOG`), so every disagreement names its
/// rejecting rule (both-changed-differently / H-B referential; the H-A
/// born-on-both rule is retired, ADR 0044) and its evidence — engine bug
/// XOR wrong model belief, and the reason decides which.
#[test]
#[serial]
#[ignore = "instrument: law-8 predict_merge disagreement triage — run explicitly"]
fn dst_predict_triage() {
    let _s = omnigraph::seams::FailScenario::setup();
    let windows = [
        "branch_merge.adopt_after_append_pre_upsert",
        "branch_merge.adopt_after_upsert_pre_delete",
        "branch_merge.between_delete_chunks",
    ];
    omnigraph_dst::harness::debug_knobs::PREDICT_LOG
        .store(true, std::sync::atomic::Ordering::Relaxed);
    for window in windows {
        let idx = catalog::CRASH_WINDOWS
            .iter()
            .position(|w| *w == window)
            .expect("triage window in catalog");
        for base in [40_000u64, 50_000, 60_000] {
            let sc = Scenario {
                seed: base + catalog::census_seed_offset(idx),
                ops: 30,
                probe_window: Some(window),
                reach_target: Some(window),
                wide: omnigraph_dst::harness::window_needs_wide(window),
                schema_ops: omnigraph_dst::harness::window_needs_schema_ops(window),
                ..Default::default()
            };
            let root = format!("shared-memory://dst-law8-{idx}-{base}");
            match omnigraph_dst::harness::run_universe_caught(&root, &sc) {
                Ok(r) => println!(
                    "dst predict-triage [{window} seed={}]: GREEN (crossed={})",
                    sc.seed, r.crossed
                ),
                Err(p) => {
                    let msg = omnigraph_dst::harness::panic_message(p.as_ref());
                    println!("dst predict-triage [{window} seed={}]: RED: {msg}", sc.seed);
                }
            }
        }
    }
    omnigraph_dst::harness::debug_knobs::PREDICT_LOG
        .store(false, std::sync::atomic::Ordering::Relaxed);
}

/// MILESTONE RE-MERGE pin (nightly 2026-09-01, seed 218120): the milestone
/// driver's `MergeBranch` step gated only on branch EXISTENCE, bypassing the
/// merge-and-close invariant (`BranchSlot::merged`) the sampler honors. In
/// this universe the sampler emits its own merge of the milestone branch
/// first (the window arm matches it, but the adopt path never crosses the
/// failpoint site — the merge applies cleanly, zero crashes, `merged` set);
/// the still-pending milestone step then emitted a SECOND merge of the
/// merged branch — the shape the model declares unpredictable — and
/// `predict_merge` mispredicted conflict on the rows the first merge
/// adopted, while the engine correctly accepts the no-op re-merge. Harness
/// false alarm, no engine defect. The driver now skips the step as
/// satisfied; this pins the exact nightly universe green, replay-stable.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_milestone_never_remerges_merged_branch() {
    let _scenario = omnigraph::seams::FailScenario::setup();
    let window = "branch_merge.adopt_between_insert_chunks";
    let sc = Scenario {
        seed: 218120,
        ops: 30,
        crash_on_match: Some((window, 0)),
        reach_target: Some(window),
        wide: omnigraph_dst::harness::window_needs_wide(window),
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-milestone-remerge-a", &sc);
    // Sanity only: the milestone branch's rows are on main. The pin's real
    // teeth is the MergePrediction detector — with the guard reverted this
    // universe dies at op 9 (red control, task 0094).
    assert!(
        a.end_state.iter().any(|(name, _, _)| name == "ms1"),
        "milestone-remerge pin: the milestone branch's merge must reach main"
    );
    // Pin the claimed shape: the window arm matches the first merge but the
    // failpoint site is never crossed — this universe has zero crashes.
    assert_eq!(
        a.crashes, 0,
        "milestone-remerge pin: the scheduled window must never be hit (merge applies cleanly)"
    );
    let b = run_universe("shared-memory://dst-milestone-remerge-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(&a, &b, "milestone-remerge pin: strict replay");
}

/// A fresh fork checks the durable release in the gap between its completion
/// and the first physical delete. Recovery keeps an independently rooted fork
/// point and still removes other versions in the same table.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_fork_in_the_release_to_delete_window_issue_1589() {
    use omnigraph::db::CleanupPolicyOptions;
    use omnigraph::error::OmniError;
    use omnigraph::seams::catalog::CLEANUP_POST_RELEASE_COMPLETION;

    let _scenario = omnigraph::seams::FailScenario::setup();
    struct ForkAfterRelease;
    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for ForkAfterRelease {
        type Output = u64;

        async fn run(&self, resources: &mut omnigraph_dst::memory::MemoryStorage, _: u64) -> u64 {
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            let retained = db.resolve_snapshot("main").await.unwrap();
            let retained_rows = person_rows(&db).await;
            db.branch_create("retaining-fork").await.unwrap();

            let insert = |name| mixed_params(&[("$name", name)], &[("$age", 32)]);
            mutate_main(&db, MUTATION_QUERIES, "insert_person", &insert("middle"))
                .await
                .unwrap();
            let released = db.resolve_snapshot("main").await.unwrap();
            let middle_rows = person_rows(&db).await;
            mutate_main(&db, MUTATION_QUERIES, "insert_person", &insert("head"))
                .await
                .unwrap();
            let live_rows = person_rows(&db).await;
            let policy = CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            };
            {
                let _interrupted = CLEANUP_POST_RELEASE_COMPLETION.fail_once_at(1);
                let err = db.cleanup_as(policy.clone(), None).await.unwrap_err();
                assert!(
                    err.to_string()
                        .contains(CLEANUP_POST_RELEASE_COMPLETION.name()),
                    "{err}"
                );
            }
            drop(db);
            let successor =
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap();
            // Read the released commit while every table pin still opens. A fork
            // must be refused even in this window or cleanup can delete its pins.
            assert_eq!(
                person_rows_target(&successor, released.clone().into()).await,
                middle_rows
            );
            let refusal = successor
                .branch_create_from(released.clone(), "late-fork")
                .await
                .unwrap_err()
                .into_completion_evidence()
                .0;
            assert!(
                matches!(&refusal, OmniError::SnapshotReleased { graph_commit_id }
                if graph_commit_id == released.as_str()),
                "{refusal:?}"
            );
            successor
                .branch_create_from(retained, "from-retained-base")
                .await
                .unwrap();

            let rows = successor.cleanup_as(policy, None).await.unwrap();
            assert!(rows.iter().all(|table| table.error.is_none()), "{rows:?}");
            let removed = rows
                .iter()
                .find(|table| table.type_key == "node:Person")
                .unwrap()
                .manifests_removed;
            assert!(removed > 0);
            assert_eq!(
                person_rows_on(&successor, "from-retained-base").await,
                retained_rows
            );
            assert_eq!(person_rows(&successor).await, live_rows);
            removed
        }
    }
    let replay = |name| {
        let environment = omnigraph_dst::memory::MemoryEnvironment::new(
            format!("shared-memory://dst-fork-after-release-{name}"),
            1589,
            omnigraph_dst::UniverseProcess::Shared,
        );
        let run = omnigraph_dst::run_universe(&environment, &ForkAfterRelease);
        run.cleanup.unwrap().unwrap();
        run.result.unwrap().unwrap()
    };
    assert_eq!(replay("a"), replay("b"));
}

/// Branch creation reads stay independent of unrelated retired history.
/// The provider meter observes native ref IO that dataset wrappers can miss.
#[test]
#[serial]
fn dst_branch_creation_reads_ignore_unrelated_retired_history() {
    let _s = omnigraph::seams::FailScenario::setup();
    struct BranchCreationCost {
        retired_count: usize,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for BranchCreationCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            db.branch_create("source").await.unwrap();
            for index in 0..self.retired_count {
                let name = format!("unrelated-retired/branch-{index}");
                db.branch_create(&name).await.unwrap();
                db.branch_delete(&name).await.unwrap();
            }

            omnigraph_dst::cost::set_label("CreateMain");
            db.branch_create("fresh").await.unwrap();
            omnigraph_dst::cost::set_label("CreateFromCold");
            db.branch_create_from("source", "from-source")
                .await
                .unwrap();
            omnigraph_dst::cost::set_label("CreateFromWarm");
            db.branch_create_from("source", "from-source-warm")
                .await
                .unwrap();
            omnigraph_dst::cost::set_label("_verify");
            assert_eq!(
                db.branch_list().await.unwrap(),
                vec!["main", "fresh", "from-source", "from-source-warm", "source"]
            );
        }
    }

    omnigraph_dst::lance_faults::install();
    let mut baseline_reads = None;
    for retired_count in [0, 16] {
        let environment = omnigraph_dst::memory::MemoryEnvironment::new(
            format!("shared-memory://dst-branch-create-retired-{retired_count}"),
            22_901,
            omnigraph_dst::UniverseProcess::Shared,
        );
        let ledger = omnigraph_dst::cost::arm();
        let run = omnigraph_dst::run_universe(&environment, &BranchCreationCost { retired_count });
        let table = ledger.render_calls();
        omnigraph_dst::cost::disarm();
        run.cleanup.unwrap().unwrap();
        run.result.unwrap().unwrap();
        let reads = table
            .lines()
            .filter_map(|line| {
                let fields = line.split_whitespace().collect::<Vec<_>>();
                (fields[1] == "l.get"
                    && ["CreateMain", "CreateFromCold", "CreateFromWarm"].contains(&fields[0]))
                .then(|| {
                    (
                        fields[0].to_string(),
                        fields[2]
                            .strip_prefix("calls=")
                            .unwrap()
                            .parse::<u64>()
                            .unwrap(),
                    )
                })
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            reads.len(),
            3,
            "every creation route must reach the physical meter: {table}"
        );
        assert!(reads.values().all(|count| *count > 0), "{table}");
        if let Some(baseline) = &baseline_reads {
            assert_eq!(
                &reads, baseline,
                "unrelated retired lifetimes must not add physical branch creation reads: {table}"
            );
        } else {
            baseline_reads = Some(reads);
        }
    }
}

/// Successful deletion must remove retired lifetimes from creation's physical reads.
/// Reopen and provider-level metering keep a warm cache from hiding history growth.
#[test]
#[serial]
fn dst_branch_recreation_reads_ignore_same_name_retired_history() {
    let _s = omnigraph::seams::FailScenario::setup();
    struct BranchRecreationCost {
        retired_count: usize,
        reopen: bool,
        from_source: bool,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage>
        for BranchRecreationCost
    {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            db.branch_create("source").await.unwrap();
            db.branch_create_from("source", "source-primer")
                .await
                .unwrap();
            db.branch_delete("source-primer").await.unwrap();
            for _ in 0..self.retired_count {
                if self.from_source {
                    db.branch_create_from("source", "recycled").await.unwrap();
                } else {
                    db.branch_create("recycled").await.unwrap();
                }
                db.branch_delete("recycled").await.unwrap();
            }

            let db = if self.reopen {
                omnigraph_dst::cost::set_label("_reopen");
                drop(db);
                session(
                    Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                        .await
                        .unwrap(),
                )
            } else {
                db
            };
            omnigraph_dst::cost::set_label("Create");
            if self.from_source {
                db.branch_create_from("source", "recycled").await.unwrap();
            } else {
                db.branch_create("recycled").await.unwrap();
            }
            omnigraph_dst::cost::set_label("_verify");
            assert_eq!(
                db.branch_list().await.unwrap(),
                vec!["main", "recycled", "source"]
            );
            assert_eq!(
                person_rows_on(&db, "recycled").await,
                person_rows_on(&db, "source").await
            );
        }
    }

    omnigraph_dst::lance_faults::install();
    let mut baselines = std::collections::BTreeMap::new();
    let mut regressions = Vec::new();
    for retired_count in [0, 1, 16] {
        for reopen in [false, true] {
            for from_source in [false, true] {
                let handle = if reopen { "reopened" } else { "warm" };
                let route = if from_source {
                    "branch_create_from"
                } else {
                    "branch_create"
                };
                let environment = omnigraph_dst::memory::MemoryEnvironment::new(
                    format!(
                        "shared-memory://dst-branch-recreate-{retired_count}-{reopen}-{from_source}"
                    ),
                    22_902,
                    omnigraph_dst::UniverseProcess::Shared,
                );
                let ledger = omnigraph_dst::cost::arm();
                let run = omnigraph_dst::run_universe(
                    &environment,
                    &BranchRecreationCost {
                        retired_count,
                        reopen,
                        from_source,
                    },
                );
                let table = ledger.render_calls();
                omnigraph_dst::cost::disarm();
                run.cleanup.unwrap().unwrap();
                run.result.unwrap().unwrap();
                let reads = table
                    .lines()
                    .filter_map(|line| {
                        let fields = line.split_whitespace().collect::<Vec<_>>();
                        (fields[0] == "Create" && matches!(fields[1], "l.get" | "l.list")).then(
                            || {
                                (
                                    fields[1].to_string(),
                                    fields[2]
                                        .strip_prefix("calls=")
                                        .unwrap()
                                        .parse::<u64>()
                                        .unwrap(),
                                )
                            },
                        )
                    })
                    .collect::<std::collections::BTreeMap<_, _>>();
                assert_eq!(
                    reads.len(),
                    2,
                    "creation must reach both physical read meters: {table}"
                );
                assert!(reads.values().all(|count| *count > 0), "{table}");
                if retired_count == 0 {
                    baselines.insert((reopen, from_source), reads);
                } else {
                    let baseline = &baselines[&(reopen, from_source)];
                    if &reads != baseline {
                        regressions.push(format!(
                            "retired={retired_count} handle={handle} route={route}: \
                             baseline={baseline:?}, observed={reads:?}"
                        ));
                    }
                }
            }
        }
    }
    assert_eq!(baselines.len(), 4);
    assert!(
        regressions.is_empty(),
        "same-name retirement history must not add physical branch creation reads:\n{}",
        regressions.join("\n")
    );
}

fn merge_history_cost_rows(replay: &str) -> String {
    struct MergeHistoryCost {
        target_commits: u64,
        merge_back: bool,
        label: &'static str,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for MergeHistoryCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_merge_setup");
            let settings = SessionSettings::default()
                .with("merge_lineage", "on")
                .unwrap();
            let db = Session::from_defaults(
                Arc::new(
                    Omnigraph::init_with_storage(
                        &resources.root,
                        TEST_SCHEMA,
                        resources.adapter.clone(),
                        InitOptions::default(),
                    )
                    .await
                    .unwrap(),
                ),
                settings,
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            db.branch_create("feature").await.unwrap();
            db.mutate(
                "feature",
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Alice")], &[("$age", 31)]),
            )
            .await
            .unwrap();
            for revision in 0..self.target_commits {
                db.mutate(
                    "main",
                    MUTATION_QUERIES,
                    "set_age",
                    &mixed_params(
                        &[("$name", "Bob")],
                        &[("$age", 26 + i64::try_from(revision % 2).unwrap())],
                    ),
                )
                .await
                .unwrap();
            }
            if self.merge_back {
                assert_eq!(
                    db.branch_merge("feature", "main").await.unwrap().outcome,
                    omnigraph::db::MergeOutcome::Merged
                );
                db.mutate(
                    "feature",
                    MUTATION_QUERIES,
                    "set_age",
                    &mixed_params(&[("$name", "Alice")], &[("$age", 32)]),
                )
                .await
                .unwrap();
            }
            let detached = db.detach();
            let db = detached.attach(Arc::new(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            ));
            let (source, target) = if self.merge_back {
                ("main", "feature")
            } else {
                ("feature", "main")
            };
            let probes = omnigraph::instrumentation::MergeWriteProbes::default();
            omnigraph_dst::cost::set_label(self.label);
            let outcome = omnigraph::instrumentation::with_merge_write_probes(
                probes.clone(),
                db.branch_merge(source, target),
            )
            .await;
            omnigraph_dst::cost::set_label("_merge_verify");
            assert_eq!(
                outcome.unwrap().outcome,
                omnigraph::db::MergeOutcome::Merged
            );
            assert_eq!(probes.completed_full_walk_classification_calls(), 0);
            assert_eq!(probes.completed_lineage_classification_calls(), 1);
            assert_eq!(person_rows_on(&db, target).await.len(), 4);
        }
    }

    let mut rows = String::new();
    for (target_commits, merge_back, label) in [
        (2, false, "MergeTargetHistory2"),
        (32, false, "MergeTargetHistory32"),
        (2, true, "MergeBackAfterThreeWay"),
    ] {
        rows.push_str(&labeled_cost_rows(
            format!("shared-memory://dst-merge-cost-{replay}-{label}"),
            &MergeHistoryCost {
                target_commits,
                merge_back,
                label,
            },
            label,
        ));
    }
    rows
}

/// Keep the same sparse delta and vary the extent of its one parent fragment.
fn commit_changes_cost_rows(replay: &str) -> String {
    use omnigraph::changes::{ChangeFeedScope, ChangeOpKind};

    struct CommitChangesCost {
        extent: usize,
        label: &'static str,
        continuation: &'static str,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for CommitChangesCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_changes_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    "node Person {\n    name: String @key\n    age: I32?\n}\n",
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            let person = |index: usize, age: u32| {
                format!(r#"{{"type":"Person","data":{{"name":"p{index:06}","age":{age}}}}}"#)
            };
            let rows: Vec<_> = (0..self.extent).map(|index| person(index, 0)).collect();
            db.load("main", &rows.join("\n"), LoadMode::Replace)
                .await
                .unwrap();
            let updates = [0, 128].map(|index| person(index, 1));
            let updated = db
                .load_with_receipt("main", &updates.join("\n"), LoadMode::Replace)
                .await
                .unwrap();
            let detached = db.detach();
            let db = detached.attach(Arc::new(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            ));
            let page = async |token: Option<String>| {
                db.commit_changes_page(
                    &updated.commit.graph_commit_id,
                    &ChangeFeedScope::default(),
                    token.as_deref(),
                    Some(1),
                    None,
                )
                .await
                .unwrap()
            };
            omnigraph_dst::cost::set_label(self.label);
            let first = page(None).await;
            omnigraph_dst::cost::set_label(self.continuation);
            let next = page(Some(first.next_page_token.unwrap())).await;
            omnigraph_dst::cost::set_label("_changes_verify");
            assert!(next.next_page_token.is_none());
            for (block, id) in [(first.block, "p000000"), (next.block, "p000128")] {
                assert_eq!(block.changes.len(), 1);
                assert_eq!(block.changes[0].id, id);
                assert_eq!(block.changes[0].op, ChangeOpKind::Update);
            }
        }
    }

    let mut rows = String::new();
    for (extent, label, continuation) in [
        (512, "CommitChangesPage512", "CommitChangesContinuation512"),
        (
            8_192,
            "CommitChangesPage8192",
            "CommitChangesContinuation8192",
        ),
    ] {
        rows.push_str(&labeled_cost_rows_of(
            format!("shared-memory://dst-changes-cost-{replay}-{label}"),
            &CommitChangesCost {
                extent,
                label,
                continuation,
            },
            &[label, continuation],
        ));
    }
    rows
}

/// The cost of a one-row update after `commits` one-row inserts, each on a
/// reopened handle, before and after `optimize`. Every insert lands as its
/// own fragment; the update's key filter reads every fragment until
/// compaction folds them (autoresearch branch-ops, 2026-11-02).
#[test]
#[ignore = "instrument: prints a one-row update's storage calls over per-commit fragments, before and after optimize"]
#[serial]
fn instrument_filtered_update_cost_over_per_commit_fragments() {
    struct FragmentedUpdate {
        commits: i64,
    }

    impl FragmentedUpdate {
        async fn reopen(db: Session, resources: &omnigraph_dst::memory::MemoryStorage) -> Session {
            let detached = db.detach();
            detached.attach(Arc::new(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            ))
        }

        async fn set_age(db: &Session, age: i64) {
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Alice")], &[("$age", age)]),
            )
            .await
            .unwrap();
        }
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for FragmentedUpdate {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            for commit in 0..self.commits {
                db.mutate(
                    "main",
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", &format!("h{commit:05}"))], &[("$age", commit)]),
                )
                .await
                .unwrap();
            }
            let db = Self::reopen(db, resources).await;
            omnigraph_dst::cost::set_label("UpdateColdBeforeOptimize");
            Self::set_age(&db, 40).await;
            omnigraph_dst::cost::set_label("UpdateWarmBeforeOptimize");
            Self::set_age(&db, 41).await;
            omnigraph_dst::cost::set_label("_optimize");
            db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
                .await
                .unwrap();
            let db = Self::reopen(db, resources).await;
            omnigraph_dst::cost::set_label("UpdateColdAfterOptimize");
            Self::set_age(&db, 42).await;
            omnigraph_dst::cost::set_label("UpdateWarmAfterOptimize");
            Self::set_age(&db, 43).await;
            omnigraph_dst::cost::set_label("_verify");
        }
    }

    for commits in [32, 256] {
        let rows = labeled_cost_rows_of(
            format!("shared-memory://dst-fragmented-update-{commits}"),
            &FragmentedUpdate { commits },
            &[
                "UpdateColdBeforeOptimize",
                "UpdateWarmBeforeOptimize",
                "UpdateColdAfterOptimize",
                "UpdateWarmAfterOptimize",
            ],
        );
        println!("commits={commits}\n{rows}");
    }
}

/// Issue #1264: one scalar `update` on a node type with a Blob and a vector,
/// measured on a reopened handle. Alone in its mutation it patches the
/// assigned column (`UpdatePatchBlob16K`, `UpdatePatchBlob128K`,
/// `UpdatePatchBlob1M`): it reads and writes no Blob or vector, so its calls
/// do not follow the Blob size within one Blob placement, and the 128 KiB and
/// 1 MiB rows, both in Lance 13's packed-sidecar range (64 KiB to 4 MiB), are
/// equal. A 16 KiB Blob is stored inline in the data file (64 KiB or less),
/// which changes how the patch's scan reads the other columns of that file.
/// Beside a second statement on the type it rewrites the whole row
/// (`UpdateRowsBlob1M`), reading the carried Blob. `UpdateRowsOverBudget`
/// pins the fallback: the estimate prefers rewriting a row that holds a wide
/// vector, which fits the write budget as matched, but its 8 KiB title
/// assignment takes it past the budget at staging, so the update reads the
/// Blob, then stages the patch.
///
/// The keyed writes beside them: an `insert` of a new key (`InsertNewKey`)
/// probes the key once in its strict preflight; an `upsert` of a new key
/// (`UpsertNewKey`) reads the stored row its key would keep values from,
/// finds none and stages as `replace` does; an `upsert` of an existing key
/// that omits the Blob (`UpsertKeepBlob1M`) reads that row's omitted columns,
/// the 1 MiB Blob's bytes included, and rewrites them; one that names the
/// Blob (`UpsertKeepScalars`) reads only the omitted scalar and vector
/// columns; and `replace` of an existing key (`ReplaceBlob1M`) reads no
/// stored row. The load door's modes beside them: an `insert` load of a new
/// key (`LoadInsertNewKey`), an `upsert` load of an existing key whose record
/// omits the Blob and the vector (`LoadUpsertKeepBlob1M`), which reads them
/// from the committed row and rewrites them, and a `replace` load of it
/// (`LoadReplaceBlob1M`), which reads no stored row.
///
/// A Blob read from a row in an assignment: an `update` copying one row's
/// 1 MiB Blob into another (`UpdateCopyBlob1M`) reads the source cell's
/// descriptor by its id, then its bytes, and rewrites the target row; a
/// `replace` copying all four rows' Blobs into four new keys
/// (`ReplaceCopy4Blob1M`) reads the four source cells in one batched read.
fn update_patch_cost_rows(replay: &str) -> String {
    const SCHEMA: &str = "node Doc {\n    slug: String @key\n    age: I32\n    score: I32?\n    content: Blob?\n    emb: Vector(8)?\n}\n";
    const WIDE_SCHEMA: &str = "node Doc {\n    slug: String @key\n    age: I32\n    title: String?\n    content: Blob?\n    emb: Vector(2048)?\n}\n";
    // `rewrite`'s second statement on `Doc` is an insert whose selection, over
    // another type, matches nothing: beside it the update writes whole rows.
    const MARKED_SCHEMA: &str = "node Doc {\n    slug: String @key\n    age: I32\n    score: I32?\n    content: Blob?\n    emb: Vector(8)?\n}\nnode Marker {\n    name: String @key\n}\n";
    const UPDATES: &str = r#"
query patch() {
    match { $x: Doc, $x.slug = "d1" }
    update $x set { score: 1 }
}
query rewrite() {
    match { $x: Doc, $x.slug = "d1" }
    update $x set { score: 2 }
    match { $m: Marker, $m.name = "nobody" }
    replace Doc { slug: "never", age: 0 }
}
query widen($title: String) {
    match { $x: Doc, $x.slug = "d1" }
    update $x set { title: $title }
}
query insert_new() {
    insert Doc { slug: "d9", age: 9 }
}
query upsert_new() {
    upsert Doc { slug: "d9", age: 9 }
}
query upsert_keep_blob() {
    upsert Doc { slug: "d1", age: 7 }
}
query upsert_keep_scalars() {
    upsert Doc { slug: "d1", age: 7, content: null }
}
query replace_existing() {
    replace Doc { slug: "d1", age: 7 }
}
query copy_one() {
    match { $s: Doc, $t: Doc, $s.slug = "d2" and $t.slug = "d1" }
    update $t set { content: $s.content }
}
query copy_all() {
    match { $s: Doc }
    replace Doc { slug: concat($s.slug, "-copy"), age: $s.age, content: $s.content }
}
"#;

    fn base64(bytes: &[u8]) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
        for chunk in bytes.chunks(3) {
            let word = (u32::from(chunk[0]) << 16)
                | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
                | u32::from(*chunk.get(2).unwrap_or(&0));
            for index in 0..4 {
                if index <= chunk.len() {
                    out.push(TABLE[((word >> (18 - 6 * index)) & 63) as usize] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    struct UpdateCost {
        schema: &'static str,
        dimensions: u32,
        blob_bytes: usize,
        query: &'static str,
        write_max_bytes: Option<u64>,
        label: &'static str,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for UpdateCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_update_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    self.schema,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            let rows = (0..4u8)
                .map(|row| {
                    let emb = (0..self.dimensions)
                        .map(|i| format!("{}.0", u32::from(row) * self.dimensions + i))
                        .collect::<Vec<_>>()
                        .join(",");
                    format!(
                        r#"{{"type":"Doc","data":{{"slug":"d{row}","age":{row},"content":"base64:{}","emb":[{emb}]}}}}"#,
                        base64(&vec![row + 1; self.blob_bytes])
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
            drop(db);
            let mut settings = SessionSettings::default();
            if let Some(bytes) = self.write_max_bytes {
                settings = settings
                    .with("write_max_bytes", &bytes.to_string())
                    .unwrap();
            }
            let db = Session::from_defaults(
                Arc::new(
                    Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                        .await
                        .unwrap(),
                ),
                settings,
            );
            let title = "w".repeat(8 * 1024);
            let params = if self.query == "widen" {
                mixed_params(&[("$title", &title)], &[])
            } else {
                omnigraph_compiler::ir::ParamMap::new()
            };
            omnigraph_dst::cost::set_label(self.label);
            let load = match self.query {
                "load_insert_new" => Some((
                    LoadMode::Insert,
                    r#"{"type":"Doc","data":{"slug":"d9","age":9}}"#,
                )),
                "load_upsert_keep_blob" => Some((
                    LoadMode::Upsert,
                    r#"{"type":"Doc","data":{"slug":"d1","age":7}}"#,
                )),
                "load_replace_existing" => Some((
                    LoadMode::Replace,
                    r#"{"type":"Doc","data":{"slug":"d1","age":7}}"#,
                )),
                _ => None,
            };
            if let Some((mode, record)) = load {
                let result = db.load_jsonl(record, mode).await;
                omnigraph_dst::cost::set_label("_update_verify");
                result.unwrap();
                return;
            }
            let result = db.mutate("main", UPDATES, self.query, &params).await;
            omnigraph_dst::cost::set_label("_update_verify");
            let affected = if self.query == "copy_all" { 4 } else { 1 };
            assert_eq!(result.unwrap().affected_nodes, affected);
        }
    }

    let mut rows = String::new();
    for (schema, dimensions, blob_bytes, query, write_max_bytes, label) in [
        (SCHEMA, 8, 16 * 1024, "patch", None, "UpdatePatchBlob16K"),
        (SCHEMA, 8, 128 * 1024, "patch", None, "UpdatePatchBlob128K"),
        (SCHEMA, 8, 1024 * 1024, "patch", None, "UpdatePatchBlob1M"),
        (
            MARKED_SCHEMA,
            8,
            1024 * 1024,
            "rewrite",
            None,
            "UpdateRowsBlob1M",
        ),
        (
            WIDE_SCHEMA,
            2048,
            1024,
            "widen",
            Some(12 * 1024),
            "UpdateRowsOverBudget",
        ),
        (SCHEMA, 8, 1024 * 1024, "insert_new", None, "InsertNewKey"),
        (SCHEMA, 8, 1024 * 1024, "upsert_new", None, "UpsertNewKey"),
        (
            SCHEMA,
            8,
            1024 * 1024,
            "upsert_keep_blob",
            None,
            "UpsertKeepBlob1M",
        ),
        (
            SCHEMA,
            8,
            1024 * 1024,
            "upsert_keep_scalars",
            None,
            "UpsertKeepScalars",
        ),
        (
            SCHEMA,
            8,
            1024 * 1024,
            "replace_existing",
            None,
            "ReplaceBlob1M",
        ),
        (
            SCHEMA,
            8,
            1024 * 1024,
            "load_insert_new",
            None,
            "LoadInsertNewKey",
        ),
        (
            SCHEMA,
            8,
            1024 * 1024,
            "load_upsert_keep_blob",
            None,
            "LoadUpsertKeepBlob1M",
        ),
        (
            SCHEMA,
            8,
            1024 * 1024,
            "load_replace_existing",
            None,
            "LoadReplaceBlob1M",
        ),
        (SCHEMA, 8, 1024 * 1024, "copy_one", None, "UpdateCopyBlob1M"),
        (
            SCHEMA,
            8,
            1024 * 1024,
            "copy_all",
            None,
            "ReplaceCopy4Blob1M",
        ),
    ] {
        rows.push_str(&labeled_cost_rows(
            format!("shared-memory://dst-update-cost-{replay}-{label}"),
            &UpdateCost {
                schema,
                dimensions,
                blob_bytes,
                query,
                write_max_bytes,
                label,
            },
            label,
        ));
    }
    rows
}

/// The storage side of `update_scan_holds_pending_and_matched_rows.gqt`.
/// At the row ceiling the last scan has a one-row batch allowance. One
/// more selected row must fail before the second update reads its target.
fn selected_update_cost_rows(replay: &str) -> String {
    struct SelectedUpdate;
    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for SelectedUpdate {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            const WRITE: &str = r#"
query assign_twice() {
    match { $i: Item, $i.n >= 0 }
    update $i set { n: 1 }
    update $i set { n: 2 }
}
"#;
            omnigraph_dst::cost::set_label("_selected_update_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    "node Item {\n    slug: String @key\n    n: I64\n}\n",
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            let rows = (0..4096)
                .map(|i| format!(r#"{{"type":"Item","data":{{"slug":"item-{i:04}","n":0}}}}"#))
                .collect::<Vec<_>>()
                .join("\n");
            db.load_jsonl(&rows, LoadMode::Insert).await.unwrap();
            let params = omnigraph_compiler::ir::ParamMap::new();
            omnigraph_dst::cost::set_label("SelectedUpdate4096");
            let result = db.mutate("main", WRITE, "assign_twice", &params).await;
            omnigraph_dst::cost::set_label("_selected_update_setup");
            assert_eq!(result.unwrap().affected_nodes, 8192);
            db.load_jsonl(
                r#"{"type":"Item","data":{"slug":"extra","n":0}}"#,
                LoadMode::Insert,
            )
            .await
            .unwrap();
            omnigraph_dst::cost::set_label("SelectedUpdate4097");
            let refused = db.mutate("main", WRITE, "assign_twice", &params).await;
            omnigraph_dst::cost::set_label("_selected_update_verify");
            assert!(
                matches!(
                    refused,
                    Err(omnigraph::error::OmniError::ResourceLimitExceeded {
                        ref resource, limit: 8192, actual: 8194,
                    }) if resource == "keyed entities for node:Item"
                ),
                "{refused:?}"
            );

            // contract: write:1. One selected row keeps its original value in
            // the first update. Only that row still needs the stored version.
            const PARTIAL: &str = r#"
query partial() {
    match { $i: Item, $i.n = 2 }
    update $i set { n: if($i.slug = "item-0000", 2, 3) }
    update $i set { n: 4 }
}
"#;
            omnigraph_dst::cost::set_label("SelectedUpdatePartial");
            let result = db.mutate("main", PARTIAL, "partial", &params).await;
            omnigraph_dst::cost::set_label("_selected_update_verify");
            assert_eq!(result.unwrap().affected_nodes, 8192);
        }
    }
    labeled_cost_rows_of(
        format!("shared-memory://dst-selected-update-{replay}"),
        &SelectedUpdate,
        &[
            "SelectedUpdate4096",
            "SelectedUpdate4097",
            "SelectedUpdatePartial",
        ],
    )
}

/// One-row keyed writes on an indexed table, measured on a reopened handle at
/// two table sizes: 2 and 16 fragments of 8 people, the id BTREE covering
/// all of them (one index page at both sizes, so a lookup reads the same
/// index bytes). Measure a strict insert, an update and whole replacements
/// of one present and one new id, then a sparse load and mutation of the
/// same id. Both sparse writes keep `age` while changing `note` and probe
/// the pinned image. Earlier writes leave uncovered fragments, so the two
/// sizes can take different read paths.
fn keyed_write_table_size_cost_rows(replay: &str) -> String {
    const SCHEMA: &str =
        "node Person {\n    slug: String @key\n    age: I32\n    note: String?\n}\n";
    const WRITES: &str = r#"
query insert_one() {
    insert Person { slug: "new-0", age: 1 }
}
query partial() {
    upsert Person { slug: "p0005", note: "updated" }
}
query update_one() {
    match { $x: Person, $x.slug = "p0003" }
    update $x set { age: 2 }
}
"#;
    const SIZES: [(u32, [&str; 6]); 2] = [
        (
            2,
            [
                "KeyedInsertFragments2",
                "KeyedUpdateFragments2",
                "ReplaceLoadPresentFragments2",
                "ReplaceLoadNewFragments2",
                "UpsertLoadFragments2",
                "UpsertStatementFragments2",
            ],
        ),
        (
            16,
            [
                "KeyedInsertFragments16",
                "KeyedUpdateFragments16",
                "ReplaceLoadPresentFragments16",
                "ReplaceLoadNewFragments16",
                "UpsertLoadFragments16",
                "UpsertStatementFragments16",
            ],
        ),
    ];

    struct KeyedWriteCost {
        fragments: u32,
        labels: [&'static str; 6],
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for KeyedWriteCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_keyed_write_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            for fragment in 0..self.fragments {
                let rows = (0..8)
                    .map(|row| {
                        let n = fragment * 8 + row;
                        format!(r#"{{"type":"Person","data":{{"slug":"p{n:04}","age":{n}}}}}"#)
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                db.load_jsonl(&rows, LoadMode::Insert).await.unwrap();
            }
            db.ensure_indices_as(None).await.unwrap();
            drop(db);
            let db = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            );
            let params = omnigraph_compiler::ir::ParamMap::new();
            omnigraph_dst::cost::set_label(self.labels[0]);
            let inserted = db.mutate("main", WRITES, "insert_one", &params).await;
            omnigraph_dst::cost::set_label("_keyed_write_verify");
            assert_eq!(inserted.unwrap().affected_nodes, 1);
            omnigraph_dst::cost::set_label(self.labels[1]);
            let updated = db.mutate("main", WRITES, "update_one", &params).await;
            omnigraph_dst::cost::set_label("_keyed_write_verify");
            assert_eq!(updated.unwrap().affected_nodes, 1);
            omnigraph_dst::cost::set_label(self.labels[2]);
            db.load_jsonl(
                r#"{"type":"Person","data":{"slug":"p0005","age":50}}"#,
                LoadMode::Replace,
            )
            .await
            .unwrap();
            omnigraph_dst::cost::set_label(self.labels[3]);
            db.load_jsonl(
                r#"{"type":"Person","data":{"slug":"new-1","age":51}}"#,
                LoadMode::Replace,
            )
            .await
            .unwrap();
            omnigraph_dst::cost::set_label(self.labels[4]);
            db.load_jsonl(
                r#"{"type":"Person","data":{"slug":"p0005","note":"load"}}"#,
                LoadMode::Upsert,
            )
            .await
            .unwrap();
            omnigraph_dst::cost::set_label(self.labels[5]);
            db.mutate("main", WRITES, "partial", &params).await.unwrap();
            omnigraph_dst::cost::set_label("_keyed_write_verify");
            assert_eq!(
                count_rows(&db, "node:Person").await,
                self.fragments as usize * 8 + 2
            );
        }
    }

    let mut rows = String::new();
    for (fragments, labels) in SIZES {
        rows.push_str(&labeled_cost_rows_of(
            format!("shared-memory://dst-keyed-write-cost-{replay}-{fragments}"),
            &KeyedWriteCost { fragments, labels },
            &labels,
        ));
    }
    rows
}

/// The scalar index kinds `@index` builds beside BTREE
/// (the GQ 3 RFC, section 4): one reconciliation that builds
/// an enum's and a `Bool`'s BITMAP, a list's LABEL_LIST, a plain `@index`
/// String's NGRAM and BTREE and the key's BTREE together, and no full-text
/// index, which only `@index(fulltext)` declares (`ScalarKindsBuild`), then on a
/// reopened handle one read probing each kind: an enum equality through the
/// BITMAP, a list membership through the LABEL_LIST and a `contains` through
/// the NGRAM, whose candidates Lance rechecks.
fn scalar_index_kind_cost_rows(replay: &str) -> String {
    const SCHEMA: &str = "node Item {\n    slug: String @key\n    status: enum(open, closed) @index\n    done: Bool @index\n    tags: [String] @index\n    note: String @index\n}\n";
    const READS: &str = r#"
query by_status() {
    match { $i: Item, $i.status = "open" }
    return { $i.slug }
}
query by_tag() {
    match { $i: Item, "rust" in $i.tags }
    return { $i.slug }
}
query by_substring() {
    match { $i: Item, contains($i.note, "graph") }
    return { $i.slug }
}
"#;
    const LABELS: [&str; 4] = [
        "ScalarKindsBuild",
        "ScalarKindsBitmapRead",
        "ScalarKindsLabelListRead",
        "ScalarKindsNgramRead",
    ];

    struct ScalarKindCost;

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for ScalarKindCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_scalar_kinds_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            let rows = (0..16)
                .map(|n| {
                    let status = if n % 2 == 0 { "open" } else { "closed" };
                    let tag = if n % 4 == 0 { "rust" } else { "go" };
                    let note = if n % 3 == 0 { "graph engines" } else { "search" };
                    format!(
                        r#"{{"type":"Item","data":{{"slug":"i{n:02}","status":"{status}","done":{},"tags":["{tag}"],"note":"{note} {n}"}}}}"#,
                        n % 5 == 0
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            db.load_jsonl(&rows, LoadMode::Insert).await.unwrap();
            omnigraph_dst::cost::set_label(LABELS[0]);
            db.ensure_indices_as(None).await.unwrap();
            drop(db);
            omnigraph_dst::cost::set_label("_scalar_kinds_setup");
            let db = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            );
            let params = omnigraph_compiler::ir::ParamMap::new();
            for (label, query, expected) in [
                (LABELS[1], "by_status", 8),
                (LABELS[2], "by_tag", 4),
                (LABELS[3], "by_substring", 6),
            ] {
                omnigraph_dst::cost::set_label(label);
                let result = query_main(&db, READS, query, &params).await;
                omnigraph_dst::cost::set_label("_scalar_kinds_verify");
                assert_eq!(result.unwrap().num_rows(), expected, "{query}");
            }
        }
    }

    labeled_cost_rows_of(
        format!("shared-memory://dst-scalar-kind-cost-{replay}"),
        &ScalarKindCost,
        &LABELS,
    )
}

/// A keyed lookup and a one-hop traversal on main, in the order a served
/// graph meets them: a freshly opened handle's first read, then warm repeats,
/// then a read after another handle published a commit (the stale path). The
/// graph carries `commits` small update commits on main before the reopen.
const WARM_READ_QUERIES: &str = r#"
query get_person($name: String) {
    match { $p: Person, $p.name = $name }
    return { $p.name, $p.age }
}

query friends_of($name: String) {
    match { $p: Person, $p knows $q, $p.name = $name }
    return { $q.name }
}
"#;

/// The labels one [`WarmReadCost`] run measures, in order.
fn warm_read_labels(commits: u64) -> Vec<String> {
    [
        "ReadOpen",
        "ReadColdLookup",
        "ReadWarmLookup",
        "ReadColdHop",
        "ReadWarmHop",
        "ReadStaleLookup",
        "ReadStaleHop",
        "FingerprintCold",
        "FingerprintWarm",
        "FingerprintDelta",
        "FingerprintPinnedFork",
        "FingerprintPinnedRepeat",
    ]
    .iter()
    .map(|label| format!("{label}History{commits}"))
    .collect()
}

struct WarmReadCost {
    commits: u64,
}

impl WarmReadCost {
    async fn lookup(db: &Session) -> serde_json::Value {
        db.query(
            omnigraph::db::ReadTarget::branch("main"),
            WARM_READ_QUERIES,
            "get_person",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap()
        .to_rust_json()
        .unwrap()
    }

    async fn hop(db: &Session) -> serde_json::Value {
        db.query(
            omnigraph::db::ReadTarget::branch("main"),
            WARM_READ_QUERIES,
            "friends_of",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap()
        .to_rust_json()
        .unwrap()
    }
}

impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for WarmReadCost {
    type Output = ();

    async fn run(&self, resources: &mut omnigraph_dst::memory::MemoryStorage, _workload_seed: u64) {
        let labels = warm_read_labels(self.commits);
        omnigraph_dst::cost::set_label("_read_setup");
        let writer = Session::from_defaults(
            Arc::new(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            ),
            SessionSettings::default(),
        );
        writer
            .load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .unwrap();
        for revision in 0..self.commits {
            writer
                .mutate(
                    "main",
                    MUTATION_QUERIES,
                    "set_age",
                    &mixed_params(
                        &[("$name", "Bob")],
                        &[("$age", 26 + i64::try_from(revision % 2).unwrap())],
                    ),
                )
                .await
                .unwrap();
        }
        omnigraph_dst::cost::set_label(&labels[0]);
        let reader = Session::from_defaults(
            Arc::new(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            ),
            SessionSettings::default(),
        );
        omnigraph_dst::cost::set_label(&labels[1]);
        let cold_lookup = Self::lookup(&reader).await;
        omnigraph_dst::cost::set_label(&labels[2]);
        let warm_lookup = Self::lookup(&reader).await;
        omnigraph_dst::cost::set_label(&labels[3]);
        let cold_hop = Self::hop(&reader).await;
        omnigraph_dst::cost::set_label(&labels[4]);
        let warm_hop = Self::hop(&reader).await;
        omnigraph_dst::cost::set_label("_read_external_commit");
        writer
            .mutate(
                "main",
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Bob")], &[("$age", 40)]),
            )
            .await
            .unwrap();
        omnigraph_dst::cost::set_label(&labels[5]);
        let stale_lookup = Self::lookup(&reader).await;
        omnigraph_dst::cost::set_label(&labels[6]);
        let stale_hop = Self::hop(&reader).await;
        omnigraph_dst::cost::set_label("_read_verify");
        let alice = serde_json::json!([{"p.name": "Alice", "p.age": 30}]);
        for rows in [&cold_lookup, &warm_lookup, &stale_lookup] {
            assert_eq!(rows, &alice);
        }
        for rows in [&cold_hop, &warm_hop, &stale_hop] {
            let mut names = rows
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["q.name"].as_str().unwrap().to_string())
                .collect::<Vec<_>>();
            names.sort();
            assert_eq!(names, ["Bob", "Charlie"]);
        }
        // The reader observes the external commit (no stale serve).
        let bob = reader
            .query(
                omnigraph::db::ReadTarget::branch("main"),
                WARM_READ_QUERIES,
                "get_person",
                &params(&[("$name", "Bob")]),
            )
            .await
            .unwrap()
            .to_rust_json()
            .unwrap();
        assert_eq!(bob, serde_json::json!([{"p.name": "Bob", "p.age": 40}]));

        // Start the fingerprint with a fresh handle, then measure both
        // reuse paths. The writer has never fingerprinted this graph.
        let target = || omnigraph::db::ReadTarget::branch("main");
        let fresh = Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
            .await
            .unwrap();
        omnigraph_dst::cost::set_label(&labels[7]);
        let cold = fresh.fingerprint(target()).await.unwrap();
        omnigraph_dst::cost::set_label(&labels[8]);
        let warm = fresh.fingerprint(target()).await.unwrap();
        omnigraph_dst::cost::set_label("_fingerprint_external_commit");
        writer
            .mutate(
                "main",
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Bob")], &[("$age", 41)]),
            )
            .await
            .unwrap();
        omnigraph_dst::cost::set_label(&labels[9]);
        let delta = fresh.fingerprint(target()).await.unwrap();
        omnigraph_dst::cost::set_label("_fingerprint_verify");
        let reference = writer.fingerprint(target()).await.unwrap();
        assert_eq!(cold.graph_digest, warm.graph_digest);
        assert_ne!(warm.graph_digest, delta.graph_digest);
        assert_eq!(delta.graph_digest, reference.graph_digest);

        // Pin the fork by ID from a reader bound to main. On the repeat the
        // cache holds both the initial base and the selected fork.
        writer.branch_create("copy").await.unwrap();
        writer
            .mutate(
                "copy",
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Bob")], &[("$age", 42)]),
            )
            .await
            .unwrap();
        let pinned =
            omnigraph::db::ReadTarget::snapshot(writer.resolve_snapshot("copy").await.unwrap());
        omnigraph_dst::cost::set_label(&labels[10]);
        let fork = fresh.fingerprint(pinned.clone()).await.unwrap();
        omnigraph_dst::cost::set_label(&labels[11]);
        let repeat = fresh.fingerprint(pinned).await.unwrap();
        omnigraph_dst::cost::set_label("_fingerprint_verify");
        let expected = writer
            .fingerprint(omnigraph::db::ReadTarget::branch("copy"))
            .await
            .unwrap();
        assert_ne!(delta.graph_digest, fork.graph_digest);
        assert_eq!(fork.graph_digest, expected.graph_digest);
        assert_eq!(fork, repeat);
    }
}

/// The warm-read rows at two history depths: equal rows across the two show
/// that read cost is flat in commit history.
fn warm_read_cost_rows(replay: &str) -> String {
    let mut rows = String::new();
    for commits in [2, 32] {
        let labels = warm_read_labels(commits);
        let labels = labels.iter().map(String::as_str).collect::<Vec<_>>();
        rows.push_str(&labeled_cost_rows_of(
            format!("shared-memory://dst-warm-read-cost-{replay}-{commits}"),
            &WarmReadCost { commits },
            &labels,
        ));
    }
    rows
}

/// The labels [`GraphIndexRetentionCost`] measures, in order.
const GRAPH_INDEX_RETENTION_LABELS: [&str; 5] = [
    "CsrHopCold",
    "CsrHopWarm",
    "CsrHopAfterOtherEdgeWrite",
    "CsrHopAfterBranchCreate",
    "CsrHopAfterOwnEdgeWrite",
];

/// One handle (as a server holds one) writes and reads: a `knows` hop forced
/// onto the CSR path, cold and warm, then after a `WorksAt` insert, after a
/// branch create, and after a `Knows` insert. The cached topology is keyed by
/// each edge table's stamp, so only the last write may rebuild `Knows`; the
/// other rows pin that a write or branch control leaves untouched edge types'
/// topology cached.
struct GraphIndexRetentionCost;

impl GraphIndexRetentionCost {
    async fn hop(db: &Session) -> serde_json::Value {
        db.query(
            omnigraph::db::ReadTarget::branch("main"),
            WARM_READ_QUERIES,
            "friends_of",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap()
        .to_rust_json()
        .unwrap()
    }
}

impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage>
    for GraphIndexRetentionCost
{
    type Output = ();

    async fn run(&self, resources: &mut omnigraph_dst::memory::MemoryStorage, _workload_seed: u64) {
        const HIRE: &str = r#"
query hire($person: String, $company: String) {
    insert WorksAt { @src: $person, @dst: $company }
}
"#;
        let [cold, warm, after_other, after_branch, after_own] = GRAPH_INDEX_RETENTION_LABELS;
        omnigraph_dst::cost::set_label("_retention_setup");
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            ),
            SessionSettings::default().with_traversal(omnigraph_compiler::settings::Traversal::Csr),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
        omnigraph_dst::cost::set_label(cold);
        let before = Self::hop(&db).await;
        omnigraph_dst::cost::set_label(warm);
        assert_eq!(Self::hop(&db).await, before);
        omnigraph_dst::cost::set_label("_retention_other_edge_write");
        db.mutate(
            "main",
            HIRE,
            "hire",
            &params(&[("$person", "Alice"), ("$company", "Globex")]),
        )
        .await
        .unwrap();
        omnigraph_dst::cost::set_label(after_other);
        assert_eq!(Self::hop(&db).await, before);
        omnigraph_dst::cost::set_label("_retention_branch_create");
        db.branch_create("retention").await.unwrap();
        omnigraph_dst::cost::set_label(after_branch);
        assert_eq!(Self::hop(&db).await, before);
        omnigraph_dst::cost::set_label("_retention_own_edge_write");
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "add_friend",
            &params(&[("$from", "Alice"), ("$to", "Diana")]),
        )
        .await
        .unwrap();
        omnigraph_dst::cost::set_label(after_own);
        let after = Self::hop(&db).await;
        omnigraph_dst::cost::set_label("_retention_verify");
        assert_ne!(after, before, "the Knows insert must show in the next hop");
    }
}

fn graph_index_retention_cost_rows(replay: &str) -> String {
    labeled_cost_rows_of(
        format!("shared-memory://dst-graph-index-retention-cost-{replay}"),
        &GraphIndexRetentionCost,
        &GRAPH_INDEX_RETENTION_LABELS,
    )
}

/// A cold read combining two text predicates, an indexed ID list and a
/// scalar refinement, with full-text indexes built on both text properties.
/// No query reads a full-text index, so the exact lexical scan answers both
/// predicates; the row records what that read costs beside built indexes.
fn boolean_text_filter_cost_rows(replay: &str) -> String {
    const LABEL: &str = "BooleanTextFilter";
    const SCHEMA: &str = "node Doc {\n slug: String @key\n body: String @index(fulltext)\n summary: String @index(fulltext)\n open: Bool\n}";
    const QUERY: &str = r#"
query matching() {
    match { $d: Doc, $d.open = true
        and $d.@id in ["hit", "closed", "body", "summary"]
        and match_terms($d.body, terms("needle", mode: any))
        and match_terms($d.summary, terms("beacon", mode: any)) }
    return { $d.slug }
}
"#;

    struct BooleanTextFilter;

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for BooleanTextFilter {
        type Output = ();

        async fn run(&self, resources: &mut omnigraph_dst::memory::MemoryStorage, _seed: u64) {
            omnigraph_dst::cost::set_label("_boolean_text_setup");
            let writer = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            let data = [
                r#"{"type":"Doc","data":{"slug":"hit","body":"needle","summary":"beacon","open":true}}"#,
                r#"{"type":"Doc","data":{"slug":"closed","body":"needle","summary":"beacon","open":false}}"#,
                r#"{"type":"Doc","data":{"slug":"body","body":"needle","summary":"other","open":true}}"#,
                r#"{"type":"Doc","data":{"slug":"summary","body":"other","summary":"beacon","open":true}}"#,
                r#"{"type":"Doc","data":{"slug":"outside","body":"needle","summary":"beacon","open":true}}"#,
            ]
            .join("\n");
            writer.load_jsonl(&data, LoadMode::Overwrite).await.unwrap();
            writer.ensure_indices_as(None).await.unwrap();
            drop(writer);
            let reader = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            );
            omnigraph_dst::cost::set_label(LABEL);
            let matches = reader
                .query(
                    omnigraph::db::ReadTarget::branch("main"),
                    QUERY,
                    "matching",
                    &Default::default(),
                )
                .await
                .unwrap()
                .to_rust_json()
                .unwrap();
            assert_eq!(matches, serde_json::json!([{"d.slug": "hit"}]));
        }
    }

    labeled_cost_rows(
        format!("shared-memory://dst-boolean-text-cost-{replay}"),
        &BooleanTextFilter,
        LABEL,
    )
}

/// An `exists` block over a 64-row table, each read on a freshly opened handle:
/// one matching key before the id BTREE exists (the block reads its outer scan),
/// then one key and six keys after it (few keys are fetched by id, many scanned).
fn exists_block_cost_rows(replay: &str) -> String {
    const SCHEMA: &str = "node Person {\n slug: String @key\n}\nnode Post {\n slug: String @key\n}\nnode Tag {\n slug: String @key\n}\nedge Authored: Person -> Post\nedge Tagged: Post -> Tag\n";
    const QUERIES: &str = r#"
query few() {
    match { $p: Person, exists { $post: Post, $t: Tag, $post tagged $t, $p authored $post, $t.slug = "rare" } }
    return { $p.slug }
}
query many() {
    match { $p: Person, exists { $post: Post, $t: Tag, $post tagged $t, $p authored $post, $t.slug = "common" } }
    return { $p.slug }
}
"#;
    const LABELS: [&str; 3] = [
        "ExistsBlockFewKeysNoIdIndex",
        "ExistsBlockFewKeys",
        "ExistsBlockManyKeys",
    ];

    struct ExistsBlockCost;

    impl ExistsBlockCost {
        async fn authors(
            resources: &omnigraph_dst::memory::MemoryStorage,
            label: &str,
            query: &str,
        ) -> Vec<String> {
            omnigraph_dst::cost::set_label("_exists_block_open");
            let reader = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            );
            omnigraph_dst::cost::set_label(label);
            let rows = reader
                .query(
                    omnigraph::db::ReadTarget::branch("main"),
                    QUERIES,
                    query,
                    &Default::default(),
                )
                .await
                .unwrap()
                .to_rust_json()
                .unwrap();
            omnigraph_dst::cost::set_label("_exists_block_verify");
            let mut slugs: Vec<String> = rows
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["p.slug"].as_str().unwrap().to_string())
                .collect();
            slugs.sort();
            slugs
        }
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for ExistsBlockCost {
        type Output = ();

        async fn run(&self, resources: &mut omnigraph_dst::memory::MemoryStorage, _seed: u64) {
            omnigraph_dst::cost::set_label("_exists_block_setup");
            let writer = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            let mut seed: Vec<String> = (0..64)
                .map(|row| format!(r#"{{"type":"Person","data":{{"slug":"p{row:02}"}}}}"#))
                .collect();
            seed.push(r#"{"type":"Tag","data":{"slug":"rare"}}"#.to_string());
            seed.push(r#"{"type":"Tag","data":{"slug":"common"}}"#.to_string());
            for (post, author, tag) in [
                ("r0", "p01", "rare"),
                ("c0", "p10", "common"),
                ("c1", "p11", "common"),
                ("c2", "p12", "common"),
                ("c3", "p13", "common"),
                ("c4", "p14", "common"),
                ("c5", "p15", "common"),
            ] {
                seed.push(format!(r#"{{"type":"Post","data":{{"slug":"{post}"}}}}"#));
                seed.push(format!(
                    r#"{{"edge":"Authored","from":"{author}","to":"{post}"}}"#
                ));
                seed.push(format!(
                    r#"{{"edge":"Tagged","from":"{post}","to":"{tag}"}}"#
                ));
            }
            writer
                .load_jsonl(&seed.join("\n"), LoadMode::Overwrite)
                .await
                .unwrap();
            let unindexed = Self::authors(resources, LABELS[0], "few").await;
            omnigraph_dst::cost::set_label("_exists_block_index");
            writer.ensure_indices_as(None).await.unwrap();
            drop(writer);
            let few = Self::authors(resources, LABELS[1], "few").await;
            let many = Self::authors(resources, LABELS[2], "many").await;
            assert_eq!(unindexed, ["p01"]);
            assert_eq!(few, ["p01"]);
            assert_eq!(many, ["p10", "p11", "p12", "p13", "p14", "p15"]);
        }
    }

    labeled_cost_rows_of(
        format!("shared-memory://dst-exists-block-cost-{replay}"),
        &ExistsBlockCost,
        &LABELS,
    )
}

/// A `nearest` read over the vector index the engine builds, on a freshly
/// opened handle and again on the warm one. Before it uses the index, the scan
/// reads the column's vector index details (issue #1297, through
/// `Dataset::load_indices`); these rows pin that this read adds no storage
/// call beyond what the planner's own index read already made.
fn nearest_cost_rows(replay: &str) -> String {
    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    embedding: Vector(2) @index
}
"#;
    const QUERIES: &str = r#"
query nearest_docs($q: Vector(2)) {
    match { let $pop = { match { $d: Doc } return { $d } }, from nearest($pop, $d.embedding, $q, k: 4) as $distance }
    return { $d.slug }
    order { $distance }
    limit 4
}
"#;
    const LABELS: [&str; 3] = ["NearestOpen", "NearestColdIndexed", "NearestWarmIndexed"];

    struct NearestCost;

    impl NearestCost {
        async fn nearest(db: &Session) -> serde_json::Value {
            use omnigraph_compiler::query::value::Literal;
            let mut params = omnigraph_compiler::ir::ParamMap::new();
            params.insert(
                "q".to_string(),
                Literal::List(vec![Literal::Float(3.0), Literal::Float(1.0)]),
            );
            db.query(
                omnigraph::db::ReadTarget::branch("main"),
                QUERIES,
                "nearest_docs",
                &params,
            )
            .await
            .unwrap()
            .to_rust_json()
            .unwrap()
        }

        /// The rows, with the ANN partitions the scan searched and ranked.
        async fn nearest_through_index(db: &Session) -> (serde_json::Value, (u64, u64)) {
            use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
            use std::sync::atomic::Ordering;
            let probes = QueryIoProbes::default();
            let rows = with_query_io_probes(probes.clone(), Self::nearest(db)).await;
            let searched = probes.ann_partitions_searched.load(Ordering::Relaxed);
            let ranked = probes.ann_partitions_ranked.load(Ordering::Relaxed);
            (rows, (searched, ranked))
        }
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for NearestCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_nearest_setup");
            let writer = Session::from_defaults(
                Arc::new(
                    Omnigraph::init_with_storage(
                        &resources.root,
                        SCHEMA,
                        resources.adapter.clone(),
                        InitOptions::default(),
                    )
                    .await
                    .unwrap(),
                ),
                SessionSettings::default(),
            );
            let seed = (0..32)
                .map(|row| {
                    format!(
                        r#"{{"type":"Doc","data":{{"slug":"d{row:02}","embedding":[{x:?},{y:?}]}}}}"#,
                        x = row as f32,
                        y = (row % 5) as f32
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            writer.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();
            writer.ensure_indices_as(None).await.unwrap();
            omnigraph_dst::cost::set_label(LABELS[0]);
            let reader = Session::from_defaults(
                Arc::new(
                    Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                        .await
                        .unwrap(),
                ),
                SessionSettings::default(),
            );
            omnigraph_dst::cost::set_label(LABELS[1]);
            let (cold, cold_partitions) = Self::nearest_through_index(&reader).await;
            omnigraph_dst::cost::set_label(LABELS[2]);
            let (warm, warm_partitions) = Self::nearest_through_index(&reader).await;
            omnigraph_dst::cost::set_label("_nearest_verify");
            // The labels say "Indexed": keep them true. A flat scan reports no
            // partition counters, so a planner change that made this read flat
            // would leave the rows green without measuring the details read.
            for (label, (searched, ranked)) in
                [(LABELS[1], cold_partitions), (LABELS[2], warm_partitions)]
            {
                assert!(
                    searched > 0 && ranked > 0,
                    "{label} must scan through the vector index: \
                     {searched} of {ranked} partitions searched"
                );
            }
            assert_eq!(cold, warm);
            assert_eq!(
                cold.as_array().unwrap().len(),
                4,
                "the four nearest docs: {cold}"
            );
        }
    }

    labeled_cost_rows_of(
        format!("shared-memory://dst-nearest-cost-{replay}"),
        &NearestCost,
        &LABELS,
    )
}

/// The storage calls of a ranking drawn as a read of its own (the GQ 3
/// RFC, section 4: the population is the ranking's relation, the cut its
/// own): a `nearest` correlated on each outer person, its population the
/// person's documents, scored exactly and cut to the person's two nearest
/// by the read's own window, all outer rows in one evaluation of the
/// population; an `rrf` correlated on each outer person, a `bm25` arm
/// and a `nearest` arm over the person's documents fused per person; a
/// `bm25` over every document (`Bm25Body`), which reads the field once: its
/// corpus pass scores each matching document, and its population scan reads
/// no text; and a `bm25` over notes that each match all twenty-four query
/// words, at the default pool (`Bm25Notes`, one pass) and under a pool whose
/// quarter their match table passes (`Bm25NotesTwoPass`), which counts the
/// corpus, scans the population, then reads its text again by identity.
fn ranking_read_cost_rows(replay: &str) -> String {
    const SCHEMA: &str = r#"
node Person {
    handle: String @key
}
node Doc {
    slug: String @key
    body: String @index(fulltext)
    embedding: Vector(2) @index
}
edge Authored: Person -> Doc
node Note {
    slug: String @key
    text: String @index(fulltext)
}
"#;
    const QUERIES: &str = r#"
query nearest_per_author($q: Vector(2)) {
    match {
        $p: Person,
        from nearest({ match { $d: Doc, $p authored $d } return { $d } }, $d.embedding, $q, k: 2) as $s
    }
    return { $p.handle, $d.slug }
}

query fused_per_author($q: Vector(2), $s: String) {
    match {
        $p: Person,
        let $pop = { match { $d: Doc, $p authored $d } return { $d } },
        from rrf(bm25($pop, $d.body, $s), nearest($pop, $d.embedding, $q, k: 2)) as $f
    }
    return { $p.handle, $d.slug, $f }
}

query bm25_body($s: String) {
    match {
        let $pop = { match { $d: Doc } return { $d } },
        from bm25($pop, $d.body, $s) as $score
    }
    return { $d.slug, $score }
}

query bm25_notes($s: String) {
    match {
        let $pop = { match { $n: Note } return { $n } },
        from bm25($pop, $n.text, $s) as $score
    }
    return { $n.slug, $score }
}
"#;
    const LABELS: [&str; 5] = [
        "NearestCorrelated",
        "RrfCorrelated",
        "Bm25Body",
        "Bm25Notes",
        "Bm25NotesTwoPass",
    ];

    struct RankingReadCost;

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for RankingReadCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            use omnigraph_compiler::query::value::Literal;
            omnigraph_dst::cost::set_label("_ranking_read_setup");
            let writer = Session::from_defaults(
                Arc::new(
                    Omnigraph::init_with_storage(
                        &resources.root,
                        SCHEMA,
                        resources.adapter.clone(),
                        InitOptions::default(),
                    )
                    .await
                    .unwrap(),
                ),
                SessionSettings::default(),
            );
            let mut seed = Vec::new();
            for person in 0..4 {
                seed.push(format!(
                    r#"{{"type":"Person","data":{{"handle":"p{person}"}}}}"#
                ));
            }
            for row in 0..16 {
                seed.push(format!(
                    r#"{{"type":"Doc","data":{{"slug":"d{row:02}","body":"{body}","embedding":[{x:?},{y:?}]}}}}"#,
                    body = if row % 2 == 0 { "graph notes" } else { "river notes" },
                    x = row as f32,
                    y = (row % 3) as f32
                ));
                seed.push(format!(
                    r#"{{"edge":"Authored","from":"p{}","to":"d{row:02}"}}"#,
                    row % 4
                ));
                // Each note holds the twenty-four words and one of them
                // again, so each matches every word of a query of them.
                seed.push(format!(
                    r#"{{"type":"Note","data":{{"slug":"n{row:02}","text":"{words} w{extra:02}"}}}}"#,
                    words = (0..24).map(|w| format!("w{w:02}")).collect::<Vec<_>>().join(" "),
                    extra = row % 24
                ));
            }
            writer
                .load_jsonl(&seed.join("\n"), LoadMode::Overwrite)
                .await
                .unwrap();
            let reader = Session::from_defaults(
                Arc::new(
                    Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                        .await
                        .unwrap(),
                ),
                SessionSettings::default(),
            );
            let mut params = omnigraph_compiler::ir::ParamMap::new();
            params.insert(
                "q".to_string(),
                Literal::List(vec![Literal::Float(3.0), Literal::Float(1.0)]),
            );
            omnigraph_dst::cost::set_label(LABELS[0]);
            let rows = reader
                .query(
                    omnigraph::db::ReadTarget::branch("main"),
                    QUERIES,
                    "nearest_per_author",
                    &params,
                )
                .await
                .unwrap()
                .to_rust_json()
                .unwrap();
            omnigraph_dst::cost::set_label("_ranking_read_verify");
            assert_eq!(
                rows.as_array().unwrap().len(),
                8,
                "two nearest documents for each of four authors: {rows}"
            );
            params.insert("s".to_string(), Literal::String("graph".to_string()));
            omnigraph_dst::cost::set_label(LABELS[1]);
            let rows = reader
                .query(
                    omnigraph::db::ReadTarget::branch("main"),
                    QUERIES,
                    "fused_per_author",
                    &params,
                )
                .await
                .unwrap()
                .to_rust_json()
                .unwrap();
            omnigraph_dst::cost::set_label("_ranking_read_verify");
            // Each author holds four documents, two of them about graphs:
            // the fusion of an author's two matches and two nearest.
            assert!(
                (4..=16).contains(&rows.as_array().unwrap().len()),
                "each author's fused documents: {rows}"
            );
            omnigraph_dst::cost::set_label(LABELS[2]);
            let rows = reader
                .query(
                    omnigraph::db::ReadTarget::branch("main"),
                    QUERIES,
                    "bm25_body",
                    &params,
                )
                .await
                .unwrap()
                .to_rust_json()
                .unwrap();
            omnigraph_dst::cost::set_label("_ranking_read_verify");
            assert_eq!(
                rows.as_array().unwrap().len(),
                8,
                "the eight documents about graphs: {rows}"
            );
            // Sixteen notes, each matching every one of twenty-four query
            // words. The first read opens the note table, unlabeled; then
            // the read at the default pool runs its one-pass side, and under
            // a 64 KiB pool, whose quarter the match table passes, its
            // two-pass side, which reads the population's text again by
            // identity in one slice.
            let words = (0..24).map(|w| format!("w{w:02}")).collect::<Vec<_>>();
            params.insert("s".to_string(), Literal::String(words.join(" ")));
            let notes = || {
                reader.query_inspected(
                    omnigraph::db::ReadTarget::branch("main"),
                    QUERIES,
                    "bm25_notes",
                    &params,
                )
            };
            fn side(report: serde_json::Value) -> Vec<serde_json::Value> {
                report["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|row| row["operator"] == "ScoreExec")
                    .map(|row| row["attempts"][0]["ran"].clone())
                    .collect()
            }
            notes().await.unwrap();
            omnigraph_dst::cost::set_label(LABELS[3]);
            let one_pass = notes().await.unwrap();
            omnigraph_dst::cost::set_label(LABELS[4]);
            let two_pass = omnigraph::instrumentation::with_query_memory_limit(64 * 1024, notes())
                .await
                .unwrap();
            omnigraph_dst::cost::set_label("_ranking_read_verify");
            let ran = |report| side(serde_json::to_value(report).unwrap());
            assert_eq!(ran(&one_pass.report), [serde_json::json!("one_pass")]);
            assert_eq!(ran(&two_pass.report), [serde_json::json!("two_pass")]);
            let one_pass = one_pass.result.to_rust_json().unwrap();
            assert_eq!(one_pass.as_array().unwrap().len(), 16, "{one_pass}");
            assert_eq!(
                two_pass.result.to_rust_json().unwrap(),
                one_pass,
                "both sides answer alike"
            );
        }
    }

    labeled_cost_rows_of(
        format!("shared-memory://dst-ranking-read-cost-{replay}"),
        &RankingReadCost,
        &LABELS,
    )
}

/// The storage calls of a schema apply that changes a full-text field's
/// analyzer on a reopened handle: the redeclaration's detached commit
/// (`commit_full_text_redeclarations`), which replaces the column's
/// segments with an untrained one, and the one publication.
fn analyzer_redeclaration_cost_rows(replay: &str) -> String {
    let schema = |analyzer: &str| {
        format!(
            "node Doc {{\n    slug: String @key\n    body: String @index(fulltext, analyzer: {analyzer})\n}}\n"
        )
    };
    const LABEL: &str = "SchemaApplyAnalyzerChange";

    struct AnalyzerChange {
        before: String,
        after: String,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for AnalyzerChange {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_analyzer_setup");
            let writer = Session::from_defaults(
                Arc::new(
                    Omnigraph::init_with_storage(
                        &resources.root,
                        &self.before,
                        resources.adapter.clone(),
                        InitOptions::default(),
                    )
                    .await
                    .unwrap(),
                ),
                SessionSettings::default(),
            );
            writer
                .load_jsonl(
                    r#"{"type":"Doc","data":{"slug":"d1","body":"Runners were RUNNING"}}
{"type":"Doc","data":{"slug":"d2","body":"Cafe creme"}}"#,
                    LoadMode::Overwrite,
                )
                .await
                .unwrap();
            writer.ensure_indices_as(None).await.unwrap();
            let db = Session::from_defaults(
                Arc::new(
                    Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                        .await
                        .unwrap(),
                ),
                SessionSettings::default(),
            );
            omnigraph_dst::cost::set_label(LABEL);
            db.apply_schema(&self.after).await.unwrap();
            omnigraph_dst::cost::set_label("_analyzer_verify");
            assert!(db.schema_source().contains("english_v1"));
        }
    }

    labeled_cost_rows(
        format!("shared-memory://dst-analyzer-cost-{replay}"),
        &AnalyzerChange {
            before: schema("standard_v1"),
            after: schema("english_v1"),
        },
        LABEL,
    )
}

/// `index build` of a vector index on a reopened handle, in the two lagging
/// states it rebuilds. `VectorIndexRefreshEmptied`: an `update` of the vector
/// beside an unassigned Blob is a column patch, which withdrew the index's
/// only fragment, so no segment covers a fragment; the build rebuilds the
/// vector index alone, with the engine's own partition count and without a
/// statistics read (before, that read named no count and the build failed on
/// every run). `VectorIndexRefreshLagging`, for comparison: a load appended a
/// second fragment, so the build reads the index's statistics to keep its
/// partition count and rebuilds it over both fragments, and also refreshes
/// the id and `@key` BTREEs, which the append left lagging too. The setup is
/// the one of the engine test
/// `index_build_and_optimize_rebuild_a_vector_index_a_column_patch_left_empty`,
/// whose carried columns make the patch cheaper than a row rewrite.
fn vector_index_recovery_cost_rows(replay: &str) -> String {
    const SCHEMA: &str = "node D {\n    slug: String @key\n    n: I64?\n    s: String?\n    b: Blob?\n    v: Vector(4)? @index\n}\n";
    const PATCH: &str = r#"
query patch($v: Vector(4)) {
    match { $x: D, $x.slug in ["k2", "k5"] }
    update $x set { v: $v }
}
"#;
    const LABELS: [&str; 2] = ["VectorIndexRefreshLagging", "VectorIndexRefreshEmptied"];

    struct VectorIndexRecoveryCost {
        emptied: bool,
    }

    /// The segments of the vector index on `v`, and how many of them cover
    /// a fragment.
    async fn vector_segments(db: &Omnigraph) -> (usize, usize) {
        let table = snapshot_main(db)
            .await
            .unwrap()
            .open_dataset("node:D")
            .await
            .unwrap();
        let field = table.schema().field("v").unwrap().id;
        let indices = table.load_indices().await.unwrap();
        let segments = indices
            .iter()
            .filter(|index| index.fields == [field])
            .collect::<Vec<_>>();
        let covering = segments
            .iter()
            .filter(|segment| {
                segment
                    .fragment_bitmap
                    .as_ref()
                    .is_none_or(|bitmap| !bitmap.is_empty())
            })
            .count();
        (segments.len(), covering)
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage>
        for VectorIndexRecoveryCost
    {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            use omnigraph::db::{BuiltIndex, BuiltIndexAction, BuiltIndexKind};
            use omnigraph_compiler::query::value::Literal;
            omnigraph_dst::cost::set_label("_vector_recovery_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(
                concat!(
                    r#"{"type":"D","data":{"slug":"k2","v":null}}"#,
                    "\n",
                    r#"{"type":"D","data":{"slug":"k5","v":[1.0,-2.0,-2.0,-1.0]}}"#,
                ),
                LoadMode::Replace,
            )
            .await
            .unwrap();
            db.ensure_indices_as(None).await.unwrap();
            assert_eq!(vector_segments(db.db()).await, (1, 1));
            if self.emptied {
                let mut params = omnigraph_compiler::ir::ParamMap::new();
                params.insert(
                    "v".to_string(),
                    Literal::List(
                        [2.0, 1.0, 0.5, 0.0]
                            .into_iter()
                            .map(Literal::Float)
                            .collect(),
                    ),
                );
                db.mutate("main", PATCH, "patch", &params).await.unwrap();
                // The state this row measures: the index keeps its
                // definition but no segment covers a fragment.
                assert_eq!(vector_segments(db.db()).await, (1, 0));
            } else {
                db.load_jsonl(
                    r#"{"type":"D","data":{"slug":"k7","v":[0.0,1.0,2.0,3.0]}}"#,
                    LoadMode::Insert,
                )
                .await
                .unwrap();
                assert_eq!(vector_segments(db.db()).await, (1, 1));
            }
            drop(db);
            let db = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            );
            let label = LABELS[usize::from(self.emptied)];
            omnigraph_dst::cost::set_label(label);
            let built = db.db().ensure_indices_on_as("main", None).await;
            omnigraph_dst::cost::set_label("_vector_recovery_verify");
            let built = built.unwrap();
            let refreshed = |property: &str, kind| BuiltIndex {
                type_key: "node:D".to_string(),
                property: property.to_string(),
                kind,
                action: BuiltIndexAction::Refreshed,
            };
            let mut expected = vec![refreshed("v", BuiltIndexKind::Vector)];
            if !self.emptied {
                // The append left the key BTREEs lagging too: the id and the
                // `@key` slug's.
                expected.insert(0, refreshed("slug", BuiltIndexKind::Btree));
                expected.insert(0, refreshed("@id", BuiltIndexKind::Btree));
            }
            assert_eq!(built.indexes, expected, "{label}");
            assert!(
                built.pending.iter().all(|pending| pending.property != "v"),
                "{label}: {:?}",
                built.pending
            );
            assert_eq!(vector_segments(db.db()).await, (1, 1), "{label}");
            let again = db.db().ensure_indices_on_as("main", None).await.unwrap();
            assert!(
                again.indexes.iter().all(|index| index.property != "v"),
                "{label}: the rebuilt vector index covers every fragment: {:?}",
                again.indexes
            );
        }
    }

    let mut rows = String::new();
    for emptied in [false, true] {
        let label = LABELS[usize::from(emptied)];
        rows.push_str(&labeled_cost_rows(
            format!("shared-memory://dst-vector-index-recovery-cost-{replay}-{label}"),
            &VectorIndexRecoveryCost { emptied },
            label,
        ));
    }
    rows
}

/// Where each warm-read call goes: per label, the calls by realm (the
/// `__manifest` dataset, `__history`, a graph table, or the control-object
/// adapter), Lance directory and verb, at several history depths. Prints
/// only; the counts the golden pins come from [`warm_read_cost_rows`].
#[test]
#[serial]
#[ignore = "instrument: warm-read call attribution by realm — run explicitly"]
fn dst_warm_read_cost_paths() {
    let _s = omnigraph::seams::FailScenario::setup();
    let depths = std::env::var("WARM_READ_DEPTHS")
        .unwrap_or_else(|_| "0,2,32,128".to_string())
        .split(',')
        .map(|d| d.trim().parse::<u64>().unwrap())
        .collect::<Vec<_>>();
    for commits in depths {
        omnigraph_dst::lance_faults::install();
        let environment = omnigraph_dst::memory::MemoryEnvironment::new(
            format!("shared-memory://dst-warm-read-paths-{commits}"),
            24_901,
            omnigraph_dst::UniverseProcess::Shared,
        );
        let ledger = omnigraph_dst::cost::arm_with_paths();
        let run = omnigraph_dst::run_universe(&environment, &WarmReadCost { commits });
        let log = ledger.path_log();
        omnigraph_dst::cost::disarm();
        run.cleanup.unwrap().unwrap();
        run.result.unwrap().unwrap();
        let verbose = std::env::var("WARM_READ_VERBOSE").is_ok();
        for label in warm_read_labels(commits) {
            let mut classes = std::collections::BTreeMap::<String, u64>::new();
            let mut total = 0;
            for (row_label, verb, path) in &log {
                if *row_label != label {
                    continue;
                }
                total += 1;
                let class = warm_read_class(verb, path);
                if verbose {
                    println!("  {label} {class} {path}");
                }
                *classes.entry(class).or_default() += 1;
            }
            let classes = classes
                .iter()
                .map(|(class, n)| format!("{class}={n}"))
                .collect::<Vec<_>>()
                .join(" ");
            println!("{label:<30} total={total:<4} {classes}");
        }
    }
}

/// `<realm>_<kind>.<verb>` for one logged call, in the GQT measure
/// vocabulary: realm `manifest` (`__manifest`, a branch tree included),
/// `history` (`__history`), `table` (a graph table) or `control` (the
/// adapter); kind the Lance directory.
fn warm_read_class(verb: &str, path: &str) -> String {
    let (path, verb) = match path.strip_suffix("#head") {
        Some(path) => (path, "head".to_string()),
        None => (
            path.split('#').next().unwrap(),
            verb.split('.').nth(1).unwrap().to_string(),
        ),
    };
    if verb_is_control(path) {
        return format!("control.{verb}");
    }
    let realm = if path.contains("__manifest") {
        "manifest"
    } else if path.contains("__history") {
        "history"
    } else {
        "table"
    };
    let kind = [
        "_versions",
        "data",
        "_transactions",
        "_deletions",
        "_indices",
        "_refs",
    ]
    .iter()
    .find(|kind| path.contains(&format!("/{kind}/")) || path.ends_with(&format!("/{kind}")))
    .copied()
    .unwrap_or("other");
    format!("{realm}_{kind}.{verb}")
}

fn verb_is_control(path: &str) -> bool {
    path.starts_with("shared-memory://")
}

fn labeled_cost_rows<S>(root: String, scenario: &S, label: &str) -> String
where
    S: omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage, Output = ()>,
{
    labeled_cost_rows_of(root, scenario, &[label])
}

/// The cost rows of each of `labels`, in that order, from one run of
/// `scenario`; every label must reach the physical read meter.
fn labeled_cost_rows_of<S>(root: String, scenario: &S, labels: &[&str]) -> String
where
    S: omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage, Output = ()>,
{
    measured_cost_rows(root, scenario, labels.iter().map(|&label| (label, "l.get")))
}

/// Each pair names the physical storage verb that proves its label ran.
fn measured_cost_rows<'a, S>(
    root: String,
    scenario: &S,
    meters: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> String
where
    S: omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage, Output = ()>,
{
    omnigraph_dst::lance_faults::install();
    let environment = omnigraph_dst::memory::MemoryEnvironment::new(
        root,
        24_901,
        omnigraph_dst::UniverseProcess::Shared,
    );
    let ledger = omnigraph_dst::cost::arm();
    let run = omnigraph_dst::run_universe(&environment, scenario);
    let table = ledger.render_calls();
    omnigraph_dst::cost::disarm();
    run.cleanup.unwrap().unwrap();
    run.result.unwrap().unwrap();
    let mut rows = String::new();
    for (label, meter) in meters {
        let mut calls = 0;
        for line in table.lines() {
            let fields = line.split_whitespace().collect::<Vec<_>>();
            if fields[0] != label {
                continue;
            }
            if fields[1] == meter {
                calls = fields[2]
                    .strip_prefix("calls=")
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
            }
            rows.push_str(line);
            rows.push('\n');
        }
        assert!(calls > 0, "{label} must reach the {meter} meter: {table}");
    }
    rows
}

/// An insert on main that an optimize run on the same handle overtakes
/// between its staging and its writer gates, beside the same insert with
/// nothing in between. The run compacts `node:Person`, the insert's own
/// table, and publishes; the insert is carried over that row-preserving
/// publication by Lance's conflict resolver instead of preparing again, so
/// `CarriedInsert` costs `InsertAfterOptimize` plus the walk of the
/// compaction's commits and the open of the compacted version, not a second
/// preparation.
fn carried_write_cost_rows(replay: &str) -> String {
    struct CarriedWriteCost;

    impl CarriedWriteCost {
        async fn insert(db: &Session, name: &str) {
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", name)], &[("$age", 30)]),
            )
            .await
            .unwrap();
        }

        async fn person_key_index(db: &Omnigraph) -> String {
            let table = snapshot_main(db)
                .await
                .unwrap()
                .open_dataset("node:Person")
                .await
                .unwrap();
            let column = db.catalog().system_columns.id;
            assert_eq!(
                table.index_coverage(column).await.unwrap(),
                omnigraph::IndexCoverage::Indexed
            );
            let key = table.schema().field(column).unwrap().id;
            let indices = table.load_indices().await.unwrap();
            let index = indices
                .iter()
                .find(|index| index.fields == [key] && index.supports_eager_remap())
                .expect("Person must have an address-domain key index");
            assert!(
                index
                    .fragment_bitmap
                    .as_ref()
                    .is_some_and(|bitmap| !bitmap.is_empty())
            );
            index.uuid.to_string()
        }

        /// Compact on the writer's handle, on another thread and runtime,
        /// while the overtaken writer's thread waits: a server's optimize
        /// runs on the handle its writes use.
        fn optimize_beside(db: Session) {
            std::thread::scope(|scope| {
                scope
                    .spawn(move || {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_time()
                            .start_paused(true)
                            .build_local(Default::default())
                            .expect("overtaking runtime");
                        runtime.block_on(async move {
                            let _ids = omnigraph::dst_ids::IDS
                                .install(Arc::new(omnigraph::dst_ids::SeededUlids::new(24_911)));
                            let _clock = omnigraph::dst_clock::CLOCK
                                .install(Arc::new(omnigraph::dst_clock::LogicalClock::default()));
                            let stats = db
                                .optimize_as(None, omnigraph::db::OptimizeRequest::default())
                                .await
                                .unwrap()
                                .datasets;
                            assert!(
                                stats
                                    .iter()
                                    .any(|stat| stat.type_key == "node:Person" && stat.committed()),
                                "the overtaking optimize must compact Person: {stats:?}"
                            );
                        });
                    })
                    .join()
                    .unwrap();
            });
        }
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for CarriedWriteCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_carried_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            for seed in 0..3 {
                Self::insert(&db, &format!("seed{seed}")).await;
            }
            let db = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            );
            let probes = omnigraph::instrumentation::QueryIoProbes::default();
            {
                let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let writer = db.clone();
                let _overtake = omnigraph::seams::catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE
                    .observe(move || {
                        if fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
                            return;
                        }
                        omnigraph_dst::cost::set_label("_carried_optimize");
                        Self::optimize_beside(writer.clone());
                        omnigraph_dst::cost::set_label("CarriedInsert");
                    });
                omnigraph_dst::cost::set_label("CarriedInsert");
                omnigraph::instrumentation::with_query_io_probes(
                    probes.clone(),
                    Self::insert(&db, "carried"),
                )
                .await;
            }
            omnigraph_dst::cost::set_label("_carried_verify");
            assert_eq!(
                probes
                    .writes_carried_over_row_preserving
                    .load(std::sync::atomic::Ordering::Relaxed),
                1,
                "the insert must be carried over the optimize publication"
            );
            assert_eq!(
                probes
                    .mutation_reprepares
                    .load(std::sync::atomic::Ordering::Relaxed),
                0,
                "the carried insert must not prepare again"
            );
            for seed in 3..6 {
                Self::insert(&db, &format!("seed{seed}")).await;
            }
            db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
                .await
                .unwrap();
            let db = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            );
            omnigraph_dst::cost::set_label("InsertAfterOptimize");
            Self::insert(&db, "plain").await;
            omnigraph_dst::cost::set_label("_carried_verify");
            assert_eq!(count_rows(&db, "node:Person").await, 12);

            // Settle key coverage over the existing compacted fragments and
            // the last append. This rewrite must move actual address-index
            // entries and publish its replacement segment at the graph pin.
            db.ensure_indices_as(None).await.unwrap();
            let before = Self::person_key_index(&db).await;
            omnigraph_dst::cost::set_label("OptimizeWithIndexRemap");
            let report = db
                .optimize_as(None, omnigraph::db::OptimizeRequest::default())
                .await
                .unwrap();
            omnigraph_dst::cost::set_label("_carried_verify");
            assert!(
                report
                    .datasets
                    .iter()
                    .any(|stat| stat.type_key == "node:Person" && stat.fragments_removed > 0)
            );
            assert_ne!(Self::person_key_index(&db).await, before);
        }
    }

    labeled_cost_rows_of(
        format!("shared-memory://dst-carried-write-cost-{replay}"),
        &CarriedWriteCost,
        &[
            "CarriedInsert",
            "InsertAfterOptimize",
            "OptimizeWithIndexRemap",
        ],
    )
}

fn branch_write_cost_rows(replay: &str) -> String {
    struct BranchWriteCost;
    const DETAILS: [(i64, &str); 2] = [
        (3, "BranchListDetailedHistory3"),
        (32, "BranchListDetailedHistory32"),
    ];

    impl BranchWriteCost {
        async fn set_age(db: &Session, age: i64) {
            db.mutate(
                "feature",
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Alice")], &[("$age", age)]),
            )
            .await
            .unwrap();
        }
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for BranchWriteCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_branch_write_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            db.branch_create("feature").await.unwrap();
            Self::set_age(&db, 31).await;
            Self::set_age(&db, 32).await;
            omnigraph_dst::cost::set_label("BranchWrite");
            Self::set_age(&db, 33).await;
            omnigraph_dst::cost::set_label("_branch_write_verify");
            let alice = person_rows_on(&db, "feature")
                .await
                .into_iter()
                .find(|(name, _, _)| name == "Alice")
                .unwrap();
            assert_eq!(alice.1, 33);

            // Policy planning observes an advanced fork and an unchanged
            // child through the already open handle. Deepening the fork's
            // history must leave the cost of reading their origins flat.
            omnigraph_dst::cost::set_label("_branch_details_setup");
            db.branch_create_from(omnigraph::db::ReadTarget::branch("feature"), "nested")
                .await
                .unwrap();
            let mut written = 3;
            for (depth, label) in DETAILS {
                omnigraph_dst::cost::set_label("_branch_details_setup");
                for revision in written..depth {
                    Self::set_age(&db, 31 + revision).await;
                }
                written = depth;
                let reader = Omnigraph::open_read_only_with_storage(
                    &resources.root,
                    resources.adapter.clone(),
                )
                .await
                .unwrap();
                omnigraph_dst::cost::set_label(label);
                let listing = reader.branch_list_detailed(&mut |_| true).await.unwrap();
                omnigraph_dst::cost::set_label("_branch_details_verify");
                assert_eq!(listing.branches, ["main", "feature", "nested"]);
                let [_, feature, nested] = listing.details.as_slice() else {
                    panic!("expected details for every branch");
                };
                assert!(feature.lifetime_id.is_some());
                assert_eq!(nested.from_lifetime_id, feature.lifetime_id);
                assert_eq!(
                    nested.from_commit_id.as_ref().unwrap(),
                    &nested.head.as_ref().unwrap().graph_commit_id
                );
            }
        }
    }

    labeled_cost_rows_of(
        format!("shared-memory://dst-branch-write-cost-{replay}"),
        &BranchWriteCost,
        &["BranchWrite", DETAILS[0].1, DETAILS[1].1],
    )
}

/// The first claim of `main` on a reopened handle, the managed owner's held
/// status, and the cost of refusing cleanup on a different handle.
fn writer_claim_cost_rows(replay: &str) -> String {
    struct WriterClaimCost {
        admission: Option<u64>,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for WriterClaimCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_writer_claim_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            let detached = db.detach();
            let db = Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                .await
                .unwrap();
            let (db, label) = match self.admission {
                Some(generation) => (db.with_writer_admission(generation), "ManagedWriterClaim"),
                None => (db, "WriterClaim"),
            };
            let db = detached.attach(Arc::new(db));
            omnigraph_dst::cost::set_label(label);
            let epoch = db.claim_branch_writer("main").await;
            omnigraph_dst::cost::set_label("_writer_claim_verify");
            assert_eq!(epoch.unwrap(), 1);
            if self.admission.is_some() {
                omnigraph_dst::cost::set_label("ManagedBranchHeld");
                let listing = db.branch_list_detailed(&mut |_| true).await.unwrap();
                assert_eq!(listing.details.len(), 1);
                let main = &listing.details[0];
                assert_eq!(main.name, "main");
                assert_eq!(main.writer_epoch, 1);
                assert!(main.held);

                // Isolate the authority check from the cost of opening the graph.
                omnigraph_dst::cost::set_label("_cleanup_setup");
                let unadmitted =
                    Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                        .await
                        .unwrap();
                omnigraph_dst::cost::set_label("FencedCleanup");
                let refused = unadmitted
                    .cleanup_as(
                        omnigraph::db::CleanupPolicyOptions {
                            keep_versions: Some(1),
                            older_than: None,
                        },
                        None,
                    )
                    .await
                    .expect_err("an unadmitted cleanup must refuse before its first delete");
                let omnigraph::error::OmniError::Manifest(error) =
                    refused.into_completion_evidence().0
                else {
                    panic!("expected a manifest refusal");
                };
                assert!(
                    matches!(
                        error.details,
                        Some(
                            omnigraph::error::ManifestConflictDetails::WriterAdmissionSuperseded {
                                current: 1,
                                admission: None,
                                current_admission: 1,
                                ..
                            }
                        )
                    ),
                    "{error:?}"
                );
                for label in ["CleanupReleaseChanged", "CleanupReleaseUnchanged"] {
                    omnigraph_dst::cost::set_label(label);
                    let rows = db
                        .cleanup_as(
                            omnigraph::db::CleanupPolicyOptions {
                                keep_versions: Some(1),
                                older_than: None,
                            },
                            None,
                        )
                        .await
                        .unwrap();
                    assert!(
                        rows.iter().all(|row| row.error.is_none()),
                        "{label}: {rows:?}"
                    );
                }
                omnigraph_dst::cost::set_label("_historical_fork_setup");
                let retained = db.resolve_snapshot("main").await.unwrap();
                omnigraph_dst::cost::set_label("ForkFromRetainedCommit");
                db.branch_create_from(retained, "from-retained")
                    .await
                    .unwrap();
                omnigraph_dst::cost::set_label("_writer_claim_verify");
            }
        }
    }

    let mut rows = labeled_cost_rows(
        format!("shared-memory://dst-writer-claim-cost-{replay}"),
        &WriterClaimCost { admission: None },
        "WriterClaim",
    );
    rows.push_str(&measured_cost_rows(
        format!("shared-memory://dst-managed-claim-cost-{replay}"),
        &WriterClaimCost { admission: Some(1) },
        [
            ("ManagedWriterClaim", "l.get"),
            ("ManagedBranchHeld", "l.get"),
            ("FencedCleanup", "l.list"),
            ("CleanupReleaseChanged", "l.put"),
            ("CleanupReleaseUnchanged", "l.list"),
            ("ForkFromRetainedCommit", "l.put"),
        ],
    ));
    rows
}

/// A graph diff's first page and its continuation on a reopened handle, for
/// the two-point form spelled by branch names and by published commit ids,
/// and for the branch form, beside one and nine idle branches. A
/// continuation resolves its sides again and opens each token commit through
/// what reached it, so its rows equal at both sizes and read no more than its
/// first page. A side spelled as a commit id walks the lineage of the branch
/// it was published on; resolving the id on the first page still reads every
/// live branch, so only that page's rows grow with the idle branches.
fn diff_cost_rows(replay: &str) -> String {
    use omnigraph::changes::{ChangeFeedScope, GraphDiffRequest, GraphDiffSides};

    #[derive(Clone, Copy)]
    enum Sides {
        BranchNames,
        CommitIds,
        BranchForm,
    }

    struct DiffCost {
        sides: Sides,
        idle: u64,
        first: &'static str,
        next: &'static str,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for DiffCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_diff_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            db.branch_create("feature").await.unwrap();
            for (name, age) in [("Alice", 31), ("Bob", 26)] {
                db.mutate(
                    "feature",
                    MUTATION_QUERIES,
                    "set_age",
                    &mixed_params(&[("$name", name)], &[("$age", age)]),
                )
                .await
                .unwrap();
            }
            for i in 0..self.idle {
                db.branch_create(&format!("idle{i}")).await.unwrap();
            }
            let head = async |branch: &str| {
                db.list_commits(Some(branch)).await.unwrap()[0]
                    .graph_commit_id
                    .clone()
            };
            let (main_head, feature_head) = (head("main").await, head("feature").await);
            let detached = db.detach();
            let db = detached.attach(Arc::new(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            ));
            let sides = match self.sides {
                Sides::BranchNames => GraphDiffSides::Between {
                    from: "main".to_string(),
                    to: "feature".to_string(),
                },
                Sides::CommitIds => GraphDiffSides::Between {
                    from: main_head,
                    to: feature_head,
                },
                Sides::BranchForm => GraphDiffSides::Branch {
                    source: "feature".to_string(),
                    target: "main".to_string(),
                },
            };
            let request = |page_token: Option<String>| GraphDiffRequest {
                sides: sides.clone(),
                scope: ChangeFeedScope::default(),
                page_token,
                max_changes: Some(1),
                max_bytes: None,
            };
            omnigraph_dst::cost::set_label(self.first);
            let first = db.diff_page(&request(None)).await.unwrap();
            omnigraph_dst::cost::set_label(self.next);
            let next = db
                .diff_page(&request(first.next_page_token.clone()))
                .await
                .unwrap();
            omnigraph_dst::cost::set_label("_diff_verify");
            assert_eq!(first.changes.len(), 1);
            assert_eq!(next.changes.len(), 1);
            assert_eq!(next.to_commit_id, first.to_commit_id);
            assert!(next.next_page_token.is_none());
        }
    }

    let mut rows = String::new();
    for (sides, idle, first, next) in [
        (
            Sides::BranchNames,
            1,
            "DiffPageIdle1",
            "DiffContinuationIdle1",
        ),
        (
            Sides::BranchNames,
            9,
            "DiffPageIdle9",
            "DiffContinuationIdle9",
        ),
        (
            Sides::CommitIds,
            1,
            "CommitIdDiffPageIdle1",
            "CommitIdDiffContinuationIdle1",
        ),
        (
            Sides::CommitIds,
            9,
            "CommitIdDiffPageIdle9",
            "CommitIdDiffContinuationIdle9",
        ),
        (
            Sides::BranchForm,
            1,
            "BranchDiffPageIdle1",
            "BranchDiffContinuationIdle1",
        ),
        (
            Sides::BranchForm,
            9,
            "BranchDiffPageIdle9",
            "BranchDiffContinuationIdle9",
        ),
    ] {
        rows.push_str(&labeled_cost_rows_of(
            format!("shared-memory://dst-diff-cost-{replay}-{first}"),
            &DiffCost {
                sides,
                idle,
                first,
                next,
            },
            &[first, next],
        ));
    }
    rows
}

/// One page of `main`'s commit list on a reopened handle, after `publishes`
/// commits under a 2048-byte history release, so most of them sit in
/// `__history`. The newest page starts at the head; the oldest continues from
/// a token to the root and reads the extents its own commits occupy, so its
/// rows match at both depths while the history above it triples.
fn commit_list_cost_rows(replay: &str) -> String {
    struct CommitListCost {
        publishes: u64,
        oldest: bool,
        label: &'static str,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for CommitListCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            const PAGE: usize = 4;
            omnigraph_dst::cost::set_label("_commit_list_setup");
            let settings = SessionSettings::default()
                .with("history_release_bytes", "2048")
                .unwrap();
            let db = Session::from_defaults(
                Arc::new(
                    Omnigraph::init_with_storage(
                        &resources.root,
                        TEST_SCHEMA,
                        resources.adapter.clone(),
                        InitOptions::default(),
                    )
                    .await
                    .unwrap(),
                ),
                settings,
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            for revision in 0..self.publishes {
                db.mutate(
                    "main",
                    MUTATION_QUERIES,
                    "set_age",
                    &mixed_params(
                        &[("$name", "Bob")],
                        &[("$age", 26 + i64::try_from(revision % 2).unwrap())],
                    ),
                )
                .await
                .unwrap();
            }
            let listed = db.list_commits(None).await.unwrap();
            let mut token = None;
            let mut oldest_token = None;
            loop {
                let page = db
                    .list_commits_page(None, token.as_deref(), Some(PAGE))
                    .await
                    .unwrap();
                match page.next_page_token {
                    Some(next) => {
                        oldest_token = Some(next.clone());
                        token = Some(next);
                    }
                    None => break,
                }
            }
            let start = if self.oldest {
                Some(oldest_token.expect("more than one page"))
            } else {
                None
            };
            let detached = db.detach();
            let db = detached.attach(Arc::new(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            ));
            omnigraph_dst::cost::set_label(self.label);
            let page = db
                .list_commits_page(None, start.as_deref(), Some(PAGE))
                .await
                .unwrap();
            omnigraph_dst::cost::set_label("_commit_list_verify");
            if self.oldest {
                assert!(page.next_page_token.is_none());
                assert_eq!(page.commits.last(), listed.last());
            } else {
                assert_eq!(page.commits, listed[..PAGE]);
            }
        }
    }

    let mut rows = String::new();
    for (publishes, oldest, label) in [
        (12, false, "CommitListNewestPage12"),
        (12, true, "CommitListOldestPage12"),
        (36, false, "CommitListNewestPage36"),
        (36, true, "CommitListOldestPage36"),
    ] {
        rows.push_str(&labeled_cost_rows(
            format!("shared-memory://dst-commit-list-cost-{replay}-{label}"),
            &CommitListCost {
                publishes,
                oldest,
                label,
            },
            label,
        ));
    }
    rows
}

/// The public overwrite route under two captured writer-buffer targets. The
/// staged-table owner proves the native page layout; these rows pin storage
/// actions without claiming that smaller pages always cost fewer requests.
fn writer_buffer_cost_rows(replay: &str) -> String {
    struct WriterBufferCost {
        bytes: u64,
        label: &'static str,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for WriterBufferCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            use arrow_array::{Int32Array, StringArray};

            omnigraph_dst::cost::set_label("_writer_buffer_setup");
            // Match the asymmetric 32-column shape of the staged overwrite
            // owner: one hot string column and many tiny scalar columns.
            let cold_fields = (0..29)
                .map(|field| format!("c{field}: I32"))
                .collect::<Vec<_>>()
                .join(" ");
            let schema = format!("node Wide {{ age: I32 payload: String {cold_fields} }}");
            let payload = "x".repeat(12 * 1024);
            let record = |age: i32| {
                let mut data = serde_json::Map::new();
                data.insert("age".into(), serde_json::json!(age));
                data.insert("payload".into(), serde_json::json!(&payload));
                for field in 0..29 {
                    data.insert(format!("c{field}"), serde_json::json!(age * 100 + field));
                }
                serde_json::json!({"type": "Wide", "id": format!("row-{age}"), "data": data})
                    .to_string()
            };
            let input = (0..3).map(record).collect::<Vec<_>>().join("\n");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    &schema,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(&record(9), LoadMode::Overwrite)
                .await
                .unwrap();
            drop(db);
            let settings = SessionSettings::default()
                .with("write_max_bytes", &self.bytes.to_string())
                .unwrap();
            let db = Session::from_defaults(
                Arc::new(
                    Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                        .await
                        .unwrap(),
                ),
                settings,
            );
            omnigraph_dst::cost::set_label(self.label);
            let loaded = db.load_jsonl(&input, LoadMode::Overwrite).await;
            omnigraph_dst::cost::set_label("_writer_buffer_verify");
            assert_eq!(loaded.unwrap().nodes_loaded["Wide"], 3);
            let batches = read_table(&db, "node:Wide").await;
            let mut ages = Vec::new();
            for batch in batches {
                let age = batch["age"].as_any().downcast_ref::<Int32Array>().unwrap();
                let written = batch["payload"]
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    ages.push(age.value(row));
                    assert_eq!(written.value(row), payload);
                    for field in 0..29 {
                        let cold = batch
                            .column_by_name(&format!("c{field}"))
                            .unwrap()
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap();
                        assert_eq!(cold.value(row), age.value(row) * 100 + field);
                    }
                }
            }
            ages.sort_unstable();
            assert_eq!(ages, [0, 1, 2]);
        }
    }

    let mut rows = String::new();
    for (bytes, label) in [
        (128 * 1024, "OverwriteWriter128KiB"),
        (32 * 1024 * 1024, "OverwriteWriter32MiB"),
    ] {
        rows.push_str(&labeled_cost_rows(
            format!("shared-memory://dst-writer-buffer-cost-{replay}-{label}"),
            &WriterBufferCost { bytes, label },
            label,
        ));
    }
    rows
}

/// A `load csv` overwrite on a reopened handle, one label per `removal` the
/// planner decides: `scan` (populated, referenced node target), `none`
/// (unreferenced node target), `none` on an empty referenced target (guard count).
fn overwrite_removal_cost_rows(replay: &str) -> String {
    struct OverwriteRemovalCost;

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage>
        for OverwriteRemovalCost
    {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            use omnigraph::loader::CsvLoadRequest;
            use omnigraph_compiler::query::file::LoadTarget;

            omnigraph_dst::cost::set_label("_overwrite_removal_setup");
            let schema = "node Person { id: String @key } \
                          node Note { id: String @key } \
                          node Doc { id: String @key } \
                          edge Knows: Person -> Person \
                          edge Cites: Doc -> Doc";
            let seed = [
                r#"{"type":"Person","data":{"id":"p1"}}"#,
                r#"{"type":"Person","data":{"id":"p2"}}"#,
                r#"{"type":"Person","data":{"id":"p3"}}"#,
                r#"{"edge":"Knows","from":"p1","to":"p2","data":{}}"#,
                r#"{"type":"Note","data":{"id":"n1"}}"#,
                r#"{"type":"Note","data":{"id":"n2"}}"#,
            ]
            .join("\n");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    schema,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();
            drop(db);

            let slug: String = resources
                .root
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect();
            let dir = std::env::temp_dir().join(format!("omnigraph-dst-{slug}"));
            std::fs::create_dir_all(&dir).unwrap();
            let dir = dir.canonicalize().unwrap();
            for (name, text) in [
                ("people.csv", "id\np1\np2\np3\n"),
                ("notes.csv", "id\nn9\n"),
                ("docs.csv", "id\nd1\n"),
            ] {
                std::fs::write(dir.join(name), text).unwrap();
            }
            let base_url = format!("file://{}/", dir.to_str().unwrap().trim_end_matches('/'));
            let policy = omnigraph::ExternalBlobPolicy::allow(vec![
                omnigraph::ExternalBlobBase::new(
                    &base_url,
                    omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
                )
                .unwrap(),
            ])
            .unwrap();
            let db = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap()
                    .with_external_blob_policy(policy)
                    .unwrap(),
            );
            let request = |file: &str, target: &str| CsvLoadRequest {
                source: format!("{base_url}{file}"),
                target: LoadTarget::Node(target.to_string()),
                mode: LoadMode::Overwrite,
                delimiter: b',',
                header: true,
                columns: None,
            };
            let removal = |receipt: &omnigraph::loader::LoadReceipt| {
                receipt.plan.as_ref().unwrap().to_value()["physical_plan"]["inputs"][0]["removal"]
                    .as_str()
                    .unwrap()
                    .to_string()
            };

            omnigraph_dst::cost::set_label("OverwriteRemovalScan");
            let people = db
                .load_csv_as_with_receipt("main", &request("people.csv", "Person"), None)
                .await;
            omnigraph_dst::cost::set_label("_overwrite_removal_verify");
            let people = people.unwrap();
            assert_eq!(removal(&people), "scan");
            assert_eq!(people.result.nodes_loaded["Person"], 3);

            omnigraph_dst::cost::set_label("OverwriteRemovalNone");
            let notes = db
                .load_csv_as_with_receipt("main", &request("notes.csv", "Note"), None)
                .await;
            omnigraph_dst::cost::set_label("_overwrite_removal_verify");
            let notes = notes.unwrap();
            assert_eq!(removal(&notes), "none");
            assert_eq!(notes.result.nodes_loaded["Note"], 1);

            omnigraph_dst::cost::set_label("OverwriteRemovalNoneEmptyTarget");
            let docs = db
                .load_csv_as_with_receipt("main", &request("docs.csv", "Doc"), None)
                .await;
            omnigraph_dst::cost::set_label("_overwrite_removal_verify");
            let docs = docs.unwrap();
            assert_eq!(removal(&docs), "none");
            assert_eq!(docs.result.nodes_loaded["Doc"], 1);
            assert_eq!(count_rows(&db, "node:Person").await, 3);
            assert_eq!(count_rows(&db, "node:Note").await, 1);
            assert_eq!(count_rows(&db, "node:Doc").await, 1);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    labeled_cost_rows_of(
        format!("shared-memory://dst-overwrite-removal-cost-{replay}"),
        &OverwriteRemovalCost,
        &[
            "OverwriteRemovalScan",
            "OverwriteRemovalNone",
            "OverwriteRemovalNoneEmptyTarget",
        ],
    )
}

/// A node removal's read of the edges touching its removed ids
/// (`validate::RemovalEdgeReads`), on a reopened handle, for a delete's
/// cascade and an overwrite's retained-edge check. The edge table holds two
/// unindexed fragments, so 4 removed ids push one filter to both (`Probed`),
/// and 8,193 removed ids, more than one filter holds, read both fragments
/// once, whole, and match them in memory (`Matched`) (#1442).
fn removal_edge_read_cost_rows(replay: &str) -> String {
    struct RemovalEdgeReadCost {
        removed: usize,
        overwrite: bool,
        label: &'static str,
    }

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for RemovalEdgeReadCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_removal_edge_read_setup");
            let schema = "node Doc { slug: String @key } edge Link: Doc -> Doc";
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    schema,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            let docs: Vec<String> = std::iter::once("keep".to_string())
                .chain((0..self.removed).map(|i| format!("d{i:05}")))
                .map(|slug| format!(r#"{{"type":"Doc","data":{{"slug":"{slug}"}}}}"#))
                .collect();
            db.load_jsonl(&docs.join("\n"), LoadMode::Overwrite)
                .await
                .unwrap();
            for to in ["keep", "d00000"] {
                db.load_jsonl(
                    &format!(r#"{{"edge":"Link","from":"keep","to":"{to}"}}"#),
                    LoadMode::Insert,
                )
                .await
                .unwrap();
            }
            let detached = db.detach();
            let db = detached.attach(Arc::new(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap(),
            ));

            omnigraph_dst::cost::set_label(self.label);
            if self.overwrite {
                let refused = db
                    .load_jsonl(
                        r#"{"type":"Doc","data":{"slug":"keep"}}"#,
                        LoadMode::Overwrite,
                    )
                    .await;
                omnigraph_dst::cost::set_label("_removal_edge_read_verify");
                let refused = refused.expect_err("Link(keep->d00000) is retained");
                assert!(
                    refused.to_string().contains("'d00000' not found"),
                    "{refused}"
                );
                assert_eq!(count_rows(&db, "node:Doc").await, self.removed + 1);
            } else {
                let result = db
                    .mutate(
                        "main",
                        r#"query drop_docs() { match { $d: Doc, $d.slug != "keep" }  delete $d }"#,
                        "drop_docs",
                        &mixed_params(&[], &[]),
                    )
                    .await;
                omnigraph_dst::cost::set_label("_removal_edge_read_verify");
                let result = result.unwrap();
                assert_eq!(result.affected_nodes, self.removed);
                assert_eq!(result.affected_edges, 1);
                assert_eq!(count_rows(&db, "edge:Link").await, 1);
            }
        }
    }

    let mut rows = String::new();
    for (removed, overwrite, label) in [
        (4, false, "RemovalCascadeProbed"),
        (8_193, false, "RemovalCascadeMatched"),
        (4, true, "RemovalOverwriteProbed"),
        (8_193, true, "RemovalOverwriteMatched"),
    ] {
        rows.push_str(&labeled_cost_rows(
            format!("shared-memory://dst-removal-edge-read-cost-{replay}-{label}"),
            &RemovalEdgeReadCost {
                removed,
                overwrite,
                label,
            },
            label,
        ));
    }
    rows
}

/// An edge `load csv` overwrite on a reopened handle, one label per `probe`
/// the planner decides: `swept` (one integer-keyed type at both endpoints,
/// one set read beside the parse) and `judged` (a text key, after the drain).
fn endpoint_probe_cost_rows(replay: &str) -> String {
    struct EndpointProbeCost;

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for EndpointProbeCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            use omnigraph::loader::CsvLoadRequest;
            use omnigraph_compiler::query::file::LoadTarget;

            omnigraph_dst::cost::set_label("_endpoint_probe_setup");
            let schema = "node Account { id: I64 @key } \
                          node Person { id: String @key } \
                          edge Pays: Account -> Account \
                          edge Knows: Person -> Person";
            let seed = [
                r#"{"type":"Account","data":{"id":1}}"#,
                r#"{"type":"Account","data":{"id":2}}"#,
                r#"{"type":"Account","data":{"id":3}}"#,
                r#"{"type":"Person","data":{"id":"p1"}}"#,
                r#"{"type":"Person","data":{"id":"p2"}}"#,
            ]
            .join("\n");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    schema,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();
            drop(db);

            let slug: String = resources
                .root
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect();
            let dir = std::env::temp_dir().join(format!("omnigraph-dst-{slug}"));
            std::fs::create_dir_all(&dir).unwrap();
            let dir = dir.canonicalize().unwrap();
            for (name, text) in [
                ("pays.csv", "from,to\n1,2\n2,3\n"),
                ("knows.csv", "from,to\np1,p2\n"),
            ] {
                std::fs::write(dir.join(name), text).unwrap();
            }
            let base_url = format!("file://{}/", dir.to_str().unwrap().trim_end_matches('/'));
            let policy = omnigraph::ExternalBlobPolicy::allow(vec![
                omnigraph::ExternalBlobBase::new(
                    &base_url,
                    omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
                )
                .unwrap(),
            ])
            .unwrap();
            let db = session(
                Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                    .await
                    .unwrap()
                    .with_external_blob_policy(policy)
                    .unwrap(),
            );
            let request = |file: &str, target: &str| CsvLoadRequest {
                source: format!("{base_url}{file}"),
                target: LoadTarget::Edge(target.to_string()),
                mode: LoadMode::Overwrite,
                delimiter: b',',
                header: true,
                columns: None,
            };
            let probes = |receipt: &omnigraph::loader::LoadReceipt| -> Vec<String> {
                receipt.plan.as_ref().unwrap().to_value()["physical_plan"]["inputs"][0]["checks"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|check| check["check"] == "edge_ri")
                    .map(|check| check["probe"].as_str().unwrap().to_string())
                    .collect()
            };

            omnigraph_dst::cost::set_label("EndpointProbeSwept");
            let pays = db
                .load_csv_as_with_receipt("main", &request("pays.csv", "Pays"), None)
                .await;
            omnigraph_dst::cost::set_label("_endpoint_probe_verify");
            let pays = pays.unwrap();
            assert_eq!(probes(&pays), ["swept", "swept"]);
            assert_eq!(pays.result.edges_loaded["Pays"], 2);

            omnigraph_dst::cost::set_label("EndpointProbeJudged");
            let knows = db
                .load_csv_as_with_receipt("main", &request("knows.csv", "Knows"), None)
                .await;
            omnigraph_dst::cost::set_label("_endpoint_probe_verify");
            let knows = knows.unwrap();
            assert_eq!(probes(&knows), ["judged", "judged"]);
            assert_eq!(knows.result.edges_loaded["Knows"], 1);
            assert_eq!(count_rows(&db, "edge:Pays").await, 2);
            assert_eq!(count_rows(&db, "edge:Knows").await, 1);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    labeled_cost_rows_of(
        format!("shared-memory://dst-endpoint-probe-cost-{replay}"),
        &EndpointProbeCost,
        &["EndpointProbeSwept", "EndpointProbeJudged"],
    )
}

/// Two inserts on the branch `review` of a fresh handle, each run twice. With
/// a base: refused while the request names none, created and written, then
/// written. Without one: `branch create`, then the same two writes.
fn mutation_base_cost_rows(replay: &str) -> String {
    struct MutationBaseCost {
        with_base: bool,
    }
    const WITH_BASE: [&str; 3] = [
        "MutateMissingBranch",
        "MutateCreatesBranch",
        "MutateWithBaseOnLiveBranch",
    ];
    const WITHOUT: [&str; 3] = [
        "BranchCreateBeforeWrite",
        "WriteAfterBranchCreate",
        "SecondWriteAfterBranchCreate",
    ];

    impl omnigraph_dst::UniverseScenario<omnigraph_dst::memory::MemoryStorage> for MutationBaseCost {
        type Output = ();

        async fn run(
            &self,
            resources: &mut omnigraph_dst::memory::MemoryStorage,
            _workload_seed: u64,
        ) {
            omnigraph_dst::cost::set_label("_mutation_base_setup");
            let db = session(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            let person = |name: &str| mixed_params(&[("$name", name)], &[("$age", 30)]);
            let labels = if self.with_base { WITH_BASE } else { WITHOUT };

            omnigraph_dst::cost::set_label(labels[0]);
            if self.with_base {
                let refused = db
                    .mutate("review", MUTATION_QUERIES, "insert_person", &person("Zoe"))
                    .await;
                omnigraph_dst::cost::set_label("_mutation_base_verify");
                assert_eq!(refused.unwrap_err().missing_branch(), Some("review"));
            } else {
                db.branch_create_from(omnigraph::db::ReadTarget::branch("main"), "review")
                    .await
                    .unwrap();
            }

            for (label, name, first) in [(labels[1], "Zoe", true), (labels[2], "Yan", false)] {
                omnigraph_dst::cost::set_label(label);
                let written = if self.with_base {
                    db.mutate_as_with_base_receipt(
                        Some("review"),
                        "main",
                        MUTATION_QUERIES,
                        "insert_person",
                        &person(name),
                        None,
                        None,
                    )
                    .await
                } else {
                    db.mutate_with_receipt(
                        "review",
                        MUTATION_QUERIES,
                        "insert_person",
                        &person(name),
                    )
                    .await
                };
                omnigraph_dst::cost::set_label("_mutation_base_verify");
                assert_eq!(
                    written.unwrap().branch_created,
                    self.with_base && first,
                    "{label}"
                );
            }
        }
    }

    let mut rows = labeled_cost_rows_of(
        format!("shared-memory://dst-mutation-base-cost-{replay}"),
        &MutationBaseCost { with_base: true },
        &WITH_BASE,
    );
    rows.push_str(&labeled_cost_rows_of(
        format!("shared-memory://dst-mutation-without-base-cost-{replay}"),
        &MutationBaseCost { with_base: false },
        &WITHOUT,
    ));
    rows
}

fn direct_graph_admission_cost_rows(replay: &str) -> String {
    use omnigraph_cluster::{
        DeploymentCaller, DeploymentLookup, DirectGraphAdmissions, apply_deployment,
    };
    use omnigraph_storage::simulated_bucket::{Provider, SimulatedBucket};
    use omnigraph_storage::{CapturedStorageBinding, StorageDestination};

    let bucket_name = format!("dst-direct-graph-admission-{replay}");
    let bucket = SimulatedBucket::with_request_observer(
        Provider::S3,
        Some(omnigraph_dst::cost::cluster_request),
    );
    let _name = bucket.answer_to(&[&bucket_name]).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        // Install an actual applied ledger. Admission opens no graph datasets.
        let root = format!("s3://{bucket_name}/cluster");
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("people.pg"),
            "node Person {\n  name: String @key\n}\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("cluster.yaml"),
            format!("version: 1\nstorage: {root}\ngraphs:\n  people:\n    schema: people.pg\n"),
        )
        .unwrap();
        let applied = apply_deployment(
            dir.path(),
            None,
            &DeploymentCaller::storage_owner(None),
            |_, _, _| {},
        )
        .await
        .unwrap();
        let DeploymentLookup::Complete { result } = applied else {
            panic!("fixture deployment did not complete");
        };
        assert!(result.converged);
        let uri = omnigraph_cluster::resolve_graph_storage_uri(&root, "people")
            .await
            .unwrap();
        if let Some(lock) = omnigraph_cluster::deployment_status(
            &root,
            None,
            &DeploymentCaller::storage_owner(None),
        )
        .await
        .unwrap()
        .lock_id
        {
            omnigraph_cluster::force_unlock_storage_root(&root, &lock)
                .await
                .unwrap();
        }
        // Activation takes roots and contracts from a single applied revision.
        // Each newly opened engine validates its physical root before claiming.
        let serving = omnigraph_cluster::acquire_cluster_admission(
            &root,
            omnigraph_cluster::ClusterAdmissionPurpose::Serve,
        )
        .await
        .unwrap()
        .unwrap();
        let db = Omnigraph::open_with_io_scope(&uri, serving.io_scope().unwrap())
            .await
            .unwrap();
        let calls = omnigraph_dst::cost::arm_with_paths();
        omnigraph_dst::cost::set_label("ServingActivationSnapshot");
        let (snapshot, contracts) = serving
            .activation_snapshot(result.result_revision, &["people".into()])
            .await
            .unwrap();
        assert_eq!(snapshot.graphs[0].root.to_str(), Some(uri.as_str()));
        assert_eq!(contracts["people"], db.schema_contract_digest());
        omnigraph_dst::cost::set_label("ServingGraphBinding");
        let db = serving.bind_graph(db).await.unwrap();
        assert_eq!(db.writer_admission(), Some(serving.writer_generation()));
        for label in ["ServingActivationSnapshot", "ServingGraphBinding"] {
            let reads = calls
                .path_log()
                .into_iter()
                .filter(|(call_label, verb, path)| {
                    call_label == label
                        && *verb == "a.get"
                        && path == "cluster/__cluster/state.json"
                })
                .count();
            assert_eq!(reads, 1, "{label} state reads");
        }
        let mut rows = calls.render_calls();
        omnigraph_dst::cost::disarm();
        drop(db);
        let serving_lock_id = serving.lock_id().to_owned();
        serving.release_after_settlement().await.unwrap();
        // The direct-admission cost row starts with no lock object. Remove
        // only this simulated fixture's successfully released serving lock.
        let storage = omnigraph_storage::storage_for_uri(&root).unwrap();
        let lock = format!("{root}/{}", omnigraph_cluster::CLUSTER_LOCK_FILE);
        let released: serde_json::Value =
            serde_json::from_str(&storage.read_text(&lock).await.unwrap()).unwrap();
        assert_eq!(released["lock_id"], serving_lock_id);
        assert!(released["release_id"].is_string());
        storage.delete(&lock).await.unwrap();

        let binding = CapturedStorageBinding::capture(
            &uri,
            &StorageDestination::S3 {
                region: "us-east-1".into(),
                endpoint: None,
                virtual_hosted_style: false,
            },
        )
        .unwrap();
        let mut command = DirectGraphAdmissions::default();
        let ledger = omnigraph_dst::cost::arm_with_paths();
        for (label, fresh) in [
            ("DirectGraphAdmission", true),
            ("DirectGraphAdmissionReuse", false),
        ] {
            omnigraph_dst::cost::set_label(label);
            let root = omnigraph_cluster::cluster_root_for_graph_binding(&binding)
                .await
                .unwrap()
                .unwrap();
            let (owner, acquired) = command.acquire(&binding, &root).await.unwrap();
            assert_eq!(acquired, fresh);
            assert!(owner.graph_policy(binding.uri()).await.unwrap().is_none());
            let stamps = ledger
                .path_log()
                .into_iter()
                .filter(|(call_label, verb, path)| {
                    call_label == label
                        && *verb == "a.cas"
                        && path == "cluster/__cluster/state.json"
                })
                .count();
            assert_eq!(stamps, usize::from(fresh), "{label} ledger stamp PUTs");
        }
        rows.push_str(&ledger.render_calls());
        omnigraph_dst::cost::disarm();
        rows
    })
}

/// Storage calls per op kind plus reopened merge-history, branch-write, diff,
/// commit-list and overwrite scenarios, replayed identically and compared with
/// `cost_table.txt` (DST_REGEN_COSTS=1 to regen).
#[test]
#[serial]
fn dst_bench_cost_count_golden() {
    let _s = omnigraph::seams::FailScenario::setup();
    let sc = Scenario {
        seed: 7,
        ops: 30,
        ..Default::default()
    };
    let ledger = omnigraph_dst::cost::arm();
    let _ = run_universe("shared-memory://dst-bench-cost-a", &sc);
    let mut table = ledger.render_calls();
    let full = ledger.render();
    omnigraph_dst::cost::disarm();
    table.push_str(&merge_history_cost_rows("a"));
    table.push_str(&commit_changes_cost_rows("a"));
    table.push_str(&branch_write_cost_rows("a"));
    table.push_str(&diff_cost_rows("a"));
    table.push_str(&commit_list_cost_rows("a"));
    table.push_str(&writer_buffer_cost_rows("a"));
    table.push_str(&overwrite_removal_cost_rows("a"));
    table.push_str(&endpoint_probe_cost_rows("a"));
    table.push_str(&removal_edge_read_cost_rows("a"));
    table.push_str(&warm_read_cost_rows("a"));
    table.push_str(&graph_index_retention_cost_rows("a"));
    table.push_str(&update_patch_cost_rows("a"));
    table.push_str(&selected_update_cost_rows("a"));
    table.push_str(&keyed_write_table_size_cost_rows("a"));
    table.push_str(&boolean_text_filter_cost_rows("a"));
    table.push_str(&nearest_cost_rows("a"));
    table.push_str(&ranking_read_cost_rows("a"));
    table.push_str(&exists_block_cost_rows("a"));
    table.push_str(&vector_index_recovery_cost_rows("a"));
    table.push_str(&carried_write_cost_rows("a"));
    table.push_str(&writer_claim_cost_rows("a"));
    table.push_str(&analyzer_redeclaration_cost_rows("a"));
    table.push_str(&scalar_index_kind_cost_rows("a"));
    table.push_str(&direct_graph_admission_cost_rows("a"));
    table.push_str(&mutation_base_cost_rows("a"));
    let ledger2 = omnigraph_dst::cost::arm();
    let _ = run_universe("shared-memory://dst-bench-cost-b", &sc);
    let mut table2 = ledger2.render_calls();
    omnigraph_dst::cost::disarm();
    table2.push_str(&merge_history_cost_rows("b"));
    table2.push_str(&commit_changes_cost_rows("b"));
    table2.push_str(&branch_write_cost_rows("b"));
    table2.push_str(&diff_cost_rows("b"));
    table2.push_str(&commit_list_cost_rows("b"));
    table2.push_str(&writer_buffer_cost_rows("b"));
    table2.push_str(&overwrite_removal_cost_rows("b"));
    table2.push_str(&endpoint_probe_cost_rows("b"));
    table2.push_str(&removal_edge_read_cost_rows("b"));
    table2.push_str(&warm_read_cost_rows("b"));
    table2.push_str(&graph_index_retention_cost_rows("b"));
    table2.push_str(&update_patch_cost_rows("b"));
    table2.push_str(&selected_update_cost_rows("b"));
    table2.push_str(&keyed_write_table_size_cost_rows("b"));
    table2.push_str(&boolean_text_filter_cost_rows("b"));
    table2.push_str(&nearest_cost_rows("b"));
    table2.push_str(&ranking_read_cost_rows("b"));
    table2.push_str(&exists_block_cost_rows("b"));
    table2.push_str(&vector_index_recovery_cost_rows("b"));
    table2.push_str(&carried_write_cost_rows("b"));
    table2.push_str(&writer_claim_cost_rows("b"));
    table2.push_str(&analyzer_redeclaration_cost_rows("b"));
    table2.push_str(&scalar_index_kind_cost_rows("b"));
    table2.push_str(&direct_graph_admission_cost_rows("b"));
    table2.push_str(&mutation_base_cost_rows("b"));
    assert_eq!(
        table, table2,
        "the counting pass must replay identically before any golden claim"
    );
    println!("full table (bytes informational, timestamp-varint wobble):\n{full}");
    let crate_golden = concat!(env!("CARGO_MANIFEST_DIR"), "/cost_table.txt");
    if std::env::var("DST_REGEN_COSTS").is_ok() {
        std::fs::write(crate_golden, &table).expect("write crate cost golden");
        println!("cost golden regenerated");
        return;
    }
    let golden = std::fs::read_to_string(crate_golden)
        .expect("crate cost golden missing — regen with DST_REGEN_COSTS=1");
    assert_eq!(
        table, golden,
        "COST REGRESSION: the per-op storage-action table drifted from the \
         golden — every changed line is a named cost change; review, then \
         regen deliberately with DST_REGEN_COSTS=1"
    );
}

/// the VIOLATION-TIER CANARY (the corruption axis's last
/// honesty gap): no test had ever proven a corruption-born SILENT wrong
/// answer reddens a channel, and the persisted-tier census measured that Lance
/// has NO checksums on data pages — silent acceptance is structurally
/// possible exactly there. This instrument flips one seeded byte in a
/// Person DATA PAGE read (the `lance_faults` bytes canary, Lance realm)
/// across a (nth-read × offset) grid, reading through a FRESH read-only
/// handle each cell, and classifies every cell:
///   - SILENT-CAUGHT: the read succeeds with WRONG rows and the model
///     differential reds — the canary's purpose, the tier CAN fire and
///     the channel sees it;
///   - DETECTED: the read errors structurally (Arrow/decode) — the
///     detection map fills;
///   - MISS: the corrupted read never fed the answer (cache or dead
///     bytes).
/// Either non-miss outcome closes the honesty gap: silent-caught proves
/// the channel; all-detected proves silent wrong answers do not occur on
/// this surface (structural validation covers it) — recorded, not
/// assumed.
#[test]
#[serial]
#[ignore = "instrument: violation-tier bytes canary — run explicitly"]
fn dst_lance_bytes_canary() {
    omnigraph_dst::lance_faults::install();
    let root = "shared-memory://dst-s11-bytes-canary";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &11_001u64.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("canary runtime");
    runtime.block_on(Box::pin(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(11_002),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(
                root,
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("fixtures");
        drop(db);
        // Ground truth through a clean fresh read-only handle.
        let truth = {
            let ro = Box::pin(Omnigraph::open_read_only_with_storage(
                root,
                storage.clone(),
            ))
            .await
            .expect("truth handle");
            person_rows(&ro).await
        };
        // Person table's data files only (identity dir + /data).
        let target = "0000000000000002-000000000000000b/data";
        let (mut silent, mut detected, mut miss, mut unfired) = (0usize, 0usize, 0usize, 0usize);
        let mut first_silent: Option<String> = None;
        // First contact measured: the whole data file arrives in ONE get
        // (nth >= 1 never fires) and header/metadata offsets are always
        // structurally detected — the silent candidates are the VALUE
        // bytes, so sample offsets across the whole file instead.
        'grid: for nth in 0..1usize {
            for offset_seed in (0..40u64).map(|k| k * 97 + 5) {
                let canary =
                    omnigraph_dst::lance_faults::BytesCanary::new(target, nth, offset_seed);
                omnigraph_dst::lance_faults::set_bytes_canary(Some(canary.clone()));
                let outcome = {
                    let storage = storage.clone();
                    let read = std::panic::AssertUnwindSafe(async move {
                        let ro = Box::pin(Omnigraph::open_read_only_with_storage(root, storage))
                            .await
                            .map_err(|e| format!("open: {e:?}"))?;
                        Ok::<_, String>(person_rows(&ro).await)
                    });
                    futures::FutureExt::catch_unwind(read).await
                };
                omnigraph_dst::lance_faults::set_bytes_canary(None);
                let fired = canary.fired_at();
                let label = match (&outcome, &fired) {
                    (_, None) => {
                        unfired += 1;
                        "unfired (fewer matching reads than nth)".to_string()
                    }
                    (Ok(Ok(rows)), Some((path, off))) => {
                        if *rows != truth {
                            silent += 1;
                            let msg = format!(
                                "SILENT-CAUGHT: wrong rows delivered ({} vs {} truth) after \
                                 byte {off} flip in {path} — the differential REDS",
                                rows.len(),
                                truth.len()
                            );
                            if first_silent.is_none() {
                                first_silent = Some(msg.clone());
                            }
                            msg
                        } else {
                            miss += 1;
                            "MISS: fired but the answer was unaffected".to_string()
                        }
                    }
                    (Ok(Err(e)), Some(_)) => {
                        detected += 1;
                        format!("DETECTED (typed error): {}", &e[..e.len().min(120)])
                    }
                    (Err(p), Some(_)) => {
                        detected += 1;
                        let msg = omnigraph_dst::harness::panic_message(&**p);
                        format!("DETECTED (panic): {}", &msg[..msg.len().min(120)])
                    }
                };
                println!("dst corruption canary [nth={nth} off={offset_seed}]: {label}");
                if silent >= 2 {
                    break 'grid; // proven twice over — enough
                }
            }
        }
        println!(
            "dst corruption canary SUMMARY: silent-caught={silent} detected={detected} miss={miss} \
             unfired={unfired}"
        );
        if let Some(msg) = &first_silent {
            println!("dst corruption canary FIRST SILENT: {msg}");
        }
        assert!(
            silent + detected > 0,
            "the canary never bit — no fired cell affected a read (all \
             miss/unfired); target substring or read path needs rework"
        );
        drop(_clock);
        drop(_ids);
    }));
}

/// READER ABLATION MATRIX for the reborn-branch cache poison.
/// The facts: the seeded universes fail deterministically, the 8-combo
/// ingredient matrix passes, a faithful op-level hand replay passes — so
/// the trigger needs the harness's between-op READ machinery. This matrix
/// re-verifies the baseline red on the CURRENT identity, then removes one
/// reader per cell: a cell that turns GREEN names its reader as the arming
/// one; all-single-cells-red with all-ablated green means the trigger
/// needs a combination. Two faces of the family run: seed 10177 (probe
/// shape, InsertV victim at op 28) and seed 10133 (wide shape, LoadFork
/// victim).
#[test]
#[serial]
#[ignore = "instrument: reborn-branch cache-poison reader ablation — run explicitly"]
fn dst_reborn_branch_cache_poison_reader_ablation() {
    let _s = omnigraph::seams::FailScenario::setup();
    #[allow(clippy::type_complexity)] // (label, knob-mutator) cells
    let cells: [(&str, fn(&mut Scenario)); 14] = [
        ("baseline", |_| {}),
        ("no-verify", |s| s.ablate_verify = true),
        ("no-mode-arms", |s| s.ablate_mode_arms = true),
        ("no-sessions", |s| s.ablate_sessions = true),
        ("no-history", |s| s.ablate_history = true),
        ("no-world-match", |s| s.ablate_world_match = true),
        ("wm-only-at-26", |s| s.world_match_only_at = Some(26)),
        ("wm-only-at-2", |s| s.world_match_only_at = Some(2)),
        ("wm-from-23", |s| s.world_match_from = Some(23)),
        ("wm-from-20", |s| s.world_match_from = Some(20)),
        ("wm-from-14", |s| s.world_match_from = Some(14)),
        ("wm-until-14", |s| s.world_match_until = Some(14)),
        ("wm-until-8", |s| s.world_match_until = Some(8)),
        ("all-ablated", |s| {
            s.ablate_verify = true;
            s.ablate_mode_arms = true;
            s.ablate_sessions = true;
            s.ablate_history = true;
        }),
    ];
    // (seed, probe-shape die_at_write, wide) — the arms the fleet caught
    // them in.
    let faces: [(u64, Option<usize>, bool); 2] =
        [(10_177, Some(usize::MAX), false), (10_133, None, true)];
    for (seed, die, wide) in faces {
        for (label, mutate) in cells {
            let mut sc = Scenario {
                seed,
                ops: 30,
                die_at_write: die,
                wide,
                ..Default::default()
            };
            mutate(&mut sc);
            let root = format!("shared-memory://dst-f9-{seed}-{label}");
            match omnigraph_dst::harness::run_universe_caught(&root, &sc) {
                Ok(_) => println!("dst cache-poison [seed={seed} cell={label}]: GREEN"),
                Err(p) => {
                    let msg = omnigraph_dst::harness::panic_message(p.as_ref());
                    let head: String = msg.chars().take(200).collect();
                    println!("dst cache-poison [seed={seed} cell={label}]: RED: {head}");
                }
            }
        }
    }
}

/// REGRESSION PIN built from the standalone repro: whole-world read
/// passes (branch list + per-branch person and edge traversals) during a
/// branch's first life warm the handle's path-keyed session metadata; a
/// same-name delete + recreate must then accept its first Person write and
/// serve its second-life content. Incarnation-suffixed native refs put each
/// life on its own storage path, so the dead life's cached entries are
/// unreachable by construction. Dedicated big-stack thread: the engine
/// futures overflow the default test-thread stack.
#[test]
#[serial]
fn dst_reborn_branch_cache_poison_standalone_repro() {
    let handle = std::thread::Builder::new()
        .name("dst-reborn-branch-regression".into())
        .stack_size(omnigraph_dst::harness::UNIVERSE_STACK_BYTES)
        .spawn(reborn_branch_cache_poison_body)
        .expect("spawn regression thread");
    if let Err(panic) = handle.join() {
        std::panic::resume_unwind(panic);
    }
}

fn reborn_branch_cache_poison_body() {
    let mut seeds = SplitMix64(9401);
    let runtime_seed = seeds.next_u64();
    let ulid_seed = seeds.next_u64();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("seeded runtime");
    runtime.block_on(Box::pin(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(ulid_seed),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(
                "shared-memory://dst-f9-standalone",
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("load");
        macro_rules! m {
            ($db:expr, $br:expr, $q:expr, $s:expr, $n:expr) => {
                $db.mutate($br, MUTATION_QUERIES, $q, &mixed_params($s, $n))
                    .await
            };
        }
        // The two arming reads: exactly observe_world's surface.
        async fn world_read(db: &Session) {
            let mut names = db.branch_list().await.expect("branch list");
            names.sort();
            for name in names {
                let _ = Box::pin(omnigraph_dst::fixtures::person_rows_on(db, &name)).await;
                let _ = Box::pin(omnigraph_dst::fixtures::knows_pairs_on(db, &name)).await;
            }
        }
        let db = db;
        m!(
            db,
            "main",
            "set_age_v",
            &[("$name", "w5")],
            &[("$age", 70), ("$ver", 1)]
        )
        .expect("op0");
        m!(
            db,
            "main",
            "insert_person",
            &[("$name", "w6")],
            &[("$age", 7)]
        )
        .expect("op1");
        db.branch_create("b0").await.expect("op2");
        world_read(&db).await; // ARMING READ 1 (the universe's op-2 verify)
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .expect("op3");
        m!(
            db,
            "b0",
            "set_age_v",
            &[("$name", "w6")],
            &[("$age", 45), ("$ver", 2)]
        )
        .expect("op4");
        m!(db, "b0", "remove_friendships_from", &[("$from", "w6")], &[]).expect("op5");
        world_read(&db).await; // ARMING READ 2 (the universe's op-5 verify)
        Box::pin(db.branch_merge("b0", "main"))
            .await
            .expect("op6 merge");
        db.ensure_indices_as(None).await.expect("op7");
        db.branch_delete("b0").await.expect("op8");
        m!(
            db,
            "main",
            "remove_friendships_from",
            &[("$from", "w2")],
            &[]
        )
        .expect("op9");
        m!(
            db,
            "main",
            "insert_person_v",
            &[("$name", "w1")],
            &[("$age", 19), ("$ver", 3)]
        )
        .expect("op10");
        m!(
            db,
            "main",
            "set_age_v",
            &[("$name", "w2")],
            &[("$age", 3), ("$ver", 4)]
        )
        .expect("op11");
        m!(
            db,
            "main",
            "add_friend",
            &[("$from", "Charlie"), ("$to", "w6")],
            &[]
        )
        .expect("op12");
        db.ensure_indices_as(None).await.expect("op13");
        m!(
            db,
            "main",
            "insert_person",
            &[("$name", "w1")],
            &[("$age", 52)]
        )
        .expect("op15");
        m!(
            db,
            "main",
            "remove_friendships_from",
            &[("$from", "w3")],
            &[]
        )
        .expect("op16");
        m!(
            db,
            "main",
            "set_age_v",
            &[("$name", "w3")],
            &[("$age", 24), ("$ver", 5)]
        )
        .expect("op18");
        m!(
            db,
            "main",
            "set_age_v",
            &[("$name", "w7")],
            &[("$age", 7), ("$ver", 6)]
        )
        .expect("op19");
        m!(
            db,
            "main",
            "insert_person",
            &[("$name", "w7")],
            &[("$age", 20)]
        )
        .expect("op20");
        db.cleanup_as(
            omnigraph::db::CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            },
            None,
        )
        .await
        .expect("op21");
        m!(
            db,
            "main",
            "set_age_v",
            &[("$name", "w7")],
            &[("$age", 17), ("$ver", 7)]
        )
        .expect("op22");
        m!(
            db,
            "main",
            "set_age_v",
            &[("$name", "w5")],
            &[("$age", 14), ("$ver", 8)]
        )
        .expect("op23");
        db.cleanup_as(
            omnigraph::db::CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            },
            None,
        )
        .await
        .expect("op24");
        db.branch_create("b0").await.expect("op25");
        let empty_merge = Box::pin(db.branch_merge("b0", "main")).await;
        println!(
            "f9 standalone op26 empty merge: {:?}",
            empty_merge.map(|_| "ok")
        );
        m!(
            db,
            "b0",
            "add_friend",
            &[("$from", "w6"), ("$to", "Diana")],
            &[]
        )
        .expect("op27");
        m!(
            db,
            "b0",
            "insert_person_v",
            &[("$name", "w4")],
            &[("$age", 11), ("$ver", 9)]
        )
        .expect(
            "op28: the reborn branch's first Person write must succeed — a failure here \
             is the stale-session-metadata rebirth regression",
        );
        // The silent arm of the same defect: a reborn-branch READ served
        // from first-life metadata misses the second life's writes without
        // erroring. Pin the content, not just the write's success.
        let people = Box::pin(omnigraph_dst::fixtures::person_rows_on(&db, "b0")).await;
        assert!(
            people.contains(&("w4".to_string(), 11, 9)),
            "reborn b0 must serve its second-life insert (w4, 11, 9); got {people:?}"
        );
        let knows = Box::pin(omnigraph_dst::fixtures::knows_pairs_on(&db, "b0")).await;
        assert!(
            knows.contains(&("w6".to_string(), "Diana".to_string())),
            "reborn b0 must serve its second-life edge (w6 -> Diana); got {knows:?}"
        );
    }));
}

/// REGRESSION PIN, second face of the rebirth family (the reader-ablation
/// doc above): seed 10133, wide shape, LoadFork victim — run as a full
/// universe. Keeps the family's non-InsertV face in CI.
#[test]
#[serial]
fn dst_reborn_branch_cache_poison_wide_face_regression() {
    let _s = omnigraph::seams::FailScenario::setup();
    let sc = Scenario {
        seed: 10_133,
        ops: 30,
        die_at_write: None,
        wide: true,
        ..Default::default()
    };
    if let Err(panic) =
        omnigraph_dst::harness::run_universe_caught("shared-memory://dst-f9-10133-regression", &sc)
    {
        let msg = omnigraph_dst::harness::panic_message(panic.as_ref());
        panic!("seed 10133 wide universe must pass post-fix (LoadFork rebirth face): {msg}");
    }
}

/// the minimal-shape probe: the ablation matrix pinned the
/// arming reader to the whole-world BRANCH traversal (reading a branch's
/// not-yet-first-written table through the deferred-fork mapping). Is the
/// minimal repro simply create-branch -> traverse-the-branch -> first
/// write? Cells escalate: (a) fork + read + write; (b) fork + read +
/// write after prior main churn; (c) the b0-second-life shape (fork,
/// write, merge, delete, re-create, READ, write) closest to seed 10177's
/// life. First red = the minimal engine-level repro for the finding.
#[test]
#[serial]
#[ignore = "instrument: reborn-branch cache-poison minimal-shape probe — run explicitly"]
fn dst_reborn_branch_cache_poison_minimal_shape_probe() {
    let root_base = "shared-memory://dst-f9-min";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&9_001u64.to_le_bytes()))
        .build_local(Default::default())
        .expect("probe runtime");
    runtime.block_on(Box::pin(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(9_002),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));

        // EXACTLY observe_world's reads: person traversal + edge traversal
        // on the branch (the query channel — graph index machinery), not a
        // raw snapshot scan.
        async fn read_branch(db: &Session, branch: &str) -> usize {
            let p = Box::pin(omnigraph_dst::fixtures::person_rows_on(db, branch)).await;
            let e = Box::pin(omnigraph_dst::fixtures::knows_pairs_on(db, branch)).await;
            p.len() + e.len()
        }
        async fn insert(db: &Session, branch: &str, name: &str, age: i64) -> String {
            let params = mixed_params(&[("$name", name)], &[("$age", age)]);
            match mutate_on(db, branch, MUTATION_QUERIES, "insert_person", &params).await {
                Ok(_) => "OK".to_string(),
                Err(e) => format!("ERR: {e:?}"),
            }
        }

        // (a) fork -> read -> first write
        {
            let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
            let db = session(
                Omnigraph::init_with_storage(
                    &format!("{root_base}-a"),
                    TEST_SCHEMA,
                    storage,
                    InitOptions::default(),
                )
                .await
                .expect("init a"),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
                .await
                .expect("fixtures a");
            db.branch_create("b0").await.expect("branch a");
            let n = read_branch(&db, "b0").await;
            let v = insert(&db, "b0", "mina", 1).await;
            println!("dst cache-poison min (a) fork->read({n})->write: {v}");
        }
        // (b) prior churn on main, then fork -> read -> first write
        {
            let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
            let db = session(
                Omnigraph::init_with_storage(
                    &format!("{root_base}-b"),
                    TEST_SCHEMA,
                    storage,
                    InitOptions::default(),
                )
                .await
                .expect("init b"),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
                .await
                .expect("fixtures b");
            for i in 0..6 {
                insert(&db, "main", &format!("mc{i}"), i).await;
            }
            db.branch_create("b0").await.expect("branch b");
            let n = read_branch(&db, "b0").await;
            let v = insert(&db, "b0", "minb", 2).await;
            println!("dst cache-poison min (b) churn->fork->read({n})->write: {v}");
        }
        // (c) the second-life shape: fork, write, merge back, delete,
        // re-create, READ the reborn branch, then its first write.
        {
            let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
            let db = session(
                Omnigraph::init_with_storage(
                    &format!("{root_base}-c"),
                    TEST_SCHEMA,
                    storage,
                    InitOptions::default(),
                )
                .await
                .expect("init c"),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
                .await
                .expect("fixtures c");
            db.branch_create("b0").await.expect("branch c1");
            insert(&db, "b0", "life1", 3).await;
            Box::pin(db.branch_merge("b0", "main"))
                .await
                .expect("merge c");
            Box::pin(db.branch_delete("b0")).await.expect("delete c");
            db.branch_create("b0").await.expect("branch c2");
            let n = read_branch(&db, "b0").await;
            let v = insert(&db, "b0", "life2", 4).await;
            println!(
                "dst cache-poison min (c) life1->merge->delete->rebirth->read({n})->write: {v}"
            );
        }

        drop(_clock);
        drop(_ids);
    }));
}

/// Law-8 triage, the deciding probe: what does the engine's ACCEPTED
/// born-on-both merge produce for a PERSON row? Insert the same person
/// (same `@key`, same values) on both fork sides, merge, then count
/// PHYSICAL rows through the raw snapshot scan. Two rows = the born-on-both duplication
/// (edge duplication) widened to node rows under a declared `@key` —
/// engine wrong-accept. One row = the engine resolves equal-content
/// born-on-both exactly as the plain three-way arms predict (the H-A edge
/// rule, since retired entirely by ADR 0044, never applied to persons).
#[test]
#[serial]
#[ignore = "instrument: law-8 deciding probe — run explicitly"]
fn dst_predict_born_on_both_person_probe() {
    let root = "shared-memory://dst-law8-person";
    let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&8_001u64.to_le_bytes()))
        .build_local(Default::default())
        .expect("probe runtime");
    runtime.block_on(Box::pin(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(8_002),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));
        let db = session(
            Omnigraph::init_with_storage(
                root,
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("fixtures");
        db.branch_create("bb").await.expect("branch");
        // Same @key, same values, born on BOTH sides since the fork.
        let params = mixed_params(&[("$name", "bob2")], &[("$age", 41)]);
        mutate_on(&db, "bb", MUTATION_QUERIES, "insert_person", &params)
            .await
            .expect("insert on branch");
        mutate_on(&db, "main", MUTATION_QUERIES, "insert_person", &params)
            .await
            .expect("insert on main");
        let merge = Box::pin(db.branch_merge("bb", "main")).await;
        match merge {
            Err(e) => println!("dst predict-triage person probe: merge REJECTED: {e:?}"),
            Ok(_) => {
                let rows = person_rows_target(&db, omnigraph::db::ReadTarget::branch("main")).await;
                let dup: Vec<_> = rows.iter().filter(|(n, _, _)| n == "bob2").collect();
                println!(
                    "dst predict-triage person probe: merge ACCEPTED; physical rows named \
                     bob2 on main = {} ({dup:?})",
                    dup.len()
                );
            }
        }
        // Second cell: born on both sides with DIFFERENT content — reject,
        // or pick a winner (and which)?
        let p2b = mixed_params(&[("$name", "carol2")], &[("$age", 10)]);
        let p2m = mixed_params(&[("$name", "carol2")], &[("$age", 99)]);
        db.branch_create("bb2").await.expect("branch 2");
        mutate_on(&db, "bb2", MUTATION_QUERIES, "insert_person", &p2b)
            .await
            .expect("insert on branch 2");
        mutate_on(&db, "main", MUTATION_QUERIES, "insert_person", &p2m)
            .await
            .expect("insert on main 2");
        match Box::pin(db.branch_merge("bb2", "main")).await {
            Err(e) => {
                println!("dst predict-triage person probe (differing): merge REJECTED: {e:?}")
            }
            Ok(_) => {
                let rows = person_rows_target(&db, omnigraph::db::ReadTarget::branch("main")).await;
                let dup: Vec<_> = rows.iter().filter(|(n, _, _)| n == "carol2").collect();
                println!(
                    "dst predict-triage person probe (differing): merge ACCEPTED; physical rows \
                     named carol2 on main = {} ({dup:?})",
                    dup.len()
                );
            }
        }
        drop(db);
        drop(_clock);
        drop(_ids);
    }));
}

/// MILESTONE REACH PROBE: the "one seeded universe per window,
/// can we catch them all?" experiment. For each catalog window, up to three
/// seeded universes with the window's milestone plan woven into the stream,
/// its setup crash (`setup_crash_for`) when it has one, and a record-only
/// probe over the whole universe (`probe_window`). Reports per-window
/// crossed/not and the tally. Every window must cross on one of its seeds
/// except those in `harness::REACH_EXPECTED_DARK`; the first cross wins, so
/// a seed that trips an oracle fails the census only when no seed of that
/// window crosses (`errored`), since the census asks whether the window is
/// reachable.
///   cd crates/omnigraph-dst && cargo test --locked --test scenarios dst_window_reach_probe -- --ignored --nocapture
#[test]
#[serial]
#[ignore = "instrument: one-universe-each milestone reach census over the crash-window catalog"]
fn dst_window_reach_probe() {
    let _s = omnigraph::seams::FailScenario::setup();
    let mut crossed: Vec<&str> = Vec::new();
    let mut dark: Vec<&str> = Vec::new();
    let mut errored: Vec<&str> = Vec::new();
    for (idx, window) in catalog::CRASH_WINDOWS.iter().enumerate() {
        // Whole-universe probe + window-specific milestone recipes + the
        // window's real setup crash (`setup_crash_for`), if it has one.
        // Milestones guarantee the PRECONDITION; routes that still fork on
        // delta content get up to three seeds before the window reads dark
        // — first cross wins, every life a pure function of its seed.
        let mut verdict: Result<bool, ()> = Ok(false);
        for (attempt, base) in [40_000u64, 50_000, 60_000].into_iter().enumerate() {
            let sc = Scenario {
                seed: base + catalog::census_seed_offset(idx),
                ops: 30,
                setup_crash: omnigraph_dst::harness::setup_crash_for(window),
                probe_window: Some(window),
                reach_target: Some(window),
                wide: omnigraph_dst::harness::window_needs_wide(window),
                schema_ops: omnigraph_dst::harness::window_needs_schema_ops(window),
                ..Default::default()
            };
            let root = format!("shared-memory://dst-reach-{idx}-{attempt}");
            // Fault-tolerant per window: a milestone-built state may trip an
            // oracle (its own finding) — record it, don't abort the census.
            match omnigraph_dst::harness::run_universe_caught(&root, &sc) {
                Ok(report) if report.crossed => {
                    verdict = Ok(true);
                    break;
                }
                Ok(_) => {}
                Err(_) => verdict = Err(()),
            }
        }
        match verdict {
            Ok(true) => crossed.push(window),
            Ok(false) => dark.push(window),
            Err(()) => errored.push(window),
        }
    }
    println!(
        "REACH CENSUS: {}/{} windows crossed in ONE seeded universe each",
        crossed.len(),
        catalog::CRASH_WINDOWS.len()
    );
    println!("crossed: {crossed:?}");
    println!("still dark ({}): {dark:?}", dark.len());
    println!(
        "errored (milestone tripped an oracle — separate finding) ({}): {errored:?}",
        errored.len()
    );
    // Each universe is a pure function of its seed, so a change in reach
    // comes from a code change; the message names the window it moved.
    let expected_dark =
        |window: &&str| omnigraph_dst::harness::expected_dark_reason(window).is_some();
    let newly_dark: Vec<&&str> = dark.iter().filter(|w| !expected_dark(w)).collect();
    let listed_but_crossed: Vec<&&str> = crossed.iter().filter(|w| expected_dark(w)).collect();
    assert!(
        newly_dark.is_empty() && listed_but_crossed.is_empty() && errored.is_empty(),
        "milestone reach changed: newly dark {newly_dark:?}, listed dark but crossed \
         {listed_but_crossed:?}, errored {errored:?}"
    );
}

/// Family tag for a FAILURE_JSON row: a substring match against a triaged
/// finding's signature, or None = novel. Report-only: the pass reds either
/// way. Scope-in accepted: ANY Arrow batch-length panic is claimed by this
/// family until a second source exists — the alternative, a looser pattern,
/// would hide novel failures from the nightly report's NOVEL section.
fn known_failure_family(msg: &str) -> Option<&'static str> {
    // Deferred-fork staging corruption on a reborn branch
    // (create -> delete -> create again); standalone repro exists.
    if msg.contains("all columns in a record batch must have the same length") {
        return Some("deferred-fork-arrow-batch-length");
    }
    None
}

/// Volume over clean, seeded engine-failure, adapter-ack and crash arms.
/// DST_FLEET_SEEDS defaults to 60; DST_FLEET_SEED_BASE defaults to 10_000.
/// Failures retain their scenario and replay after the full pass.
#[test]
#[serial]
#[ignore = "instrument: fleet (N seeds x 7 universes, minutes to hours)"]
fn dst_fleet() {
    const DEFAULT_FLEET_SEEDS: u64 = 60;
    // The window arm schedules real crash windows — same setup the hunt
    // and the reach probe perform.
    let _s = omnigraph::seams::FailScenario::setup();
    let n: u64 = std::env::var("DST_FLEET_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(DEFAULT_FLEET_SEEDS);
    // Fresh seed space: pins use <100, hunt 7..12, the first fleet pass 10_000..10_060.
    let base: u64 = std::env::var("DST_FLEET_SEED_BASE")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(10_000);
    // (seed, arm, message, root, scenario) — the scenario rides along so
    // the auto-replay bundle can rerun the exact universe at pass end.
    let mut failures: Vec<(u64, String, String, String, Scenario)> = Vec::new();
    let mut universes = 0usize;
    let mut storm_effects = 0usize;
    let run = |seed: u64,
               arm: &str,
               root: String,
               sc: Scenario,
               fails: &mut Vec<(u64, String, String, String, Scenario)>|
     -> Option<omnigraph_dst::harness::UniverseReport> {
        match omnigraph_dst::harness::run_universe_caught(&root, &sc) {
            Ok(r) => {
                // Per-universe provenance line (columns per the test doc).
                println!(
                    "dst fleet report seed={seed} arm={arm} crashes={} crossed={} hit={} \
                     writes={} acks_lost={} retries={} lance={} legal={} engine_effects={} writes_after_effect={} verdicts={:?} issues={:?}",
                    r.crashes,
                    r.crossed,
                    r.crash_state_hit,
                    r.writes_observed,
                    r.acks_lost,
                    r.client_retries,
                    r.lance_realm_injected,
                    r.legal_rejections,
                    r.engine_effects_injected,
                    r.writes_after_engine_effect,
                    r.reconcile_verdicts,
                    r.known_issues
                );
                Some(r)
            }
            Err(p) => {
                let msg = omnigraph_dst::harness::panic_message(p.as_ref());
                println!("dst fleet FAILURE seed={seed} arm={arm}: {msg}");
                // Machine-readable twin of the row above; consumers rely on
                // one \n-delimited line (the report greps, then json.loads).
                println!(
                    "dst fleet FAILURE_JSON {}",
                    serde_json::json!({
                        "seed": seed,
                        "arm": arm,
                        "known": known_failure_family(&msg),
                        "msg": msg,
                    })
                );
                fails.push((seed, arm.to_string(), msg, root, sc));
                None
            }
        }
    };
    for i in 0..n {
        let seed = base + i;
        universes += 1;
        run(
            seed,
            "wide",
            format!("shared-memory://dst-fleet-{seed}-wide"),
            Scenario {
                seed,
                ops: 30,
                wide: true,
                ..Default::default()
            },
            &mut failures,
        );
        universes += 1;
        let storm = run(
            seed,
            "storm",
            format!("shared-memory://dst-fleet-{seed}-storm"),
            Scenario {
                seed,
                ops: 30,
                faults: Some(omnigraph_dst::harness::FaultPlan {
                    seed: seed.wrapping_mul(101),
                    error_pct: 10,
                    engine_effect_error_pct: 35,
                    read_error_pct: 5,
                    latency_pct: 20,
                    max_latency_ms: 5,
                    lance_realm: false,
                    ack_loss_pct: 0,
                    client_retry: false,
                    ..Default::default()
                }),
                ..Default::default()
            },
            &mut failures,
        );
        if let Some(report) = storm {
            storm_effects += report.engine_effects_injected;
        }
        universes += 1;
        run(
            seed,
            "adapter-ack",
            format!("shared-memory://dst-fleet-{seed}-ack"),
            Scenario {
                seed,
                ops: 30,
                faults: Some(omnigraph_dst::harness::FaultPlan {
                    seed: seed.wrapping_mul(103),
                    error_pct: 0,
                    read_error_pct: 0,
                    latency_pct: 0,
                    max_latency_ms: 1,
                    lance_realm: false,
                    ack_loss_pct: 15,
                    client_retry: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
            &mut failures,
        );
        // Crash-window arm: round-robin over the catalog so a pass with at
        // least as many seeds as windows draws every window. `reach_target`
        // weaves the window's milestone recipe into the seeded stream —
        // guarantee from milestones, diversity from the seed — and skip
        // stays 0, so the crash lands on the first matching op; for a window
        // with a setup crash (`setup_crash_for`), that is the first matching
        // op after the setup crash is recorded. Windows the
        // workload has no op for are skipped (the hunt's coverage ledger
        // owns naming those as unschedulable), and so are those in
        // `harness::REACH_EXPECTED_DARK`, which no universe can cross.
        let window = catalog::CRASH_WINDOWS[(seed as usize) % catalog::CRASH_WINDOWS.len()];
        if omnigraph_dst::harness::workload_can_reach(window)
            && omnigraph_dst::harness::expected_dark_reason(window).is_none()
        {
            universes += 1;
            run(
                seed,
                &format!("window:{window}"),
                format!("shared-memory://dst-fleet-{seed}-window"),
                fleet_window_scenario(seed, window),
                &mut failures,
            );
        }
        // This seed's own enumeration space: probe W, then three
        // deterministic crash states spread across the ladder.
        universes += 1;
        let w = run(
            seed,
            "probe",
            format!("shared-memory://dst-fleet-{seed}-probe"),
            Scenario {
                seed,
                ops: 30,
                die_at_write: Some(usize::MAX),
                ..Default::default()
            },
            &mut failures,
        )
        .map(|r| r.writes_observed)
        .unwrap_or(0);
        if w > 0 {
            for j in 0..3u64 {
                let k = 1 + ((seed.wrapping_mul(7).wrapping_add(j.wrapping_mul(13))) as usize % w);
                universes += 1;
                run(
                    seed,
                    &format!("crash-state-k{k}"),
                    format!("shared-memory://dst-fleet-{seed}-cs{j}"),
                    Scenario {
                        seed,
                        ops: 30,
                        die_at_write: Some(k),
                        ..Default::default()
                    },
                    &mut failures,
                );
            }
        }
        if (i + 1) % 10 == 0 {
            println!(
                "dst fleet progress: {}/{n} seeds, {universes} universes, {} failures",
                i + 1,
                failures.len()
            );
        }
    }
    println!(
        "FLEET COMPLETE: {n} seeds, {universes} universes, {} failures",
        failures.len()
    );
    for (seed, arm, msg, _, _) in &failures {
        println!("  FAILURE seed={seed} arm={arm}: {msg}");
    }
    // Auto-replay triage bundle per failure (see fleet_replay_bundle).
    // DETERMINISTIC fleet only: the concurrent fleet's failures are logs,
    // not seeds — no replay claim until the scheduler upgrade.
    for (seed, arm, msg, root, sc) in &failures {
        fleet_replay_bundle(*seed, arm, root, msg, sc);
    }
    assert!(
        failures.is_empty(),
        "fleet found {} violating universes (repros above, bundles below them)",
        failures.len()
    );
    let require_effect_coverage = n >= DEFAULT_FLEET_SEEDS;
    println!(
        "dst fleet coverage seeds={n} storm_effects={storm_effects} required={require_effect_coverage}"
    );
    assert!(
        !require_effect_coverage || storm_effects > 0,
        "fleet coverage gap: the full pass delivered no engine-effect failures"
    );
}

/// the auto-replay triage bundle: rerun one failing
/// fleet universe with the op transcript on, delimited BUNDLE BEGIN/END in
/// the log. The rerun uses a fresh root (`<root>-replay` — shared-memory
/// roots are not reusable in-process) and the comparison normalizes the
/// root string away, so the verdict judges the violation, not the URI.
/// Returns (reproduced, normalized replay message) so the sensitivity test
/// can assert the path works without scraping stdout.
fn fleet_replay_bundle(
    seed: u64,
    arm: &str,
    orig_root: &str,
    orig_msg: &str,
    sc: &Scenario,
) -> (bool, String) {
    let replay_root = format!("{orig_root}-replay");
    println!("dst fleet BUNDLE BEGIN seed={seed} arm={arm}");
    println!("dst fleet BUNDLE original: {orig_msg}");
    // Op transcript on for exactly the replay (serial tests: no interference).
    omnigraph_dst::harness::debug_knobs::OP_LOG.store(true, std::sync::atomic::Ordering::Relaxed);
    let result = omnigraph_dst::harness::run_universe_caught(&replay_root, sc);
    omnigraph_dst::harness::debug_knobs::OP_LOG.store(false, std::sync::atomic::Ordering::Relaxed);
    let outcome = match result {
        Err(p) => {
            let raw = omnigraph_dst::harness::panic_message(p.as_ref());
            let normalized = raw.replace(&replay_root, orig_root);
            let verdict = if normalized == orig_msg {
                "reproduced byte-identical"
            } else {
                "reproduced, message differs (diff the two lines above)"
            };
            println!("dst fleet BUNDLE replay: {normalized}");
            println!("dst fleet BUNDLE verdict seed={seed} arm={arm}: {verdict}");
            (true, normalized)
        }
        Ok(_) => {
            println!(
                "dst fleet BUNDLE verdict seed={seed} arm={arm}: REPLAY DIVERGED — \
                 the rerun came back GREEN on a strict-replay-envelope universe; \
                 that is a determinism leak or a load-dependent trigger: \
                 triage the envelope before the finding"
            );
            (false, String::new())
        }
    };
    println!("dst fleet BUNDLE END seed={seed} arm={arm}");
    outcome
}

/// The triage path's own sensitivity proof (the specified
/// verification criterion: "a seeded violation is caught and
/// auto-bundled"). The s20 red knob (`fail_maintenance_rerun`) supplies a
/// deterministic violation; the bundle must replay it and reproduce the
/// SAME violation byte-identically (root-normalized).
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_seeded_violation_is_auto_bundled() {
    let _s = omnigraph::seams::FailScenario::setup();
    let sc = Scenario {
        seed: 7,
        ops: 24,
        crash_on_match: Some(("optimize.before_compact", 0)),
        fail_maintenance_rerun: true,
        ..Default::default()
    };
    let root = "shared-memory://dst-triage-bundle";
    let Err(panic) = omnigraph_dst::harness::run_universe_caught(root, &sc) else {
        panic!("the s20 red knob no longer reds — pick a new seeded violation");
    };
    let msg = omnigraph_dst::harness::panic_message(panic.as_ref());
    let (reproduced, replay_msg) = fleet_replay_bundle(7, "sensitivity", root, &msg, &sc);
    assert!(
        reproduced,
        "the bundle replay came back GREEN on a deterministic seeded violation"
    );
    assert_eq!(
        replay_msg, msg,
        "the bundle replay reproduced a DIFFERENT violation"
    );
}

/// PARALLEL SEED FLEET: one universe per thread, simultaneously.
/// Thread-local seams make per-thread universes safe by construction
/// (fault-free mode; crash-mode parallelism waits on failpoint-registry threading, a planned follow-up).
#[test]
#[serial]
fn dst_v11_parallel_seed_fleet() {
    let seeds = dst_seeds(&[301, 302, 303, 304, 305, 306]);
    let handles: Vec<_> = seeds
        .into_iter()
        .map(|seed| {
            std::thread::spawn(move || {
                let root = format!("shared-memory://dst-fleet-{seed}");
                let sc = Scenario {
                    seed,
                    ops: 12 + (seed % 17) as usize,
                    ..Default::default()
                };
                run_universe(&root, &sc)
            })
        })
        .collect();
    for handle in handles {
        let report = handle.join().expect("fleet universe panicked");
        assert!(!report.commit_ids.is_empty());
    }
}

/// CONSERVATION (the bank, graph-flavored): every op is a batched
/// two-statement transfer moving AMOUNT from one account's age to another's;
/// the sum of ages is invariant. Checked every op + at the end + replayed.
#[test]
#[serial]
fn dst_v11_conservation_transfers() {
    fn run(root: &'static str, seed: u64) -> Vec<(String, i64, i64)> {
        let mut seeds = SplitMix64(seed);
        let runtime_seed = seeds.next_u64();
        let ulid_seed = seeds.next_u64();
        let workload_seed = seeds.next_u64();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .rng_seed(tokio::runtime::RngSeed::from_bytes(
                &runtime_seed.to_le_bytes(),
            ))
            .build_local(Default::default())
            .expect("seeded runtime");
        runtime.block_on(async move {
            let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
                omnigraph::dst_ids::SeededUlids::new(ulid_seed),
            ));
            let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
                omnigraph::dst_clock::LogicalClock::default(),
            ));
            let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
            let db = session(
                Omnigraph::init_with_storage(
                    root,
                    TEST_SCHEMA,
                    storage.clone(),
                    InitOptions::default(),
                )
                .await
                .expect("init"),
            );

            // Accounts: 4 people, ages summing to a fixed total.
            let accounts = ["acc0", "acc1", "acc2", "acc3"];
            let mut balances: std::collections::BTreeMap<String, i64> =
                accounts.iter().map(|a| (a.to_string(), 20_i64)).collect();
            let total: i64 = balances.values().sum();
            let mut ver = 0_i64;
            for (name, bal) in &balances {
                ver += 1;
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "insert_person_v",
                    &mixed_params(&[("$name", name)], &[("$age", *bal), ("$ver", ver)]),
                )
                .await
                .expect("seed account");
            }

            let mut rng = SplitMix64(workload_seed);
            for _ in 0..24 {
                let ai = rng.below(4) as usize;
                let mut bi = rng.below(4) as usize;
                if bi == ai {
                    bi = (bi + 1) % 4;
                }
                let a = accounts[ai].to_string();
                let b = accounts[bi].to_string();
                let bal_a = balances[&a];
                let bal_b = balances[&b];
                let amount = rng.below(7) as i64;
                let (new_a, new_b) = (bal_a - amount, bal_b + amount);
                ver += 1;
                let va = ver;
                ver += 1;
                let vb = ver;
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "transfer",
                    &mixed_params(
                        &[("$a", &a), ("$b", &b)],
                        &[
                            ("$age_a", new_a),
                            ("$age_b", new_b),
                            ("$ver_a", va),
                            ("$ver_b", vb),
                        ],
                    ),
                )
                .await
                .expect("transfer");
                balances.insert(a, new_a);
                balances.insert(b, new_b);

                // Conservation invariant, checked live against the graph.
                let world: std::collections::BTreeMap<String, i64> = person_rows(&db)
                    .await
                    .into_iter()
                    .filter(|(n, _, _)| n.starts_with("acc"))
                    .map(|(n, age, _)| (n, age))
                    .collect();
                let world_total: i64 = world.values().sum();
                assert_eq!(world_total, total, "conservation violated mid-run");
                assert_eq!(world, balances, "per-account balances diverged from model");
            }

            let rows = person_rows(&db).await;
            drop(_clock);
            drop(_ids);
            rows
        })
    }

    let a = run("shared-memory://dst-bank-a", 909);
    let b = run("shared-memory://dst-bank-b", 909);
    assert_eq!(a, b, "conservation universes must replay identically");
}

/// DOUBLE-FAULT lever — CRASH-DURING-REOPEN: die in a workload window after a
/// detached table commit, then die AGAIN inside the reopen, then let a clean
/// reopen finish. Since ADR 0067 the reopen runs no recovery sweep over table
/// effects (the unpublished detached commit is garbage), so the second fault
/// lands on the open path itself, which every reopen crosses. Must still land
/// atomically and replay identically.
#[cfg(feature = "failpoints")]
#[test]
#[serial]
fn dst_lever1_crash_during_recovery() {
    let sc = Scenario {
        seed: 4242,
        ops: 20,
        crash_at: Some((
            6,
            omnigraph::seams::catalog::MUTATION_POST_TABLE_COMMIT.name(),
        )),
        recovery_crash: Some(omnigraph::seams::catalog::OPEN_BEFORE_SCHEMA_CONTRACT_READ.name()),
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-l1-a", &sc);
    assert_eq!(a.crashes, 1);
    let b = run_universe("shared-memory://dst-l1-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "double-fault universe must replay identically",
    );
}

/// HOSTILE-ALPHABET lever — HOSTILE INPUTS: unicode, whitespace, keyword-like, type-name-
/// colliding, and very long keys through the full write path. Any engine
/// rejection must be classified legal; the survivors must satisfy every
/// oracle and replay identically.
#[test]
#[serial]
fn dst_lever4_hostile_inputs() {
    let sc = Scenario {
        seed: 8080,
        ops: 30,
        hostile: true,
        ..Default::default()
    };
    let a = run_universe("shared-memory://dst-l4-a", &sc);
    let b = run_universe("shared-memory://dst-l4-b", &sc);
    omnigraph_dst::harness::assert_strict_replay(
        &a,
        &b,
        "hostile-input universe must replay identically",
    );
}

/// BRANCH-LIFECYCLE lever: exercise the branch write machinery (create,
/// mutate-on-branch, merge, delete) so the 16 branch_* / fork_* crash windows
/// become reachable, and prove branch isolation (a branch mutation is
/// invisible on main until merge) + determinism.
#[test]
#[serial]
fn dst_lever2_branch_lifecycle() {
    fn run(root: &'static str, seed: u64) -> (usize, usize) {
        let mut seeds = SplitMix64(seed);
        let runtime_seed = seeds.next_u64();
        let ulid_seed = seeds.next_u64();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .rng_seed(tokio::runtime::RngSeed::from_bytes(
                &runtime_seed.to_le_bytes(),
            ))
            .build_local(Default::default())
            .expect("seeded runtime");
        runtime.block_on(async move {
            let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
                omnigraph::dst_ids::SeededUlids::new(ulid_seed),
            ));
            let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
                omnigraph::dst_clock::LogicalClock::default(),
            ));
            let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
            let db = session(
                Omnigraph::init_with_storage(
                    root,
                    TEST_SCHEMA,
                    storage.clone(),
                    InitOptions::default(),
                )
                .await
                .expect("init"),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
                .await
                .expect("load");

            let main_before = count_rows(&db, "node:Person").await;

            db.branch_create("feature").await.expect("branch create");
            db.mutate(
                "feature",
                MUTATION_QUERIES,
                "insert_person_v",
                &mixed_params(&[("$name", "branchonly")], &[("$age", 1), ("$ver", 1)]),
            )
            .await
            .expect("mutate on branch");

            // Isolation: the branch insert is invisible on main.
            let main_mid = count_rows(&db, "node:Person").await;
            assert_eq!(main_before, main_mid, "branch mutation leaked to main");

            let branches = db.branch_list().await.expect("branch list");
            assert!(branches.iter().any(|b| b == "feature"));

            db.branch_delete("feature").await.expect("branch delete");
            let after = db.branch_list().await.expect("branch list 2");

            drop(_clock);
            drop(_ids);
            (main_before, after.len())
        })
    }
    let a = run("shared-memory://dst-l2-a", 55);
    let b = run("shared-memory://dst-l2-b", 55);
    assert_eq!(a, b, "branch lifecycle must replay identically");
    assert_eq!(a.1, 1, "only main remains after branch delete");
}

/// Diverged no-op-branch merge succeeds and the merged world holds
/// exactly the expected rows. The name records finding #473 (swarm
/// seed 102, minimized): this shape once failed permanently with a
/// table-version collision in the manifest publisher; this test is
/// the regression guard.
#[test]
#[serial]
fn dst_merge_version_collision_diverged_edge_table() {
    let mut seeds = SplitMix64(7102);
    let runtime_seed = seeds.next_u64();
    let ulid_seed = seeds.next_u64();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("seeded runtime");
    runtime.block_on(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(ulid_seed),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(
                "shared-memory://dst-merge-collision",
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("load");

        // Minimized from seed 102's prefix (verbatim replay reproduces it; see the
        // task README for the bisection). The trigger shape: a branch whose
        // edge-table CONTENT nets back to the fork state but whose VERSION
        // count advanced (a "dirty no-op branch"), merged into a main whose
        // edge table did not move.
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person_v",
            &mixed_params(&[("$name", "w0")], &[("$age", 11), ("$ver", 1)]),
        )
        .await
        .expect("insert w0");
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "w7")], &[("$age", 18)]),
        )
        .await
        .expect("insert w7");
        db.branch_create("b0").await.expect("branch create");
        db.mutate(
            "b0",
            MUTATION_QUERIES,
            "add_friend",
            &mixed_params(&[("$from", "w7"), ("$to", "w0")], &[]),
        )
        .await
        .expect("b0 add edge");
        db.mutate(
            "b0",
            MUTATION_QUERIES,
            "remove_friendships_from",
            &mixed_params(&[("$from", "w7")], &[]),
        )
        .await
        .expect("b0 remove edge");

        // Disjoint keys, no three-way conflict: the merge must succeed.
        let outcome = Box::pin(db.branch_merge("b0", "main"))
            .await
            .expect("diverged no-op-branch merge must succeed");
        println!("diverged merge outcome: {outcome:?}");

        // The merged world: both persons present, and w7's friendship net
        // effect (added then removed on the branch) is NO edge.
        let persons = Box::pin(omnigraph_dst::fixtures::person_rows_on(&db, "main")).await;
        assert!(
            persons.iter().any(|(n, _, _)| n == "w0"),
            "person w0 missing from merged main: {persons:?}"
        );
        assert!(
            persons.iter().any(|(n, _, _)| n == "w7"),
            "person w7 missing from merged main: {persons:?}"
        );
        let knows = Box::pin(omnigraph_dst::fixtures::knows_pairs_on(&db, "main")).await;
        assert!(
            !knows.iter().any(|(f, t)| f == "w7" || t == "w7"),
            "the branch removed w7's only edge before the merge; no edge \
             touching w7 may survive it: {knows:?}"
        );
        // Dual of the absence check: the merge must not have dropped the
        // untouched fixture edges either.
        for (from, to) in omnigraph_dst::fixtures::fixture_knows() {
            assert!(
                knows.contains(&(from.clone(), to.clone())),
                "fixture edge {from}->{to} lost through the merge: {knows:?}"
            );
        }

        drop(_clock);
        drop(_ids);
    })
}

/// Unkeyed edges added on both branches remain distinct after merge.
/// Traversal deduplicates membership; a bound edge query retains both rows.
#[test]
#[serial]
fn dst_merge_duplicates_born_on_both_edge() {
    let mut seeds = SplitMix64(9202);
    let runtime_seed = seeds.next_u64();
    let ulid_seed = seeds.next_u64();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("seeded runtime");
    runtime.block_on(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(ulid_seed),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(
                "shared-memory://dst-class-probe",
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("load");

        db.branch_create("b0").await.expect("branch create");
        // The 10228 shape, minimized: the same friendship added on both
        // sides after the fork (ops 13 and 18 of the transcript).
        db.mutate(
            "b0",
            MUTATION_QUERIES,
            "add_friend",
            &mixed_params(&[("$from", "Diana"), ("$to", "Alice")], &[]),
        )
        .await
        .expect("b0 add edge");
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "add_friend",
            &mixed_params(&[("$from", "Diana"), ("$to", "Alice")], &[]),
        )
        .await
        .expect("main add edge");

        match Box::pin(db.branch_merge("b0", "main")).await {
            Err(err) => println!(
                "BORN-ON-BOTH PROBE: engine REJECTED the both-sides edge add \
                 (minimized shape differs from 10228's — bisect further): {err:?}"
            ),
            Ok(_) => {
                // Gated traversal (not deduped by the helper).
                let gated = knows_pairs_on(&db, "main").await;
                let gated_dup = gated
                    .iter()
                    .filter(|(f, t)| f == "Diana" && t == "Alice")
                    .count();
                // Bound-edge spelling, RAW rows (dedup avoided on purpose).
                use arrow_array::{Array, StringArray};
                let qr = query_target(
                    &db,
                    omnigraph::db::ReadTarget::branch("main"),
                    MUTATION_QUERIES,
                    "all_knows_bound",
                    &omnigraph_compiler::ir::ParamMap::new(),
                )
                .await
                .expect("bound read");
                let mut bound_dup = 0usize;
                for batch in qr.batches() {
                    let froms = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("bound col 0");
                    let tos = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("bound col 1");
                    for i in 0..froms.len() {
                        if froms.is_valid(i)
                            && tos.is_valid(i)
                            && froms.value(i) == "Diana"
                            && tos.value(i) == "Alice"
                        {
                            bound_dup += 1;
                        }
                    }
                }
                println!(
                    "BORN-ON-BOTH PROBE: merge ACCEPTED; (Diana,Alice) rows — gated \
                     traversal: {gated_dup}, bound raw: {bound_dup}"
                );
                assert_eq!(
                    gated_dup, 1,
                    "gated traversal must dedupe the pair (visited gate)"
                );
                assert_eq!(
                    bound_dup, 2,
                    "multiset default: an unkeyed born-on-both edge merges \
                     into two physical rows. If this is 1, unkeyed edges \
                     started converging — a contract change beyond ADR 0044 \
                     (which scopes convergence to @key(@src, @dst) types)."
                );
                println!(
                    "BORN-ON-BOTH pinned: the edge merged into {bound_dup} \
                     physical rows (logical 1)"
                );
            }
        }

        drop(_clock);
        drop(_ids);
    })
}

/// Keyed edges added on both branches converge to one row after merge.
#[test]
#[serial]
fn dst_keyed_born_on_both_edge_converges() {
    const KEYED_TEST_SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I32?
    ver: I64?
}

node Company {
    name: String @key
}

edge Knows: Person -> Person {
    since: Date?
    @key(@src, @dst)
}

edge WorksAt: Person -> Company
"#;
    let mut seeds = SplitMix64(9203);
    let runtime_seed = seeds.next_u64();
    let ulid_seed = seeds.next_u64();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("seeded runtime");
    runtime.block_on(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(ulid_seed),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(
                "shared-memory://dst-keyed-born-on-both",
                KEYED_TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("load");

        db.branch_create("b0").await.expect("branch create");
        db.mutate(
            "b0",
            MUTATION_QUERIES,
            "add_friend",
            &mixed_params(&[("$from", "Diana"), ("$to", "Alice")], &[]),
        )
        .await
        .expect("b0 add edge");
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "add_friend",
            &mixed_params(&[("$from", "Diana"), ("$to", "Alice")], &[]),
        )
        .await
        .expect("main add edge");

        Box::pin(db.branch_merge("b0", "main"))
            .await
            .expect("identical born-on-both keyed edges converge without conflict");

        let gated = knows_pairs_on(&db, "main").await;
        let gated_dup = gated
            .iter()
            .filter(|(f, t)| f == "Diana" && t == "Alice")
            .count();
        use arrow_array::{Array, StringArray};
        let qr = query_target(
            &db,
            omnigraph::db::ReadTarget::branch("main"),
            MUTATION_QUERIES,
            "all_knows_bound",
            &omnigraph_compiler::ir::ParamMap::new(),
        )
        .await
        .expect("bound read");
        let mut bound_dup = 0usize;
        for batch in qr.batches() {
            let froms = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("bound col 0");
            let tos = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("bound col 1");
            for i in 0..froms.len() {
                if froms.is_valid(i)
                    && tos.is_valid(i)
                    && froms.value(i) == "Diana"
                    && tos.value(i) == "Alice"
                {
                    bound_dup += 1;
                }
            }
        }
        assert_eq!(gated_dup, 1, "gated traversal sees one (Diana, Alice) pair");
        assert_eq!(
            bound_dup, 1,
            "keyed born-on-both must converge to one physical row"
        );
        // Convergence must not cost unrelated rows: every fixture edge
        // survives the merge.
        for (from, to) in omnigraph_dst::fixtures::fixture_knows() {
            assert!(
                gated.contains(&(from.clone(), to.clone())),
                "fixture edge {from}->{to} lost through the keyed merge: {gated:?}"
            );
        }

        drop(_clock);
        drop(_ids);
    })
}

/// CLASS-A TRIAGE ABLATION (fleet's dominant failure family, ~22 rows across
/// three symptoms, all "staging on deferred table fork 'node:Person'").
/// Seed 10177's transcript shape, decomposed into an 8-combo matrix over the
/// suspected ingredients: O = optimize, C = cleanup(keep_versions:1) x2,
/// R = a prior branch life (create → fork-by-write → merge → delete) before
/// the branch name is REUSED. Churn (upsert rewrites → deletion files) is
/// always present. Each combo runs on a fresh root and reports whether the
/// recreated branch's first Person write (deferred fork + stage) survives.
/// Run explicitly; prints the matrix.
#[test]
#[serial]
#[ignore = "triage instrument: read-corruption ingredient matrix — run explicitly"]
fn dst_classa_ablation_matrix() {
    // Big engine futures overflow the 2 MiB test stack — dedicated
    // 16 MiB thread, same as run_universe.
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("dst-classa".into())
            .stack_size(omnigraph_dst::harness::UNIVERSE_STACK_BYTES)
            .spawn_scoped(scope, dst_classa_ablation_matrix_body)
            .expect("spawn")
            .join()
            .unwrap();
    });
}

fn dst_classa_ablation_matrix_body() {
    let mut seeds = SplitMix64(9301);
    let runtime_seed = seeds.next_u64();
    let ulid_seed = seeds.next_u64();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("seeded runtime");
    async fn upsert(db: &Session, br: &str, name: &str, age: i64, ver: i64) {
        db.mutate(
            br,
            MUTATION_QUERIES,
            "set_age_v",
            &mixed_params(&[("$name", name)], &[("$age", age), ("$ver", ver)]),
        )
        .await
        .unwrap_or_else(|e| panic!("upsert {name} v{ver} on {br}: {e:?}"));
    }
    runtime.block_on(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(omnigraph::dst_ids::SeededUlids::new(ulid_seed)));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(omnigraph::dst_clock::LogicalClock::default()));
        let mut verdicts: Vec<(bool, bool, bool, String)> = Vec::new();
        for combo in 0u8..8 {
            let (o, c, r) = (combo & 1 != 0, combo & 2 != 0, combo & 4 != 0);
            let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
            let root = format!("shared-memory://dst-classa-{combo}");
            let db = session(Omnigraph::init_with_storage(
                &root,
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"));
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
                .await
                .expect("load");
            // Churn: births + rewrite-upserts (deletion files) on main.
            upsert(&db, "main", "w5", 70, 1).await;
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "w6")], &[("$age", 7)]),
            )
            .await
            .expect("w6");
            if r {
                db.branch_create("b0").await.expect("bc b0 life1");
            }
            if o {
                db.optimize_as(None, omnigraph::db::OptimizeRequest::default()).await.expect("optimize");
            }
            if r {
                upsert(&db, "b0", "w6", 45, 2).await;
                Box::pin(db.branch_merge("b0", "main"))
                    .await
                    .expect("merge life1");
                db.branch_delete("b0").await.expect("delete b0");
            }
            // More churn, then retention-tight cleanups.
            upsert(&db, "main", "w1", 19, 3).await;
            upsert(&db, "main", "w7", 7, 6).await;
            if c {
                db.cleanup_as(omnigraph::db::CleanupPolicyOptions {
                    keep_versions: Some(1),
                    older_than: None,
                }, None)
                .await
                .expect("cleanup 1");
            }
            upsert(&db, "main", "w7", 17, 7).await;
            upsert(&db, "main", "w5", 14, 8).await;
            if c {
                db.cleanup_as(omnigraph::db::CleanupPolicyOptions {
                    keep_versions: Some(1),
                    older_than: None,
                }, None)
                .await
                .expect("cleanup 2");
            }
            // Second (or first) life of b0: empty merge, then the fork write.
            db.branch_create("b0").await.expect("bc b0 life2");
            let _ = Box::pin(db.branch_merge("b0", "main")).await; // empty delta
            let verdict = match db
                .mutate(
                    "b0",
                    MUTATION_QUERIES,
                    "insert_person_v",
                    &mixed_params(&[("$name", "w4")], &[("$age", 11), ("$ver", 9)]),
                )
                .await
            {
                Ok(_) => "ok".to_string(),
                Err(e) => {
                    let text = format!("{e:?}");
                    if text.contains("record batch must have the same length") {
                        "ARROW-BATCH (read-corruption class)".to_string()
                    } else if text.contains("row id index corrupt") {
                        "ROWID-CORRUPT (read-corruption sibling)".to_string()
                    } else {
                        format!("OTHER: {}", &text[..text.len().min(120)])
                    }
                }
            };
            verdicts.push((o, c, r, verdict));
        }
        println!("CLASS-A ABLATION (O=optimize C=cleanup R=prior-branch-life):");
        for (o, c, r, v) in &verdicts {
            println!("  O={} C={} R={} -> {v}", *o as u8, *c as u8, *r as u8);
        }

        // FAITHFUL replay of 10177's op sequence (rejected no-op deletes
        // skipped) — the matrix combos all passed, so the trigger is in what
        // they omit: ensure_indices x2, the first life's EDGE ops, the empty
        // second merge, and the Knows fork before the Person fork.
        {
            let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
            let db = session(Omnigraph::init_with_storage(
                "shared-memory://dst-classa-faithful",
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"));
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
                .await
                .expect("load");
            macro_rules! m {
                ($db:expr, $br:expr, $q:expr, $s:expr, $n:expr) => {
                    $db.mutate($br, MUTATION_QUERIES, $q, &mixed_params($s, $n)).await
                };
            }
            let db = db;
            m!(db, "main", "set_age_v", &[("$name", "w5")], &[("$age", 70), ("$ver", 1)]).expect("op0");
            m!(db, "main", "insert_person", &[("$name", "w6")], &[("$age", 7)]).expect("op1");
            db.branch_create("b0").await.expect("op2");
            db.optimize_as(None, omnigraph::db::OptimizeRequest::default()).await.expect("op3");
            m!(db, "b0", "set_age_v", &[("$name", "w6")], &[("$age", 45), ("$ver", 2)]).expect("op4");
            m!(db, "b0", "remove_friendships_from", &[("$from", "w6")], &[]).expect("op5");
            Box::pin(db.branch_merge("b0", "main")).await.expect("op6 merge");
            db.ensure_indices_as(None).await.expect("op7");
            db.branch_delete("b0").await.expect("op8");
            m!(db, "main", "remove_friendships_from", &[("$from", "w2")], &[]).expect("op9");
            m!(db, "main", "insert_person_v", &[("$name", "w1")], &[("$age", 19), ("$ver", 3)]).expect("op10");
            m!(db, "main", "set_age_v", &[("$name", "w2")], &[("$age", 3), ("$ver", 4)]).expect("op11");
            m!(db, "main", "add_friend", &[("$from", "Charlie"), ("$to", "w6")], &[]).expect("op12");
            db.ensure_indices_as(None).await.expect("op13");
            m!(db, "main", "insert_person", &[("$name", "w1")], &[("$age", 52)]).expect("op15");
            m!(db, "main", "remove_friendships_from", &[("$from", "w3")], &[]).expect("op16");
            m!(db, "main", "set_age_v", &[("$name", "w3")], &[("$age", 24), ("$ver", 5)]).expect("op18");
            m!(db, "main", "set_age_v", &[("$name", "w7")], &[("$age", 7), ("$ver", 6)]).expect("op19");
            m!(db, "main", "insert_person", &[("$name", "w7")], &[("$age", 20)]).expect("op20");
            db.cleanup_as(omnigraph::db::CleanupPolicyOptions { keep_versions: Some(1), older_than: None }, None).await.expect("op21");
            m!(db, "main", "set_age_v", &[("$name", "w7")], &[("$age", 17), ("$ver", 7)]).expect("op22");
            m!(db, "main", "set_age_v", &[("$name", "w5")], &[("$age", 14), ("$ver", 8)]).expect("op23");
            db.cleanup_as(omnigraph::db::CleanupPolicyOptions { keep_versions: Some(1), older_than: None }, None).await.expect("op24");
            db.branch_create("b0").await.expect("op25");
            let empty_merge = Box::pin(db.branch_merge("b0", "main")).await;
            println!("faithful op26 empty merge: {:?}", empty_merge.map(|_| "ok"));
            m!(db, "b0", "add_friend", &[("$from", "w6"), ("$to", "Diana")], &[]).expect("op27");
            match m!(db, "b0", "insert_person_v", &[("$name", "w4")], &[("$age", 11), ("$ver", 9)]) {
                Ok(_) => println!("FAITHFUL REPLAY: op28 SUCCEEDED — trigger NOT captured, bisect the gap vs the real universe"),
                Err(e) => {
                    let text = format!("{e:?}");
                    if text.contains("record batch must have the same length") {
                        println!("FAITHFUL REPLAY: CLASS A REPRODUCED BY HAND at op28 — bisection can start");
                    } else {
                        println!("FAITHFUL REPLAY: op28 failed OTHER: {}", &text[..text.len().min(200)]);
                    }
                }
            }
        }
        drop(_clock);
        drop(_ids);
    })
}

/// HARNESS-BUG regression pin (2026-08-10): the liveness bound originally
/// used a VIRTUAL-time `timeout`; under `start_paused`, tokio auto-advances
/// virtual time whenever the runtime idles, so with index compute on the
/// foreign lance-cpu OS thread the timeout elapsed instantly while real
/// work still ran — a false "ensure_indices hung" (bare load→ensure_indices
/// completes in milliseconds, exonerating the engine). The oracle now runs
/// its bound on the REAL clock (resume→timeout→pause in `run_universe`);
/// this test replays the minimal trigger.
#[test]
#[serial]
fn dst_liveness_oracle_survives_cross_thread_work() {
    let mut seeds = SplitMix64(7207);
    let runtime_seed = seeds.next_u64();
    let ulid_seed = seeds.next_u64();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("seeded runtime");
    runtime.block_on(async move {
        let _ids = omnigraph::dst_ids::IDS.install(std::sync::Arc::new(
            omnigraph::dst_ids::SeededUlids::new(ulid_seed),
        ));
        let _clock = omnigraph::dst_clock::CLOCK.install(std::sync::Arc::new(
            omnigraph::dst_clock::LogicalClock::default(),
        ));
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(
                "shared-memory://dst-liveness-bound",
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            )
            .await
            .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("load");

        // The fixed oracle shape: real-clock bound around cross-thread work.
        tokio::time::resume();
        let lively = tokio::time::timeout(
            std::time::Duration::from_secs(120),
            Box::pin(db.ensure_indices_as(None)),
        )
        .await;
        tokio::time::pause();
        lively
            .expect("liveness bound tripped on a converging ensure_indices")
            .expect("ensure_indices");

        drop(_clock);
        drop(_ids);
    })
}

/// Companion regression: the harness's own closing phase with a ZERO-op
/// workload — the shape whose closing `ensure_indices` always has real
/// index work left (nothing built during the run), which the virtual-time
/// bound falsely killed.
#[test]
#[serial]
fn dst_liveness_zero_op_universe_control() {
    let sc = Scenario {
        seed: 7,
        ops: 0,
        ..Default::default()
    };
    let report = run_universe("shared-memory://dst-f2-control", &sc);
    assert_eq!(report.crashes, 0);
}

/// First contact: two writers race on one root from separate OS
/// threads, zero faults, disjoint-then-overlapping keys. ENVELOPE = bite +
/// oracles-hold: no replay assertion — the oracles judged are the
/// interleaving-robust set (legal-rejection-only en route, OCC uniqueness,
/// attributed serialization: no lost update / no phantom / program order /
/// exact final state, two-channel final audit). The judge's own seeded
/// blindness proofs are unit tests in `concurrent.rs`.
#[test]
#[serial]
fn dst_concurrent_two_writers_first_contact() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    // Every universe below is FULLY judged (the run panics on any oracle
    // red); the escalation loop only exists for the interleaving-evidence
    // demand: at least one universe in the seed budget must actually
    // alternate writers, or the whole pin was a sequential universe wearing
    // a concurrent name (vacuous green — the honesty-audit shape).
    let mut interleaved = false;
    for seed in dst_seeds(&[24_001, 24_002, 24_003, 24_004, 24_005]) {
        let root = format!("shared-memory://dst-s24-first-contact-{seed}");
        let sc = ConcurrentScenario {
            seed,
            writers: 2,
            ops_per_writer: 12,
            maintenance_ops: 0,
            schema_ops: 0,
            kill_writer: None,
            branch_cycles: 0,
            readers: 0,
            writer_fault_pct: 0,
            seam_schedule: false,
            park_deleter_hold: false,
        };
        let report = run_concurrent_universe(&root, &sc);
        assert_eq!(
            report.committed, 24,
            "every claimed write must commit (progress under contention)"
        );
        assert_eq!(
            report.attributed.len(),
            24,
            "every committed write must attribute to exactly one commit"
        );
        println!(
            "dst s24 first contact [seed={seed}]: committed={} occ_retries={} \
             alternations={} (interleaving is not seed-determined)",
            report.committed, report.occ_retries, report.alternations
        );
        if report.alternations >= 1 {
            interleaved = true;
            break;
        }
    }
    assert!(
        interleaved,
        "no universe in the seed budget interleaved writers — the start \
         barrier is not producing overlap; the concurrency claim is vacuous"
    );
}

/// the contention instrument: more writers, more shared-key
/// traffic, several seeds. `#[ignore]` (run explicitly) — first-contact
/// coverage rides the pinned test above; this is the hunt arm.
#[test]
#[serial]
#[ignore = "instrument: run explicitly for a concurrent hunt pass"]
fn dst_concurrent_contention_hunt() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    for seed in dst_seeds(&[24_101, 24_102, 24_103, 24_104, 24_105]) {
        let root = format!("shared-memory://dst-s24-hunt-{seed}");
        let sc = ConcurrentScenario {
            seed,
            writers: 4,
            ops_per_writer: 20,
            maintenance_ops: 0,
            schema_ops: 0,
            kill_writer: None,
            branch_cycles: 0,
            readers: 0,
            writer_fault_pct: 0,
            seam_schedule: false,
            park_deleter_hold: false,
        };
        let report = run_concurrent_universe(&root, &sc);
        println!(
            "dst s24 hunt [seed={seed}]: committed={} occ_retries={} commits={} \
             alternations={}",
            report.committed,
            report.occ_retries,
            report.attributed.len(),
            report.alternations
        );
    }
}

/// ARM 1 — maintenance as a writer role: a dedicated actor races
/// Optimize / Cleanup(keep_versions=1) / ensure_indices against two data
/// writers — the SQLite writer×checkpointer topology (Breaking-the-WAL
/// signal). STRICT first-contact surface: any non-Conflict maintenance
/// rejection reds naming the op; a live retention horizon (Cleanup retiring
/// history mid-race) is expected and legal — the pre-horizon claims get the
/// membership judge, the suffix keeps exact reconstruction. `#[ignore]`
/// until the outcome surface is known (promotion decision after triage).
#[test]
#[serial]
#[ignore = "instrument: arm-1 first contact — run explicitly"]
fn dst_maintenance_actor_first_contact() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    for seed in dst_seeds(&[24_201, 24_202, 24_203]) {
        let root = format!("shared-memory://dst-s24-maint-{seed}");
        let sc = ConcurrentScenario {
            seed,
            writers: 2,
            ops_per_writer: 12,
            maintenance_ops: 8,
            schema_ops: 0,
            kill_writer: None,
            branch_cycles: 0,
            readers: 0,
            writer_fault_pct: 0,
            seam_schedule: false,
            park_deleter_hold: false,
        };
        let report = run_concurrent_universe(&root, &sc);
        assert_eq!(report.committed, 24, "every data write must commit");
        assert_eq!(
            report.maintenance_committed, 8,
            "every maintenance op must complete"
        );
        println!(
            "dst s24 maint [seed={seed}]: committed={} occ_retries={} \
             maintenance(committed={} retries={} cleanups={} commits={}) \
             below_horizon={} alternations={}",
            report.committed,
            report.occ_retries,
            report.maintenance_committed,
            report.maintenance_retries,
            report.maintenance_cleanups,
            report.maintenance_commits,
            report.below_horizon,
            report.alternations
        );
    }
}

/// Schema apply racing live writers — the deterministic coverage the
/// shared/exclusive schema gate ships with (RFC 2026-09-18-shared-schema-gate;
/// before it, writers-racing-apply had NO DST coverage). A dedicated schema
/// actor performs monotone additive applies (each takes the gate's EXCLUSIVE
/// side, draining every writer's shared permit) while two data writers race
/// under shared permits. Oracles: every writer claim commits (no wedge under
/// schema contention), every apply commits (writers cannot starve the
/// exclusive side), each apply lands exactly one empty-person-diff era
/// commit, and — in every seed — the writers genuinely interleaved
/// (`alternations` ≥ 1) and at least one apply landed between two writer
/// commits (`era_commits_between_data` ≥ 1); otherwise the green is
/// vacuous. Plain mode only:
/// an apply's table rewrite runs on the single `lance-cpu` pool thread,
/// which the seam arbiter deliberately cannot see, so under the seam
/// scheduler its stall budget trips on a loaded machine (measured: 0, 4,
/// 12, 18 or 27 escapes across runs of one seed). The strict-replay claim
/// for this arm (`sched_escapes == 0`) is therefore the hunt's, run
/// explicitly on an idle machine; the permits' turn/epoch protocol itself
/// is pinned by `dst_seam_scheduler_bite_and_replay`.
#[test]
#[serial]
fn dst_schema_apply_racing_writers_first_contact() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    for seed in dst_seeds(&[24_301, 24_302, 24_303]) {
        let root = format!("shared-memory://dst-s24-schema-{seed}");
        let sc = ConcurrentScenario {
            seed,
            writers: 2,
            ops_per_writer: 12,
            maintenance_ops: 0,
            schema_ops: 3,
            kill_writer: None,
            branch_cycles: 0,
            readers: 1,
            writer_fault_pct: 0,
            seam_schedule: false,
            park_deleter_hold: false,
        };
        let report = run_concurrent_universe(&root, &sc);
        assert_eq!(
            report.committed, 24,
            "every data write must commit despite schema contention"
        );
        assert_eq!(
            report.schema_committed, 3,
            "every schema apply must commit; writers cannot starve the exclusive side"
        );
        assert_eq!(
            report.maintenance_commits, 3,
            "each apply lands exactly one empty-person-diff era commit"
        );
        assert!(
            report.alternations >= 1,
            "seed {seed}: the writers never interleaved — a vacuous green for the \
             concurrency claim"
        );
        assert!(
            report.era_commits_between_data >= 1,
            "seed {seed}: no schema apply landed between two writer commits — the \
             SchemaContention handshake did not hold"
        );
        println!(
            "dst s24 schema [seed={seed}]: committed={} occ_retries={} \
             schema(committed={} retries={}) alternations={} applies_between_writes={}",
            report.committed,
            report.occ_retries,
            report.schema_committed,
            report.schema_retries,
            report.alternations,
            report.era_commits_between_data
        );
    }
}

/// The schema-arm hunt instrument: wider seeds, scheduler on, faults on —
/// run explicitly when hunting interleavings around the shared/exclusive
/// boundary (`OMNIGRAPH_DST_SEEDS` widens the search). No readers: a reader
/// opens read-only handles, which take the schema gate's exclusive side with
/// no arbiter hook, so their gate transitions would fall outside the turns
/// that `sched_escapes == 0` certifies.
#[test]
#[serial]
#[ignore = "hunt: schema-apply-vs-writers interleaving search — run explicitly"]
fn dst_schema_apply_racing_writers_hunt() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    // 24_304 is the first-contact scenario's own shape under the scheduler
    // (see the pin for why strict replay is a hunt claim for this arm).
    for seed in dst_seeds(&[
        24_304, 24_310, 24_311, 24_312, 24_313, 24_314, 24_315, 24_316, 24_317,
    ]) {
        let root = format!("shared-memory://dst-s24-schema-hunt-{seed}");
        let sc = ConcurrentScenario {
            seed,
            writers: 3,
            ops_per_writer: 10,
            maintenance_ops: 0,
            schema_ops: 4,
            kill_writer: None,
            branch_cycles: 0,
            readers: 0,
            writer_fault_pct: 10,
            seam_schedule: true,
            park_deleter_hold: false,
        };
        let report = run_concurrent_universe(&root, &sc);
        assert_eq!(report.committed, 30);
        assert_eq!(report.schema_committed, 4);
        assert_eq!(report.sched_escapes, 0, "strict replay must hold");
        println!(
            "dst s24 schema-hunt [seed={seed}]: committed={} schema(committed={} \
             retries={}) faults={} alternations={} sched(turns={} escapes={})",
            report.committed,
            report.schema_committed,
            report.schema_retries,
            report.writer_faults_injected,
            report.alternations,
            report.sched_turns,
            report.sched_escapes
        );
    }
}

/// ARM 2 — crash one writer mid-op while the other keeps racing:
/// writer 0's adapter-realm storage dies at its k-th write-class call
/// (post-mortem refusal, no revive — the one-participant process-death
/// analog), its in-flight op becomes an Indeterminate (indefinite) claim,
/// and the SURVIVOR meets whatever residue the death left LIVE — a typed
/// `RecoveryRequired` is legal for it (reopen + retry, the recovery-barrier
/// remedy; a failing reopen reds as the failing-reopen shape). At final audit the
/// fresh reopen must heal all residue. Three k values probe
/// different depths of the dying op's write ladder.
#[test]
#[serial]
#[ignore = "instrument: arm-2 first contact — run explicitly"]
fn dst_crash_one_writer_first_contact() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    for (seed, kill_at) in [(24_301u64, 6usize), (24_302, 13), (24_303, 21)] {
        let root = format!("shared-memory://dst-s24-crash-{seed}");
        let sc = ConcurrentScenario {
            seed,
            writers: 2,
            ops_per_writer: 12,
            maintenance_ops: 0,
            schema_ops: 0,
            kill_writer: Some((0, kill_at)),
            branch_cycles: 0,
            readers: 0,
            writer_fault_pct: 0,
            seam_schedule: false,
            park_deleter_hold: false,
        };
        let report = run_concurrent_universe(&root, &sc);
        assert!(
            report.dead_writer_hit,
            "the kill never fired — k={kill_at} beyond writer 0's write count"
        );
        // The survivor must complete its whole life regardless of the
        // peer's death.
        let survivor_committed = report.attributed.iter().filter(|a| a.writer == 1).count();
        assert_eq!(
            survivor_committed, 12,
            "survivor lost writes after the peer's death"
        );
        println!(
            "dst s24 crash [seed={seed} k={kill_at}]: committed={} indeterminate={} \
             dead_label={:?} recovery_reopens={} occ_retries={} alternations={}",
            report.committed,
            report.indeterminate,
            report.dead_writer_label,
            report.recovery_reopens,
            report.occ_retries,
            report.alternations
        );
    }
}

/// ARM 3 — branch verbs under concurrency: a dedicated BRANCH
/// ACTOR cycles fork→write-on-branch→merge-to-main→delete while two data
/// writers race main. This is the territory the sequential suite's real
/// findings live in (#473's merge-publisher collision, the born-on-both
/// fork-then-merge duplication, the read-corruption first-branch-write) — now with
/// live contention. STRICT surface: only `kind: Conflict` legal on any
/// verb; #473's permanent-collision shape would red naming the merge.
/// Judgment: branch writes are ordinary Committed claims — a merge that
/// drops one reds as LOST UPDATE; merge commits attribute as whole cycles.
#[test]
#[serial]
#[ignore = "instrument: arm-3 first contact — run explicitly"]
fn dst_branch_actor_first_contact() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    for seed in dst_seeds(&[24_401, 24_402, 24_403]) {
        let root = format!("shared-memory://dst-s24-branch-{seed}");
        let sc = ConcurrentScenario {
            seed,
            writers: 2,
            ops_per_writer: 12,
            maintenance_ops: 0,
            schema_ops: 0,
            kill_writer: None,
            branch_cycles: 4,
            readers: 0,
            writer_fault_pct: 0,
            seam_schedule: false,
            park_deleter_hold: false,
        };
        let report = run_concurrent_universe(&root, &sc);
        assert_eq!(
            report.committed,
            24 + 12,
            "24 main writes + 12 branch writes"
        );
        assert_eq!(report.branch_merges, 4, "every cycle must merge");
        println!(
            "dst s24 branch [seed={seed}]: committed={} branch(writes={} merges={} \
             retries={}) occ_retries={} alternations={} commits={}",
            report.committed,
            report.branch_committed,
            report.branch_merges,
            report.branch_retries,
            report.occ_retries,
            report.alternations,
            report.attributed.len()
        );
    }
}

/// the VOLUME arm: every concurrent shape in one portfolio per
/// seed (base race, maintenance actor, crash-one-writer, branch actor, and
/// the branch×maintenance combo), seeds injectable via `OMNIGRAPH_DST_SEEDS`
/// for sharded fleet passes. Each universe is fully judged; this test is the
/// unit the fleet wrapper invokes.
#[test]
#[serial]
#[ignore = "instrument: concurrent fleet arm — run explicitly (OMNIGRAPH_DST_SEEDS to scale)"]
fn dst_concurrent_fleet() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    // OMNIGRAPH_DST_SEAM_SCHEDULE=1 runs the whole portfolio
    // under the storage-call arbiter — every failure is then a REPLAYABLE
    // seed (escapes==0 by construction with the write-gate seam), and the pass
    // measures attribution + escape profiles across all arms.
    let seam = std::env::var("OMNIGRAPH_DST_SEAM_SCHEDULE").is_ok();
    for seed in dst_seeds(&[24_501, 24_502, 24_503, 24_504, 24_505]) {
        let base = ConcurrentScenario {
            seed,
            writers: 3,
            ops_per_writer: 10,
            maintenance_ops: 0,
            schema_ops: 0,
            kill_writer: None,
            branch_cycles: 0,
            // Readers in EVERY fleet arm — live differential reads during
            // the storm (the nobody-reads-during-the-storm hole).
            readers: 2,
            writer_fault_pct: 0,
            seam_schedule: seam,
            park_deleter_hold: false,
        };
        let arms: [(&str, ConcurrentScenario); 8] = [
            ("race", base.clone()),
            // Schema arms: plain mode only (the first-contact pin says why).
            (
                "schema",
                ConcurrentScenario {
                    schema_ops: 3,
                    seam_schedule: false,
                    ..base.clone()
                },
            ),
            (
                "schema+maint",
                ConcurrentScenario {
                    schema_ops: 3,
                    maintenance_ops: 4,
                    seam_schedule: false,
                    ..base.clone()
                },
            ),
            (
                "maint",
                ConcurrentScenario {
                    maintenance_ops: 6,
                    ..base.clone()
                },
            ),
            (
                "crash",
                ConcurrentScenario {
                    schema_ops: 0,
                    kill_writer: Some((0, 7 + (seed as usize % 17))),
                    ..base.clone()
                },
            ),
            (
                "branch",
                ConcurrentScenario {
                    branch_cycles: 3,
                    ..base.clone()
                },
            ),
            (
                "branch+maint",
                ConcurrentScenario {
                    branch_cycles: 3,
                    maintenance_ops: 4,
                    ..base.clone()
                },
            ),
            (
                "storm",
                // Faults in the race: whole-call injected faults on every
                // writer's storage while they contend — the fourth named
                // hole. Retried like conflicts; RecoveryRequired legal.
                ConcurrentScenario {
                    writer_fault_pct: 8,
                    ..base.clone()
                },
            ),
        ];
        for (arm, sc) in arms {
            let root = format!("shared-memory://dst-s24-fleet-{seed}-{arm}");
            let report = run_concurrent_universe(&root, &sc);
            println!(
                "dst s24 fleet [seed={seed} arm={arm}]: committed={} occ_retries={} \
                 alternations={} reopens={} below_horizon={} islands={} reader_rounds={} \
                 faults={} fault_retries={} sched(turns={} escapes={} lance={} unattr={})",
                report.committed,
                report.occ_retries,
                report.alternations,
                report.recovery_reopens,
                report.below_horizon,
                report.islands,
                report.reader_rounds,
                report.writer_faults_injected,
                report.fault_retries,
                report.sched_turns,
                report.sched_escapes,
                report.sched_lance_turns,
                report.sched_unattributed
            );
        }
    }
}

/// the seam-granularity deterministic scheduler (the
/// storage-call arbiter): with `seam_schedule` on, every mutating actor's
/// adapter call waits at ONE seeded serialization point, so the
/// storage-visible interleaving is a function of the seed. The pin runs
/// the same scenario twice and demands identical grant sequences,
/// attributed serializations, and end states; a different seed must move
/// the grant sequence (the arbiter is seed-driven, not arrival-driven).
/// Readers stay ungated at v1 (declared); the Lance realm IS gated
/// (asserted below); escape semantics: the write-gate comment inline.
#[test]
#[serial]
fn dst_seam_scheduler_bite_and_replay() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    let sc = ConcurrentScenario {
        seed: 32_001,
        writers: 2,
        ops_per_writer: 8,
        maintenance_ops: 0,
        schema_ops: 0,
        kill_writer: None,
        branch_cycles: 0,
        readers: 0,
        writer_fault_pct: 0,
        seam_schedule: true,
        park_deleter_hold: false,
    };
    let r1 = run_concurrent_universe("shared-memory://dst-s32-a", &sc);
    let r2 = run_concurrent_universe("shared-memory://dst-s32-b", &sc);
    assert!(
        r1.sched_turns > 0,
        "the gate never granted a turn — vacuous"
    );
    // THE WRITE-GATE SEAM (`dst_gate`): engine-gate waiting happens AT the
    // arbiter (one try-acquire per turn), so no actor is ever parked where
    // the arbiter can't see it — escapes are 0 BY CONSTRUCTION (pre-seam:
    // 27–454 structural escapes). An escape means a true wedge or an
    // arrival-order leak: triage, don't loosen.
    assert_eq!(
        (r1.sched_escapes, r2.sched_escapes),
        (0, 0),
        "escapes fired under the write-gate seam — a wedge or an \
         arrival-order leak"
    );
    assert_eq!(
        r1.grant_log, r2.grant_log,
        "same seed, different grant sequence — the arbiter leaked arrival \
         order"
    );
    assert_eq!(
        r1.attributed, r2.attributed,
        "same grant sequence, different serialization — ungated \
         nondeterminism reached the store"
    );
    assert_eq!(r1.end_state, r2.end_state, "end states diverged");
    // Second-increment bite: the LANCE realm takes turns through the same
    // arbiter (measured 2026-08-13: ~90% of all gated calls — 2,664 of
    // 2,989 at this seed — and unattributed == 0: every Lance-realm call
    // ran inline on an actor's named thread at this quiesced shape).
    assert!(
        r1.sched_lance_turns > 0,
        "the Lance realm took no turns — the provider gate is not biting"
    );
    // TODO(#527): sched_unattributed is printed, not asserted — the
    // fail-closed assert is a v2 issue.
    println!(
        "dst seam-sched [seed={}]: turns={} escapes={} lance_turns={} unattributed={} \
         alternations={} occ_retries={} (storage-visible interleaving \
         seed-ordered, replay held)",
        sc.seed,
        r1.sched_turns,
        r1.sched_escapes,
        r1.sched_lance_turns,
        r1.sched_unattributed,
        r1.alternations,
        r1.occ_retries
    );
    // Non-vacuity: the arbiter is seed-driven.
    let r3 = run_concurrent_universe(
        "shared-memory://dst-s32-c",
        &ConcurrentScenario { seed: 32_002, ..sc },
    );
    assert_ne!(
        r1.grant_log, r3.grant_log,
        "a different seed left the grant sequence unchanged — the schedule \
         is not seed-driven"
    );
}

/// THE OPTIMIZE-VS-BRANCH-DELETE repro: Optimize racing legal branch
/// churn surfaces raw untyped
/// `Lance("Not found: __manifest/_refs/branches/<b>.json", refs.rs)`.
/// Mechanism (read from optimize.rs): `optimize_all_tables` gates schema +
/// MAIN + tables@main only — CLEANUP acquires ALL branch guards
/// (optimize.rs:1086), optimize deliberately does not — yet its physical
/// work makes Lance walk `__manifest`'s branch refs, so a concurrent
/// `branch_delete` can remove a ref between Lance's listing and its read.
/// The window is INSIDE lance-9.0.0 (list→read; no engine failpoint can
/// pause it) and needs the full contention shape to open: a minimal
/// two-thread optimize×churn loop did NOT reproduce in 80 rounds (the
/// minimal-negative instrument below), so the reproducer IS the fleet's
/// branch+maint universe, looped over seeds until the specific panic shape
/// appears. NOTE: run standalone (unquiesced Lance pools widen the window;
/// in-suite earlier tests pin the pools to one thread).
#[test]
#[serial]
#[ignore = "instrument: optimize-race repro — run explicitly, STANDALONE"]
fn dst_optimize_races_branch_delete() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    let mut caught: Option<String> = None;
    // 25004 = the fleet's known hit; the rest sample its neighborhood. The
    // fleet hit this shape on 8 of 60 seeds, so 30 universes ≈ 99% odds.
    let mut probe_seeds = vec![25_004u64];
    probe_seeds.extend((0..29).map(|i| 27_000 + i * 7));
    for seed in probe_seeds {
        let root = format!("shared-memory://dst-f12-{seed}");
        let sc = ConcurrentScenario {
            seed,
            writers: 3,
            ops_per_writer: 10,
            maintenance_ops: 4,
            schema_ops: 0,
            kill_writer: None,
            branch_cycles: 3,
            readers: 0,
            writer_fault_pct: 0,
            seam_schedule: false,
            park_deleter_hold: false,
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_concurrent_universe(&root, &sc)
        }));
        match result {
            Ok(_) => {}
            Err(panic) => {
                let msg = omnigraph_dst::harness::panic_message(&*panic);
                if msg.contains("Not found") && msg.contains("_refs/branches/") {
                    println!("OPTIMIZE-RACE REPRODUCED [seed={seed}]: {msg}");
                    caught = Some(msg);
                    break;
                }
                // Any other panic is its own story — surface it.
                std::panic::resume_unwind(panic);
            }
        }
    }
    assert!(
        caught.is_some(),
        "the race did NOT reproduce across 30 branch+maint universes — either \
         run this STANDALONE (quiesced pools narrow the window) or the engine now \
         tolerates/classifies the vanished ref (then flip this into a \
         clean-behavior pin)"
    );
}

/// The SCHEDULED hunt for the optimize-race: with the
/// arbiter gating BOTH realms, the interleaving is a
/// function of the seed, so the fleet's machine-load lottery (
/// ~0.3%/universe, 12 contending processes required) becomes a SEED
/// ENUMERATION: small two-actor universes (data writers on main — their
/// `__manifest` writes walk the branch refs — racing a branch actor whose
/// cycles end in `branch_delete`), one seed after another, each fully
/// seed-ordered. Any seed that fires IS a deterministic repro by
/// construction — and each hit is immediately replayed at the same seed to
/// prove it (the measured-replay-identity envelope extended to the bug
/// itself). A clean search is an INFORMATIVE NEGATIVE: the list→get window
/// would then be sub-gate (inside one Lance call) or engine-gate-masked at
/// this granularity — record either verdict.
#[test]
#[serial]
#[ignore = "instrument: optimize-race scheduled seed search — run explicitly"]
fn dst_optimize_races_branch_delete_seed_search() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    let base: u64 = std::env::var("DST_RACE_BASE")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(33_000);
    let count: u64 = std::env::var("DST_RACE_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(60);
    let mut hits: Vec<u64> = Vec::new();
    let mut replays_fired = 0usize;
    for i in 0..count {
        let seed = base + i;
        let sc = ConcurrentScenario {
            seed,
            writers: 2,
            ops_per_writer: 6,
            maintenance_ops: 0,
            schema_ops: 0,
            kill_writer: None,
            branch_cycles: 3,
            readers: 0,
            writer_fault_pct: 0,
            seam_schedule: true,
            park_deleter_hold: false,
        };
        let root = format!("shared-memory://dst-f12s-{seed}");
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_concurrent_universe(&root, &sc)
        }));
        match result {
            Ok(_) => {}
            Err(p) => {
                let msg = omnigraph_dst::harness::panic_message(&*p);
                if msg.contains("Not found") && msg.contains("_refs/branches/") {
                    println!("OPTIMIZE-RACE SCHEDULED HIT [seed={seed}]: {msg}");
                    // The whole point: the same seed must fire again.
                    let root2 = format!("shared-memory://dst-f12s-{seed}-replay");
                    let replay = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        run_concurrent_universe(&root2, &sc)
                    }));
                    match replay {
                        Err(p2) => {
                            let m2 = omnigraph_dst::harness::panic_message(&*p2);
                            let again = m2.contains("Not found") && m2.contains("_refs/branches/");
                            if again {
                                replays_fired += 1;
                            }
                            println!(
                                "OPTIMIZE-RACE REPLAY [seed={seed}]: fired_again={again}: {m2}"
                            );
                        }
                        Ok(_) => println!(
                            "OPTIMIZE-RACE REPLAY [seed={seed}]: did NOT re-fire — \
                             ungated nondeterminism reached the window; triage \
                             before pinning"
                        ),
                    }
                    hits.push(seed);
                    if hits.len() >= 3 {
                        break; // three deterministic candidates is plenty
                    }
                } else {
                    // Any other red is its own story — surface it.
                    std::panic::resume_unwind(p);
                }
            }
        }
        if (i + 1) % 10 == 0 {
            println!(
                "dst race-search progress: {}/{count} seeds, {} hits",
                i + 1,
                hits.len()
            );
        }
    }
    println!(
        "dst race-search COMPLETE: hits={hits:?} replays_fired={replays_fired}/{}",
        hits.len()
    );
    assert!(
        !hits.is_empty(),
        "no scheduled hit across {count} seeds from base {base} — INFORMATIVE \
         NEGATIVE (the window is sub-gate or engine-gate-masked at this \
         granularity): widen the range via \
         DST_RACE_BASE/DST_RACE_SEEDS before concluding"
    );
}

/// The DIRECTED-HOLD repro attempt for the optimize-race,
/// park-the-deleter form. The uniform seed search and the park-the-writer
/// hold both missed (deletes are ~6 of the branch actor's ~2,000 refs
/// calls, so released holds were almost never deletes). This form
/// FORCES the sandwich from the rare side: the branch actor's ref-DELETE
/// parks at the gate until a writer's LISTING of the branches dir
/// completes, then springs as the very next grant — delete lands exactly
/// between that writer's list and its per-branch gets. Decisive either
/// way: a refs-shape panic = the deterministic repro (replay-checked);
/// zero hits with springs ALIGNED = the walk tolerates
/// delete-between-list-and-get at gate granularity (the window is
/// sub-gate, inside a single Lance call); starved-dominant = writers'
/// listings never coincide with parked deletes at all.
#[test]
#[serial]
#[ignore = "instrument: optimize-race directed-hold repro — run explicitly"]
fn dst_optimize_races_branch_delete_directed_hold() {
    use omnigraph_dst::concurrent::{ConcurrentScenario, run_concurrent_universe};
    let mut hit: Option<u64> = None;
    let mut profile: Vec<(u64, usize, usize, usize)> = Vec::new();
    for seed in [34_001u64, 34_002, 34_003, 34_004, 34_005] {
        let sc = ConcurrentScenario {
            seed,
            writers: 2,
            ops_per_writer: 6,
            maintenance_ops: 0,
            schema_ops: 0,
            kill_writer: None,
            branch_cycles: 3,
            readers: 0,
            writer_fault_pct: 0,
            seam_schedule: true,
            park_deleter_hold: true,
        };
        let root = format!("shared-memory://dst-f12h-{seed}");
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_concurrent_universe(&root, &sc)
        }));
        match result {
            Ok(r) => {
                println!(
                    "dst race-hold [seed={seed}]: no hit — parked={} aligned={} starved={} \
                     turns={} escapes={}",
                    r.sched_holds,
                    r.sched_hold_released,
                    r.sched_hold_starved,
                    r.sched_turns,
                    r.sched_escapes
                );
                profile.push((
                    seed,
                    r.sched_holds,
                    r.sched_hold_released,
                    r.sched_hold_starved,
                ));
            }
            Err(p) => {
                let msg = omnigraph_dst::harness::panic_message(&*p);
                if msg.contains("Not found") && msg.contains("_refs/branches/") {
                    println!("OPTIMIZE-RACE DIRECTED HIT [seed={seed}]: {msg}");
                    let root2 = format!("shared-memory://dst-f12h-{seed}-replay");
                    let replay = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        run_concurrent_universe(&root2, &sc)
                    }));
                    match replay {
                        Err(p2) => {
                            let m2 = omnigraph_dst::harness::panic_message(&*p2);
                            println!(
                                "OPTIMIZE-RACE DIRECTED REPLAY [seed={seed}]: fired_again={}: {m2}",
                                m2.contains("Not found") && m2.contains("_refs/branches/")
                            );
                        }
                        Ok(_) => {
                            println!("OPTIMIZE-RACE DIRECTED REPLAY [seed={seed}]: did NOT re-fire")
                        }
                    }
                    hit = Some(seed);
                    break;
                }
                std::panic::resume_unwind(p);
            }
        }
    }
    match hit {
        Some(seed) => println!("dst race-hold VERDICT: deterministic repro at seed {seed}"),
        None => {
            let (parked, aligned, starved) = profile
                .iter()
                .fold((0, 0, 0), |a, p| (a.0 + p.1, a.1 + p.2, a.2 + p.3));
            println!(
                "dst race-hold VERDICT: no hit across {} universes — parked={parked} \
                 aligned={aligned} starved={starved}; aligned-dominant with zero \
                 hits = the walk TOLERATES delete-between-list-and-get at gate \
                 granularity (the race window is sub-gate, inside a single Lance \
                 call); starved-dominant = listings never coincided with parked \
                 deletes.",
                profile.len()
            );
            assert!(
                parked > 0,
                "no ref-delete was ever parked — the branch actor's deletes did not \
                 cross the decorated store on this shape"
            );
        }
    }
}

/// The minimal two-thread collision loop that did NOT reproduce the race (kept
/// as the negative-evidence instrument: the fleet's surrounding
/// load is part of the trigger). Optimize with real work per round races a
/// create[+write]+delete churn; catches the raw refs shape if it ever
/// fires at this minimal load.
#[test]
#[serial]
#[ignore = "instrument: optimize-race minimal-load negative — run explicitly"]
fn dst_optimize_races_branch_delete_minimal_two_thread_negative() {
    let root = "shared-memory://dst-optimize-race";
    let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());

    // Setup: init + fixtures on this thread.
    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .rng_seed(tokio::runtime::RngSeed::from_bytes(
                &30_001u64.to_le_bytes(),
            ))
            .build_local(Default::default())
            .expect("setup runtime");
        let storage = storage.clone();
        runtime.block_on(async move {
            let db = session(
                Omnigraph::init_with_storage(
                    root,
                    TEST_SCHEMA,
                    storage.clone(),
                    InitOptions::default(),
                )
                .await
                .expect("init"),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
                .await
                .expect("fixtures");
            drop(db);
        });
    }

    let caught = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

    std::thread::scope(|scope| {
        // Thread A: optimize in a loop; catch the raw refs Not-found shape.
        {
            let storage = storage.clone();
            let caught = caught.clone();
            let stop = stop.clone();
            let barrier = barrier.clone();
            std::thread::Builder::new()
                .name("race-optimize".into())
                .stack_size(omnigraph_dst::harness::UNIVERSE_STACK_BYTES)
                .spawn_scoped(scope, move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_time()
                        .rng_seed(tokio::runtime::RngSeed::from_bytes(
                            &30_002u64.to_le_bytes(),
                        ))
                        .build_local(Default::default())
                        .expect("optimize runtime");
                    runtime.block_on(Box::pin(async move {
                        let db = session(
                            Omnigraph::open_with_storage(root, storage)
                                .await
                                .expect("optimize handle"),
                        );
                        barrier.wait();
                        'rounds: for round in 0..80u32 {
                            // Real work first: an optimize over an unchanged
                            // store is a near-no-op that never walks refs.
                            // Two mutations per round keep compaction honest
                            // (the fleet's hit had live data churn).
                            for (j, name) in ["Alice", "Bob"].iter().enumerate() {
                                let params = mixed_params(
                                    &[("$name", name)],
                                    &[("$age", (round as i64) * 2 + j as i64 + 1)],
                                );
                                let _ =
                                    mutate_main(&db, MUTATION_QUERIES, "set_age", &params).await;
                            }
                            // A table whose own planning or rewrite fails is a
                            // failed outcome in a successful report, so the
                            // finding can arrive either way.
                            let failures: Vec<String> = match Box::pin(
                                db.optimize_as(None, omnigraph::db::OptimizeRequest::default()),
                            )
                            .await
                            {
                                Ok(report) => report
                                    .datasets
                                    .iter()
                                    .filter_map(|table| table.failure.as_ref())
                                    .map(|err| format!("{err:?}"))
                                    .collect(),
                                Err(err) => vec![format!("{err:?}")],
                            };
                            for rendered in failures {
                                let raw_refs_not_found = rendered.contains("Not found")
                                    && rendered.contains("_refs/branches/");
                                if raw_refs_not_found {
                                    println!(
                                        "OPTIMIZE-RACE REPRODUCED (round {round}): \
                                         {rendered}"
                                    );
                                    caught.store(true, std::sync::atomic::Ordering::SeqCst);
                                    break 'rounds;
                                }
                                // Anything typed (Conflict et al.) is a legal
                                // maintenance rejection under churn — keep going.
                                assert!(
                                    rendered.contains("kind: Conflict"),
                                    "optimize failed with an UNEXPECTED shape \
                                     (neither the finding nor a typed Conflict): \
                                     {rendered}"
                                );
                            }
                            tokio::task::yield_now().await;
                        }
                        stop.store(true, std::sync::atomic::Ordering::SeqCst);
                    }));
                })
                .expect("spawn optimize thread");
        }
        // Thread B: branch create/delete churn until told to stop.
        {
            let storage = storage.clone();
            let stop = stop.clone();
            let barrier = barrier.clone();
            std::thread::Builder::new()
                .name("race-churn".into())
                .stack_size(omnigraph_dst::harness::UNIVERSE_STACK_BYTES)
                .spawn_scoped(scope, move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_time()
                        .rng_seed(tokio::runtime::RngSeed::from_bytes(
                            &30_003u64.to_le_bytes(),
                        ))
                        .build_local(Default::default())
                        .expect("churn runtime");
                    runtime.block_on(Box::pin(async move {
                        let db = session(
                            Omnigraph::open_with_storage(root, storage)
                                .await
                                .expect("churn handle"),
                        );
                        barrier.wait();
                        let mut i = 0u64;
                        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                            let name = format!("f12b{i}");
                            // Churn tolerates typed conflicts with the racing
                            // optimize; anything raw would be its own finding.
                            if let Err(err) = Box::pin(db.branch_create(&name)).await {
                                let rendered = format!("{err:?}");
                                assert!(
                                    rendered.contains("kind: Conflict"),
                                    "branch_create illegal rejection under optimize \
                                     churn: {rendered}"
                                );
                                tokio::task::yield_now().await;
                                continue;
                            }
                            // The fleet's cb0 CARRIED DATA — an empty branch's
                            // ref may never enter optimize's walked set. One
                            // write on the branch mints the real fork/ref
                            // state before the delete removes it.
                            let params = mixed_params(
                                &[("$name", format!("f12p{i}").as_str())],
                                &[("$age", 77)],
                            );
                            let _ =
                                mutate_on(&db, &name, MUTATION_QUERIES, "insert_person", &params)
                                    .await;
                            if let Err(err) = Box::pin(db.branch_delete(&name)).await {
                                let rendered = format!("{err:?}");
                                assert!(
                                    rendered.contains("kind: Conflict"),
                                    "branch_delete illegal rejection under optimize \
                                     churn: {rendered}"
                                );
                            }
                            i += 1;
                            tokio::task::yield_now().await;
                        }
                    }));
                })
                .expect("spawn churn thread");
        }
    });

    // Minimal load is EXPECTED not to reproduce (see the test doc). If it
    // ever starts reproducing here, the repro just got simpler — flag it.
    if caught.load(std::sync::atomic::Ordering::SeqCst) {
        panic!(
            "the race now reproduces at MINIMAL load — simplify the \
             repro instrument to this shape"
        );
    }
    println!("optimize-race minimal-load negative HELD (80 rounds, no reproduction)");
}

/// SAME-RULER FLOOR CELLS (the #503 reconciliation): the
/// fresh-store single-op profile per op kind — one sampled op on a
/// just-initialized fixture, counted under the same slot-armed ledger as
/// the golden. This is the marginal-cost shape #503 measures (one insert
/// on a fresh fixture), so per-kind cells here are directly comparable to
/// its per-op contract after the boundary alignment (`l.*` rows only;
/// named residual: #503's fixture is INDEXED, this fixture is not — no
/// ensure_indices in universe setup).
///
/// Seed-searches 1-op universes until every op kind the sampler can open
/// with has a cell, then prints each kind's table once. Deterministic:
/// the (seed -> first op) map is fixed, so the found cells replay.
#[test]
#[serial]
#[ignore = "0044 analysis instrument — run by hand with --ignored"]
fn dst_bench_same_ruler_floor_probe() {
    let _s = omnigraph::seams::FailScenario::setup();
    // kind -> (seed, calls table); BTreeMap so the printout is stable.
    let mut cells: std::collections::BTreeMap<String, (u64, String)> = Default::default();
    for seed in 0..120u64 {
        let sc = Scenario {
            seed,
            ops: 1,
            ..Default::default()
        };
        let ledger = omnigraph_dst::cost::arm();
        let _ = run_universe(&format!("shared-memory://dst-same-ruler-{seed}"), &sc);
        let table = ledger.render_calls();
        omnigraph_dst::cost::disarm();
        // The single op's kind is the one label that is not a harness
        // phase (phases are underscore-prefixed).
        let Some(kind) = table
            .lines()
            .filter_map(|l| l.split_whitespace().next())
            .find(|k| !k.starts_with('_'))
        else {
            continue;
        };
        cells
            .entry(kind.to_string())
            .or_insert_with(|| (seed, table));
    }
    for (kind, (seed, table)) in &cells {
        println!("=== single-op floor: {kind} (seed {seed}) ===\n{table}");
    }
    assert!(
        cells.contains_key("InsertV") && cells.contains_key("AddFriend"),
        "the two #503-comparable kinds must both surface in the seed range"
    );
}

/// WRITE CENSUS gate — the per-PR harness-honesty check (not ignored, so
/// dst.yml's plain `cargo test` runs it on every PR): two seeded
/// universes under the count-only probe, asserting per universe the
/// census equalities (counting rows == kill counter W; every bottom-listed
/// key recorded), coverage-map currency (no UNKNOWN kinds), the multipart
/// tripwire, and — across the pair — inventory currency (no NOVEL ops).
/// Never-fired arms are deliberately NOT asserted (no single workload
/// exercises every primitive); the full classified table lives in the
/// #[ignore]d dst_write_census_report instrument.
#[test]
#[serial]
fn dst_write_census_gate() {
    let mut observed: std::collections::BTreeSet<String> = Default::default();
    for seed in [11u64, 42] {
        omnigraph_dst::write_census::arm();
        let sc = Scenario {
            seed,
            ops: 12,
            die_at_write: Some(usize::MAX),
            ..Default::default()
        };
        let r = run_universe(&format!("shared-memory://dst-census-gate-{seed}"), &sc);
        let rows = omnigraph_dst::write_census::harvest().expect("census armed");
        let mut unknown: Vec<String> = Vec::new();
        for c in &rows {
            let class = omnigraph_dst::write_census::classify(&c.uri);
            if class == "UNKNOWN" {
                unknown.push(format!("{} {}", c.op, c.uri));
            }
            observed.insert(format!("{}:{}", c.realm, c.op));
        }
        assert!(
            unknown.is_empty(),
            "seed {seed}: unknown write kinds (coverage map out of date): {unknown:?}"
        );
        assert!(
            !observed.contains("lance:put_multipart"),
            "seed {seed}: multipart upload occurred — excluded from cut coverage \
             (CUT_COVERAGE_EXCLUSIONS); build the per-part hook first"
        );
        let (adapter_keys, lance_keys) =
            omnigraph_dst::write_census::harvest_final_keys().expect("bottom listings gathered");
        omnigraph_dst::write_census::assert_reconciles(
            &format!("seed {seed}"),
            &rows,
            r.writes_observed,
            &adapter_keys,
            &lance_keys,
        );
    }
    let (never_fired, novel) = omnigraph_dst::write_census::inventory_diff(&observed);
    assert!(
        novel.is_empty(),
        "ops observed that are missing from WRITE_PRIMITIVES (inventory stale): {novel:?}"
    );
    println!(
        "dst write census gate: 2 universes clean; {} inventory arms not fired by this workload: {:?}",
        never_fired.len(),
        never_fired
    );
    for (p, why) in omnigraph_dst::write_census::CUT_COVERAGE_EXCLUSIONS {
        println!("dst write census gate: CUT-COVERAGE EXCLUSION {p}: {why}");
    }
}

/// INSTRUMENT — WRITE CENSUS report (coverage-map classification): run
/// standard universes under the count-only kill probe (installs both
/// realms' wrappers, never dies), record every write-class call the
/// interposition sees, classify each key against the KNOWN-artifact
/// taxonomy, and print the per-universe table. UNKNOWN rows are printed
/// with their keys — each is a coverage-map work item, not an engine bug.
/// Run explicitly:
///   cargo test -p omnigraph-dst dst_write_census_report -- --ignored --nocapture
#[test]
#[serial]
#[ignore = "instrument: write census report (per-universe classification)"]
fn dst_write_census_report() {
    use std::collections::BTreeMap;
    let mut grand: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut grand_unknown: BTreeMap<String, usize> = BTreeMap::new();
    let mut grand_ops: std::collections::BTreeSet<String> = Default::default();
    for seed in [7u64, 11, 42, 77, 101] {
        omnigraph_dst::write_census::arm();
        let sc = Scenario {
            seed,
            ops: 24,
            die_at_write: Some(usize::MAX),
            ..Default::default()
        };
        let r = run_universe(&format!("shared-memory://dst-census-{seed}"), &sc);
        let rows = omnigraph_dst::write_census::harvest().expect("census armed");
        let counting_rows = rows.iter().filter(|c| c.counting).count();
        let adapter = rows.iter().filter(|c| c.realm == "adapter").count();
        let lance = rows.iter().filter(|c| c.realm == "lance").count();
        let mut by_class: BTreeMap<&'static str, usize> = BTreeMap::new();
        let mut by_op: BTreeMap<String, usize> = BTreeMap::new();
        let mut unknown: BTreeMap<String, usize> = BTreeMap::new();
        for c in &rows {
            let class = omnigraph_dst::write_census::classify(&c.uri);
            *by_class.entry(class).or_default() += 1;
            *grand.entry(class).or_default() += 1;
            *by_op.entry(format!("{}:{}", c.realm, c.op)).or_default() += 1;
            if class == "UNKNOWN" {
                *unknown.entry(format!("{} {}", c.op, c.uri)).or_default() += 1;
                *grand_unknown
                    .entry(format!("{} {}", c.op, c.uri))
                    .or_default() += 1;
            }
        }
        println!(
            "dst write census: seed {seed} | wrapper rows {} (adapter {adapter} + lance {lance}) \
             | counting {counting_rows} / harness-window {} | kill-counter W {}",
            rows.len(),
            rows.len() - counting_rows,
            r.writes_observed,
        );
        for (class, n) in &by_class {
            println!("dst write census:   {class:<24} {n}");
        }
        for (op, n) in &by_op {
            println!("dst write census:   op {op:<28} {n}");
        }
        grand_ops.extend(by_op.keys().cloned());
        for (key, n) in unknown.iter().take(20) {
            println!("dst write census:   UNKNOWN row x{n}: {key}");
        }

        // CHECK 1 — the coverage map is current: no UNKNOWN artifact kinds.
        assert!(
            unknown.is_empty(),
            "seed {seed}: unknown write kinds (coverage map out of date): {:?}",
            unknown.keys().collect::<Vec<_>>()
        );
        // CHECK 2 — multipart tripwire: per-part uploads bypass the
        // interposition (initiation-only hook); the moment a workload
        // takes the multipart path, this must flip loudly so the per-part
        // refinement gets built.
        assert!(
            !by_op.keys().any(|k| k.contains("put_multipart")),
            "seed {seed}: multipart upload occurred — excluded from cut \
             coverage (CUT_COVERAGE_EXCLUSIONS); build the per-part hook \
             before trusting this workload's coverage"
        );
        // CHECK 3 — the shared reconciliation battery (counting == W,
        // non-empty Lance listing, no bypass orphans) — one
        // implementation with the per-PR gate, so the two cannot drift.
        let (adapter_keys, lance_keys) =
            omnigraph_dst::write_census::harvest_final_keys().expect("bottom listings gathered");
        println!(
            "dst write census:   bottom count: adapter {} keys, lance {} keys",
            adapter_keys.len(),
            lance_keys.len(),
        );
        omnigraph_dst::write_census::assert_reconciles(
            &format!("seed {seed}"),
            &rows,
            r.writes_observed,
            &adapter_keys,
            &lance_keys,
        );
    }
    println!("dst write census: === grand totals across universes ===");
    for (class, n) in &grand {
        println!("dst write census:   {class:<24} {n}");
    }
    for (key, n) in grand_unknown.iter().take(40) {
        println!("dst write census:   UNKNOWN x{n}: {key}");
    }
    // Inventory diff, aggregated across the run's universes: never-fired
    // is report-only (no workload exercises every primitive); a novel op
    // is an arm the audit never saw — a staleness red.
    let (never_fired, novel) = omnigraph_dst::write_census::inventory_diff(&grand_ops);
    for p in &never_fired {
        println!("dst write census:   NEVER FIRED this run: {p}");
    }
    for (p, why) in omnigraph_dst::write_census::CUT_COVERAGE_EXCLUSIONS {
        println!("dst write census:   CUT-COVERAGE EXCLUSION {p}: {why}");
    }
    assert!(
        novel.is_empty(),
        "ops observed that are missing from WRITE_PRIMITIVES (inventory stale): {novel:?}"
    );
}

/// SOURCE GUARD (PR #527 review P1-2): no DST runtime path may mutate the
/// process environment after startup. The pool env arrives at process
/// start (cargo config [env] / parent Command::env); per-test toggles are
/// process-static atomics (`harness::debug_knobs`).
#[test]
fn dst_source_guard_no_runtime_env_mutation() {
    let banned_set = format!("set{}", "_var");
    let banned_remove = format!("remove{}", "_var");
    for path in omnigraph_dst::detectors::crate_rs_sources() {
        let text = std::fs::read_to_string(&path).expect("read source");
        for line in text.lines() {
            // Skip pure-comment lines so docs may NAME the banned calls;
            // any other line is checked whole (a hit inside a string or
            // trailing comment fails LOUD, the right direction for a
            // guard — a silent miss is the failure mode that matters).
            if line.trim_start().starts_with("//") {
                continue;
            }
            assert!(
                !line.contains(&banned_set) && !line.contains(&banned_remove),
                "{}: runtime process-env mutation is banned in the DST crate; \
                 use process-start env (cargo config [env] / Command::env) or \
                 harness::debug_knobs instead. Found: {line:?}",
                path.display()
            );
        }
    }
}

/// The graph's publication requests get a definite outcome under storage
/// faults a served write meets: a throttled transaction-file put is
/// `Unpublished`; a lost acknowledgement, an unanswered request and an
/// abandoned request that lands late each end in exactly one commit, through
/// the commit handler's re-issue; and a request no re-issue settles is in
/// doubt, with nothing visible. The next write on the same handle publishes.
#[tokio::test]
#[serial]
async fn dst_publication_requests_get_a_definite_outcome_issue_1067() {
    use omnigraph::error::CompletionEvidence;
    use omnigraph_dst::lance_faults::{
        PublicationFault, PublicationFaultMode, PublicationTarget, set_publication_fault,
    };

    #[derive(Debug, PartialEq)]
    enum Outcome {
        Committed,
        Unpublished,
        InDoubt,
    }

    omnigraph_dst::lance_faults::install();
    let reissues = omnigraph::manifest_request_reissues();
    let cases = [
        (
            PublicationTarget::TransactionFile,
            PublicationFaultMode::Throttled,
            1,
            Outcome::Unpublished,
        ),
        (
            PublicationTarget::ManifestVersion,
            PublicationFaultMode::LostAck,
            1,
            Outcome::Committed,
        ),
        (
            PublicationTarget::ManifestVersion,
            PublicationFaultMode::Unanswered,
            1,
            Outcome::Committed,
        ),
        (
            PublicationTarget::ManifestVersion,
            PublicationFaultMode::LandsLate(std::time::Duration::from_millis(50)),
            1,
            Outcome::Committed,
        ),
        (
            PublicationTarget::ManifestVersion,
            PublicationFaultMode::Unanswered,
            1 + reissues,
            Outcome::InDoubt,
        ),
    ];
    for (n, (target, mode, times, expected)) in cases.into_iter().enumerate() {
        let root = format!("shared-memory://dst-publication-{n}");
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = session(
            Omnigraph::init_with_storage(&root, TEST_SCHEMA, storage, InitOptions::default())
                .await
                .expect("init"),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("fixtures");
        let persons = count_rows(&db, "node:Person").await;
        let commits = db.list_commits(None).await.unwrap().len();
        let fault = PublicationFault::new(target, mode.clone(), times);
        set_publication_fault(Some(fault.clone()));
        let result = mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Faulted")], &[("$age", 1)]),
        )
        .await;
        set_publication_fault(None);
        assert_eq!(
            fault.hits(),
            times,
            "case {n}: the rule hit every request it aimed at"
        );
        // An abandoned request has had its chance to land.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let outcome = match &result {
            Ok(_) => Outcome::Committed,
            Err(error) if error.is_manifest_publish_in_doubt() => Outcome::InDoubt,
            Err(error) => {
                assert_eq!(
                    error.completion_evidence(),
                    Some(CompletionEvidence::Unpublished),
                    "case {n}: {error:?}"
                );
                Outcome::Unpublished
            }
        };
        assert_eq!(
            outcome, expected,
            "case {n} ({target:?}, {mode:?}): {result:?}"
        );
        let landed = usize::from(outcome == Outcome::Committed);
        assert_eq!(
            count_rows(&db, "node:Person").await,
            persons + landed,
            "case {n}"
        );
        assert_eq!(
            db.list_commits(None).await.unwrap().len(),
            commits + landed,
            "case {n}: exactly one commit or none"
        );
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "After")], &[("$age", 2)]),
        )
        .await
        .unwrap_or_else(|error| panic!("case {n}: the next write publishes: {error:?}"));
    }
}

/// Lose the serving owner after its conditional manifest create reached storage.
/// Keep the request itself alive while the real lease admits the next owner.
#[tokio::test]
#[serial]
async fn dst_main_claim_orders_a_dead_owners_manifest_put_issue_1528() {
    use omnigraph_cluster::{
        ClusterAdmissionPurpose, DeploymentCaller, DeploymentLookup, acquire_cluster_admission,
        apply_deployment, deployment_status, force_unlock_storage_root,
    };
    use omnigraph_dst::lance_faults::{
        PublicationFault, PublicationFaultMode, PublicationTarget, set_publication_fault,
    };
    use omnigraph_storage::simulated_bucket::{Provider, SimulatedBucket};

    async fn open_admitted(uri: &str, owner: &omnigraph_cluster::ClusterAdmission) -> Session {
        let db = Omnigraph::open_with_io_scope(uri, owner.io_scope().unwrap())
            .await
            .unwrap();
        session(owner.bind_graph(db).await.unwrap())
    }

    #[derive(PartialEq, Eq)]
    enum Delivery {
        BeforeClaim,
        AfterClaim,
        AfterCleanRelease,
    }

    omnigraph_dst::lance_faults::install();
    for (case, delivery) in [
        Delivery::BeforeClaim,
        Delivery::AfterClaim,
        Delivery::AfterCleanRelease,
    ]
    .into_iter()
    .enumerate()
    {
        let bucket_name = format!("dst-main-claim-{case}");
        let bucket = SimulatedBucket::new(Provider::S3);
        let _registered = bucket.answer_to(&[&bucket_name]).unwrap();
        let root = format!("s3://{bucket_name}/cluster");
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("test.pg"), TEST_SCHEMA).unwrap();
        std::fs::write(
            dir.path().join("cluster.yaml"),
            format!("version: 1\nstorage: {root}\ngraphs:\n  test:\n    schema: test.pg\n"),
        )
        .unwrap();
        let caller = DeploymentCaller::storage_owner(None);
        let applied = apply_deployment(dir.path(), None, &caller, |_, _, _| {})
            .await
            .unwrap();
        assert!(matches!(applied, DeploymentLookup::Complete { result } if result.converged));
        if let Some(id) = deployment_status(&root, None, &caller)
            .await
            .unwrap()
            .lock_id
        {
            force_unlock_storage_root(&root, &id).await.unwrap();
        }

        let admit = || acquire_cluster_admission(&root, ClusterAdmissionPurpose::Serve);
        let owner_a = admit().await.unwrap().unwrap();
        let uri = omnigraph_cluster::resolve_graph_storage_uri(&root, "test")
            .await
            .unwrap();
        let generation = owner_a.writer_generation();
        let a = open_admitted(&uri, &owner_a).await;
        assert_eq!(a.claim_branch_writer("main").await.unwrap(), 1);
        a.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
        a.branch_create("peer").await.unwrap();
        a.claim_branch_writer("peer").await.unwrap();
        mutate_on(
            &a,
            "peer",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Peer")], &[("$age", 1)]),
        )
        .await
        .unwrap();
        let main_history = a.list_commits(None).await.unwrap();
        let main_rows = person_rows(&a).await;
        let peer_history = a.list_commits(Some("peer")).await.unwrap();
        let peer_rows = person_rows_on(&a, "peer").await;

        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let fault = PublicationFault::new(
            PublicationTarget::ManifestVersion,
            PublicationFaultMode::Hold(sender),
            1,
        );
        set_publication_fault(Some(fault.clone()));
        let params = mixed_params(&[("$name", "Delayed")], &[("$age", 2)]);
        let (key, put) = tokio::select! {
            result = mutate_main(&a, MUTATION_QUERIES, "insert_person", &params) => {
                panic!("A's mutation finished without a pending manifest PUT: {result:?}");
            }
            received = receiver.recv() => received.unwrap(),
        };
        set_publication_fault(None);
        assert_eq!(fault.hits(), 1);
        assert!(
            key.as_ref().starts_with(&format!(
                "{}/__manifest/_versions/",
                uri.strip_prefix(&format!("s3://{bucket_name}/")).unwrap()
            )),
            "{key}"
        );
        // The selected future has dropped the entire mutation before its reply.
        // Dropping the lease keeper leaves A's held lock for the ordinary S3 takeover.
        drop(a);
        drop(owner_a);

        tokio::time::pause();
        let owner_b = admit().await.unwrap().unwrap();
        tokio::time::resume();
        assert_eq!(owner_b.writer_generation(), generation + 1);
        let b = open_admitted(&uri, &owner_b).await;
        let pending = if delivery == Delivery::BeforeClaim {
            put.await.expect("the original version is still free");
            None
        } else {
            Some(put)
        };
        assert_eq!(b.claim_branch_writer("main").await.unwrap(), 2);

        let (owner, successor) = if delivery == Delivery::AfterCleanRelease {
            drop(b);
            owner_b.release_after_settlement().await.unwrap();
            let owner_c = admit().await.unwrap().unwrap();
            assert_eq!(owner_c.writer_generation(), generation + 2);
            let c = open_admitted(&uri, &owner_c).await;
            (owner_c, c)
        } else {
            (owner_b, b)
        };
        if let Some(put) = pending {
            let error = put.await.expect_err("B took A's manifest version");
            match error {
                object_store::Error::AlreadyExists { path, .. } => assert_eq!(path, key.as_ref()),
                other => panic!("expected a failed create on {key}, got {other}"),
            }
        }
        if delivery == Delivery::AfterCleanRelease {
            // A already lost, even though C has yet to claim the graph.
            assert_eq!(successor.claim_branch_writer("main").await.unwrap(), 3);
        }
        let mut expected_rows = main_rows;
        let history = successor.list_commits(None).await.unwrap();
        if delivery == Delivery::BeforeClaim {
            expected_rows.push(("Delayed".into(), 2, -1));
            expected_rows.sort();
            assert_eq!(&history[1..], &main_history);
            assert_eq!(
                history[0].parent_commit_id.as_ref(),
                Some(&main_history[0].graph_commit_id)
            );
            let exact_commit = omnigraph::db::ReadTarget::snapshot(omnigraph::db::SnapshotId::new(
                &history[0].graph_commit_id,
            ));
            assert_eq!(
                person_rows_target(&successor, exact_commit).await,
                expected_rows
            );
        } else {
            assert_eq!(history, main_history);
        }
        assert_eq!(person_rows(&successor).await, expected_rows);
        assert_eq!(
            successor.list_commits(Some("peer")).await.unwrap(),
            peer_history
        );
        assert_eq!(person_rows_on(&successor, "peer").await, peer_rows);

        mutate_main(
            &successor,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Successor")], &[("$age", 3)]),
        )
        .await
        .unwrap();
        let next = successor.list_commits(None).await.unwrap();
        assert_eq!(&next[1..], &history);
        assert_eq!(
            next[0].parent_commit_id.as_ref(),
            Some(&history[0].graph_commit_id)
        );
        expected_rows.push(("Successor".into(), 3, -1));
        expected_rows.sort();
        assert_eq!(person_rows(&successor).await, expected_rows);
        drop(successor);
        owner.release_after_settlement().await.unwrap();
    }
}

/// LEASE TAKEOVER under seeded timing: an owner beats for a seeded while,
/// then dies with one heartbeat request in flight that storage applies late,
/// at a seeded moment that can fall before, during or after a successor's
/// watch. A beat that lands during the watch sends the successor away, which
/// is the safe direction; the successor that claims the lock does so only
/// after a lease and a half of silence since the last beat it saw, then
/// replaces the record by if-match on the version it read; and the dead
/// owner's beats that land after the claim fence nothing: the successor
/// keeps renewing, and a third process watching it refuses.
#[test]
#[serial]
fn dst_successor_takes_over_a_dead_owners_lease_issue_1067() {
    use omnigraph_cluster::lease_protocol::{
        LeaseKeeper, Watch, lease_dir, leased_lock_record, watch_and_claim,
    };
    use std::time::Duration;
    use tokio::time::Instant;

    const SECONDS: u32 = 30;
    let lease = Duration::from_secs(u64::from(SECONDS));
    for seed in 0..16u64 {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()))
            .enable_time()
            .start_paused(true)
            .build_local(Default::default())
            .expect("seeded paused runtime builds");
        runtime.block_on(async move {
            let mut rng = SplitMix64(seed ^ 0x004C_4541_5345);
            let store: Arc<dyn omnigraph_storage::StorageAdapter> =
                Arc::new(omnigraph_storage::ObjectStorageAdapter::in_memory());
            let root = "cluster";
            let lock_uri = format!("{root}/{}", omnigraph_cluster::CLUSTER_LOCK_FILE);
            let lock_sent = Instant::now();
            store
                .write_text(&lock_uri, &leased_lock_record("owner", SECONDS))
                .await
                .unwrap();
            let (_, version) = store
                .read_text_versioned(&lock_uri)
                .await
                .expect("the owner's record is visible");
            let owner = LeaseKeeper::start(
                store.clone(),
                root,
                &lock_uri,
                "owner",
                SECONDS,
                lock_sent,
                None,
            )
            .await
            .expect("the owner's first beat lands");
            tokio::time::sleep(Duration::from_millis(rng.below(90_000))).await;
            drop(owner);
            let died = Instant::now();
            let late = Duration::from_millis(rng.below(150_000));
            let late_beat = format!("{}/beat-{:020}.json", lease_dir(root, "owner"), u64::MAX);
            let landed = Arc::new(std::sync::Mutex::new(None));
            tokio::spawn({
                let store = store.clone();
                let landed = landed.clone();
                async move {
                    tokio::time::sleep(late).await;
                    store.write_text_if_absent(&late_beat, "{}").await.unwrap();
                    *landed.lock().unwrap() = Some(Instant::now());
                }
            });

            let mut attempts = 0;
            let claimed_at = loop {
                attempts += 1;
                assert!(attempts <= 4, "seed {seed}: a silent owner is taken over");
                let watching = Instant::now();
                match watch_and_claim(store.as_ref(), root, "owner", SECONDS, "successor")
                    .await
                    .unwrap()
                {
                    Watch::Silent => {
                        let claimed = Instant::now();
                        assert!(
                            claimed.duration_since(watching) >= lease * 3 / 2,
                            "seed {seed}: a claim waits out a lease and a half"
                        );
                        if let Some(at) = *landed.lock().unwrap() {
                            assert!(
                                at <= watching || claimed.duration_since(at) >= lease * 3 / 2,
                                "seed {seed}: no claim within a lease and a half of a seen beat"
                            );
                        }
                        break claimed;
                    }
                    Watch::Alive => {
                        assert!(
                            landed.lock().unwrap().is_some(),
                            "seed {seed}: only the late beat can send a successor away"
                        );
                    }
                }
            };
            assert!(
                claimed_at.duration_since(died) >= lease * 3 / 2,
                "seed {seed}"
            );

            let replaced = Instant::now();
            assert!(
                store
                    .write_text_if_match(
                        &lock_uri,
                        &leased_lock_record("successor", SECONDS),
                        &version
                    )
                    .await
                    .unwrap()
                    .is_some(),
                "seed {seed}: the successor's if-match applies"
            );
            let successor = LeaseKeeper::start(
                store.clone(),
                root,
                &lock_uri,
                "successor",
                SECONDS,
                replaced,
                None,
            )
            .await
            .expect("the successor's first beat lands");
            tokio::time::sleep(lease * 6).await;
            assert!(
                successor.fenced().borrow().is_none(),
                "seed {seed}: the dead owner's late beat fences nothing"
            );
            assert_eq!(
                watch_and_claim(store.as_ref(), root, "successor", SECONDS, "third")
                    .await
                    .unwrap(),
                Watch::Alive,
                "seed {seed}: a live successor keeps a third process out"
            );
        });
    }
}

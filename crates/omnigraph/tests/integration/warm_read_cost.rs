//! Cost-budget tests for the warm read path (Fix 1): a warm same-branch read
//! must perform no manifest or commit-graph opens, measured via the shared
//! `helpers::cost` harness at the object-store boundary (the LanceDB
//! IO-counted-test pattern; see docs/dev/testing.md). Guards invariant 15 (read
//! cost bounded by work, not history) for snapshot resolution, and invariant 6
//! (a warm reader still observes external commits).

use crate::helpers;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use lance_io::utils::tracking_store::IOTracker;
use omnigraph::Session;
use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::instrumentation::{ProbedStores, QueryIoProbes, with_query_io_probes};
use omnigraph::loader::LoadMode;
use omnigraph_catalog::TAIL_MAX_COMMITS;

use crate::helpers::cost::{ProbeHeadGate, cost_harness, last_manifest_reads, measure};
use crate::helpers::{
    MUTATION_QUERIES, TEST_QUERIES, TEST_SCHEMA, Traversal, commit_many, count_rows,
    first_column_sorted, init_and_load, mixed_params, mutate_branch, mutate_main, params, session,
    with_setting, with_traversal,
};

/// The one `__manifest` request a warm read's freshness probe leaves in the
/// tracker: its HEAD of the held version's manifest. Its HEAD of the next
/// version answers "not found", which the tracker does not record, and it
/// lists nothing; any other recorded request is a manifest open or scan.
fn assert_only_the_probe_head(manifest_reads: u64, context: &str) {
    let reads = last_manifest_reads();
    assert_eq!(manifest_reads, 1, "{context}: {reads:#?}");
    assert!(
        reads.len() == 1 && reads[0].contains("/_versions/") && reads[0].ends_with(".manifest"),
        "{context}: the one `__manifest` request is the probe's HEAD of the held version: {reads:#?}"
    );
}

/// A warm named-branch read's one recorded `__manifest` request: the probe's
/// HEAD of the held version in the branch tree, never a manifest body and no
/// witness beside it, since the branch's lifetime is in the tree's name.
fn assert_only_the_branch_probe_head(reads: &[String]) {
    assert!(
        reads.len() == 1
            && reads[0].contains("/tree/feature")
            && reads[0].contains("/_versions/")
            && reads[0].ends_with(".manifest"),
        "the one `__manifest` request is the probe's HEAD of the held branch version: {reads:#?}"
    );
}

/// A warm same-branch read must not open or scan `__manifest` and must not
/// open the commit graph, even at commit-history depth. Wrapped in
/// `cost_harness`, so `manifest_reads` is ground truth: the warm-coordinator
/// freshness probe rides the long-lived handle (which now carries the tracker),
/// and its HEAD of the held manifest version is the one request recorded, so
/// this also catches any future warm-handle scan a per-op tracker would miss.
/// Fails before Fix 1, where the read path re-opens a fresh coordinator and
/// scans both internal tables.
#[tokio::test]
async fn warm_same_branch_read_does_no_resolution_opens() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        // Deep history: warm-read resolution cost must be flat in commit count.
        commit_many(&db, 20).await;

        let (out, io) = measure(db.query_with_head(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "total_people",
            &params(&[]),
        ))
        .await;
        let (_, head) = out.unwrap();

        // A warm same-branch read opens nothing from the internal tables, even at
        // commit-history depth. Fix 1 reuses the coordinator (no re-open: 0
        // commit-graph opens, exactly 1 cheap version probe). Fix 2 opens the touched
        // data table by location+version instead of via the namespace, so the
        // per-table __manifest scan is gone too. Pre-fix, each of these is a deep scan
        // of an internal table that grows with commit count.
        assert_only_the_probe_head(
            io.manifest_reads,
            "warm same-branch read must not scan __manifest (resolution or per-table)",
        );
        assert_eq!(
            io.version_probes, 1,
            "warm same-branch read performs exactly one version probe"
        );
        let (resolved, io) = measure(db.resolve_snapshot("main")).await;
        let resolved = resolved.unwrap();
        assert_eq!(Some(resolved.as_str()), head.as_deref());
        assert_eq!(io.internal_open_count, 0);
        assert_eq!(io.manifest_scan_count, 0);
        assert_eq!(io.version_probes, 1);
        // A name that is not canonical is refused before any storage request.
        for branch in [" main ", " "] {
            let (resolved, io) = measure(db.resolve_snapshot(branch)).await;
            assert!(resolved.is_err(), "{branch:?}");
            assert_eq!(io.internal_open_count, 0);
            assert_eq!(io.manifest_scan_count, 0);
            assert_eq!(io.version_probes, 0);
        }
    })
    .await;
}

/// Reading a branch's storage-format stamp (`omnigraph snapshot`, the served
/// `GET /snapshot`) costs what any warm read costs: one version probe and no
/// `__manifest` read beyond its HEAD. The stamp comes from the snapshot's own manifest version,
/// so it describes the same graph version as the tables beside it, where the
/// stamp was once read by resolving the branch again and opening `__manifest`
/// at its newest version.
#[tokio::test]
async fn warm_stamp_read_costs_one_version_probe() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        commit_many(&db, 5).await;

        let (stamp, io) = measure(db.internal_schema_version_of(ReadTarget::branch("main"))).await;
        assert_eq!(
            stamp.unwrap(),
            omnigraph_catalog::INTERNAL_MANIFEST_SCHEMA_VERSION
        );
        assert_eq!(io.version_probes, 1, "{io:?}");
        assert_only_the_probe_head(io.manifest_reads, &format!("{io:?}"));
        assert_eq!(io.internal_open_count, 0, "{io:?}");

        let (pair, io) = measure(async {
            let snapshot = db.snapshot_of(ReadTarget::branch("main")).await?;
            let stamp = db.internal_schema_version_at(&snapshot).await?;
            Ok::<_, omnigraph::error::OmniError>((snapshot.graph_manifest_version(), stamp))
        })
        .await;
        let (version, stamp) = pair.unwrap();
        assert_eq!(stamp, omnigraph_catalog::INTERNAL_MANIFEST_SCHEMA_VERSION);
        assert_eq!(
            version,
            db.snapshot_of(ReadTarget::branch("main"))
                .await
                .unwrap()
                .graph_manifest_version()
        );
        assert_eq!(io.version_probes, 1, "{io:?}");
        assert_only_the_probe_head(io.manifest_reads, &format!("{io:?}"));
        assert_eq!(io.internal_open_count, 0, "{io:?}");
    })
    .await;
}

/// A multi-table query (a traversal touching Person, WorksAt, and Company) scans
/// `__manifest` zero times. Fix 2 opens every touched table by location+version,
/// so manifest IO no longer scales with the number of tables — pre-Fix-2 each
/// table cost two full `__manifest` scans (`describe_table` +
/// `describe_table_version`), which is the "2 tables = 2×" multi-table tax.
#[tokio::test]
async fn multi_table_query_does_no_manifest_scans() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;

        let (out, io) = measure(db.query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "age_stats",
            &params(&[]),
        ))
        .await;
        out.unwrap();

        assert_only_the_probe_head(
            io.manifest_reads,
            "a multi-table read must not scan __manifest once per touched table",
        );
    })
    .await;
}

/// A warm reader must observe a commit made through another handle (invariant 6,
/// strong consistency): the version probe detects the advance and refreshes.
/// Passes before and after Fix 1 (today's cold re-read is always fresh); a
/// regression guard so the warm-reuse fast path never serves a stale read.
#[tokio::test]
async fn external_commit_observed_by_warm_reader() {
    let dir = tempfile::tempdir().unwrap();
    let writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let reader = Omnigraph::open(uri).await.unwrap();

    let before = count_rows(&reader, "node:Person").await;
    let old_head = reader.resolve_snapshot("main").await.unwrap();

    // External commit through a separate handle.
    mutate_main(
        &writer,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "ext_new_person")], &[("$age", 41)]),
    )
    .await
    .unwrap();

    let resolved = reader.resolve_snapshot("main").await.unwrap();
    assert_ne!(resolved, old_head);
    assert_eq!(resolved, writer.resolve_snapshot("main").await.unwrap());

    let after = count_rows(&reader, "node:Person").await;
    assert_eq!(
        after,
        before + 1,
        "warm reader must observe an external commit"
    );
}

/// Reads that overlap on one warm handle share one freshness probe, and a read
/// that began after a commit was acknowledged sees it while a probe that
/// started before the commit is still in flight: the later reads wait for the
/// next probe instead of taking the running one's answer. Each read probing on
/// its own fails the sharing assertions; a read taking the running probe's
/// answer fails the visibility one.
// contract: read:2
#[tokio::test]
async fn overlapping_warm_reads_share_a_probe_that_started_after_them() {
    let dir = tempfile::tempdir().unwrap();
    let writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap().to_string();
    let gate = ProbeHeadGate::default();
    let probes_run = Arc::new(AtomicU64::new(0));
    let probes = QueryIoProbes {
        manifest_wrapper: Some(Arc::new(gate.clone()) as _),
        probe_count: Arc::clone(&probes_run),
        ..Default::default()
    };
    with_query_io_probes(
        probes,
        Box::pin(async move {
            // The reader's `__manifest` store is gated from its open; the
            // writer's is not, and it commits on a task without the probes.
            let reader = Omnigraph::open(&uri).await.unwrap();
            let old_head = reader.resolve_snapshot("main").await.unwrap();
            let before = probes_run.load(Ordering::SeqCst);

            gate.close();
            let mut first = Box::pin(reader.resolve_snapshot("main"));
            for _ in 0..10_000 {
                if gate.held() == 2 {
                    break;
                }
                assert!(futures::poll!(&mut first).is_pending());
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert_eq!(
                gate.held(),
                2,
                "the first read's probe asked for v and v + 1"
            );

            let new_head = tokio::spawn(async move {
                mutate_main(
                    &writer,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", "after_probe_start")], &[("$age", 42)]),
                )
                .await
                .unwrap();
                writer.resolve_snapshot("main").await.unwrap()
            })
            .await
            .unwrap();
            assert_ne!(new_head, old_head);

            // Every later read arrives after the acknowledgement, while the
            // first read's probe is still held.
            let mut later: Vec<_> = (0..8)
                .map(|_| Box::pin(reader.resolve_snapshot("main")))
                .collect();
            for _ in 0..16 {
                for read in &mut later {
                    assert!(futures::poll!(read).is_pending());
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(
                gate.held(),
                2,
                "a read arriving while a probe is in flight starts none of its own"
            );

            gate.open();
            assert_eq!(
                first.await.unwrap(),
                old_head,
                "the first read's probe asked before the commit"
            );
            for read in later {
                assert_eq!(
                    read.await.unwrap(),
                    new_head,
                    "a read sees every commit acknowledged before it began"
                );
            }
            assert_eq!(
                probes_run.load(Ordering::SeqCst) - before,
                2,
                "the first read's probe and one shared by the eight later reads"
            );
        }),
    )
    .await;
}

/// Many concurrent warm queries against a slow store ask `__manifest` far
/// fewer times than there are queries, and all answer the same head.
#[tokio::test]
async fn concurrent_warm_queries_share_freshness_probes() {
    const READS: u64 = 32;
    let dir = tempfile::tempdir().unwrap();
    let _writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap().to_string();
    let gate = ProbeHeadGate::with_delay(std::time::Duration::from_millis(200));
    let probes_run = Arc::new(AtomicU64::new(0));
    let probes = QueryIoProbes {
        manifest_wrapper: Some(Arc::new(gate.clone()) as _),
        probe_count: Arc::clone(&probes_run),
        ..Default::default()
    };
    with_query_io_probes(
        probes,
        Box::pin(async move {
            let reader = session(Omnigraph::open(&uri).await.unwrap());
            let no_params = params(&[]);
            let query = || {
                reader.query_with_head(
                    ReadTarget::branch("main"),
                    TEST_QUERIES,
                    "total_people",
                    &no_params,
                )
            };
            let (warm, head) = query().await.unwrap();
            let before = probes_run.load(Ordering::SeqCst);
            let outcomes = futures::future::join_all((0..READS).map(|_| query())).await;
            let probes = probes_run.load(Ordering::SeqCst) - before;
            for outcome in outcomes {
                let (rows, read_head) = outcome.unwrap();
                assert_eq!(read_head, head);
                assert_eq!(
                    rows.concat_batches().unwrap(),
                    warm.concat_batches().unwrap(),
                    "every query answers from the same head"
                );
            }
            assert!(
                probes * 4 <= READS,
                "{READS} overlapping warm queries ran {probes} probes"
            );
        }),
    )
    .await;
}

/// Store requests and read latency of overlapping warm queries against a
/// store whose `__manifest` version HEADs each take 20 ms, at 1, 16 and 64
/// concurrent queries. Evidence for the probe-sharing change, not a gate.
#[tokio::test]
#[ignore = "instrument: overlapping warm reads against a slow __manifest store"]
async fn instrument_overlapping_warm_reads_on_a_slow_store() {
    let dir = tempfile::tempdir().unwrap();
    let _writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap().to_string();
    let gate = ProbeHeadGate::with_delay(std::time::Duration::from_millis(20));
    let probes = QueryIoProbes {
        manifest_wrapper: Some(Arc::new(gate.clone()) as _),
        ..Default::default()
    };
    with_query_io_probes(
        probes,
        Box::pin(async move {
            let reader = session(Omnigraph::open(&uri).await.unwrap());
            let no_params = params(&[]);
            let query = || async {
                let start = std::time::Instant::now();
                reader
                    .query_with_head(
                        ReadTarget::branch("main"),
                        TEST_QUERIES,
                        "total_people",
                        &no_params,
                    )
                    .await
                    .unwrap();
                start.elapsed()
            };
            query().await;
            for readers in [1usize, 16, 64] {
                for round in 0..5 {
                    let heads = gate.heads();
                    let start = std::time::Instant::now();
                    let mut latencies =
                        futures::future::join_all((0..readers).map(|_| query())).await;
                    let wall = start.elapsed();
                    latencies.sort();
                    println!(
                        "readers={readers} round={round} version_heads={} wall_ms={:.1} p50_ms={:.1} max_ms={:.1}",
                        gate.heads() - heads,
                        wall.as_secs_f64() * 1e3,
                        latencies[readers / 2].as_secs_f64() * 1e3,
                        latencies[readers - 1].as_secs_f64() * 1e3,
                    );
                }
            }
        }),
    )
    .await;
}

/// On a bound branch its process holds, a warm read binds the installed
/// snapshot with no request to `__manifest`, where the same read probed before
/// the claim. A held branch that is not the bound one is read as before it.
#[tokio::test]
async fn held_bound_branch_read_issues_no_probe() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        let none = params(&[]);
        let total_people = |branch| {
            db.query_with_head(
                ReadTarget::branch(branch),
                TEST_QUERIES,
                "total_people",
                &none,
            )
        };
        let (out, io) = measure(total_people("main")).await;
        out.unwrap();
        assert_eq!(io.version_probes, 1, "an unclaimed branch is probed");

        assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
        let (out, io) = measure(total_people("main")).await;
        out.unwrap();
        assert_eq!(io.version_probes, 0, "{io:?}");
        assert_eq!(io.manifest_reads, 0, "{:#?}", last_manifest_reads());

        db.branch_create("feature").await.unwrap();
        total_people("feature").await.unwrap();
        let (out, unclaimed) = measure(total_people("feature")).await;
        out.unwrap();
        assert_eq!(db.claim_branch_writer("feature").await.unwrap(), 1);
        total_people("feature").await.unwrap();
        let (out, held) = measure(total_people("feature")).await;
        out.unwrap();
        assert!(
            unclaimed.version_probes + unclaimed.manifest_reads > 0,
            "{unclaimed:?}"
        );
        assert_eq!(
            (held.version_probes, held.manifest_reads),
            (unclaimed.version_probes, unclaimed.manifest_reads),
            "a held branch that is not the bound one is read as an unclaimed one: {held:?}"
        );
    })
    .await;
}

/// A second handle of the owner process learns the first one's publish from
/// the holder: it reaches that publish with no probe, a read installs the
/// reload, and from then on it issues no request to `__manifest`.
#[tokio::test]
async fn held_bound_branch_second_handle_reaches_the_owners_publish_without_a_probe() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let writer = init_and_load(&dir).await;
        let reader = Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(writer.claim_branch_writer("main").await.unwrap(), 1);
        mutate_main(
            &writer,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "held_new_person")], &[("$age", 41)]),
        )
        .await
        .unwrap();
        let published = writer.resolve_snapshot("main").await.unwrap();

        let (resolved, io) = measure(reader.resolve_snapshot("main")).await;
        assert_eq!(
            resolved.unwrap(),
            published,
            "the handle behind the holder reaches the owner's publish"
        );
        assert_eq!(io.version_probes, 0, "{io:?}");
        let (snapshot, io) = measure(reader.snapshot_of(ReadTarget::branch("main"))).await;
        snapshot.unwrap();
        assert_eq!(io.version_probes, 0, "{io:?}");
        let (resolved, io) = measure(reader.resolve_snapshot("main")).await;
        assert_eq!(resolved.unwrap(), published);
        assert_eq!(io.version_probes, 0, "{io:?}");
        assert_eq!(io.manifest_reads, 0, "{:#?}", last_manifest_reads());
    })
    .await;
}

async fn main_manifest_version(root: &str) -> u64 {
    lance::Dataset::open(&format!("{root}/__manifest"))
        .await
        .unwrap()
        .version()
        .version
}

/// `optimize`'s configuration commit is a Lance commit outside the publisher:
/// on a held bound branch it moves the `__manifest` version and neither a row
/// nor the head, so the owner's other handle reads on with no request.
#[tokio::test]
async fn held_bound_branch_reads_and_writes_across_an_optimize_configuration_commit() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let owner = init_and_load(&dir).await;
        owner
            .optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .unwrap();
        lance::Dataset::open(&format!("{uri}/__manifest"))
            .await
            .unwrap()
            .update_config([("lance.auto_cleanup.interval", Some("1"))])
            .await
            .unwrap();
        assert_eq!(owner.claim_branch_writer("main").await.unwrap(), 1);
        let second = session(Omnigraph::open(uri).await.unwrap());
        let people = count_rows(&second, "node:Person").await;

        let claimed = main_manifest_version(uri).await;
        owner
            .optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .unwrap();
        assert_eq!(
            main_manifest_version(uri).await,
            claimed + 1,
            "the second optimize commits the configuration and publishes nothing"
        );

        let (rows, io) = measure(count_rows(&second, "node:Person")).await;
        assert_eq!(rows, people);
        assert_eq!(io.version_probes, 0, "{io:?}");
        assert_eq!(io.manifest_reads, 0, "{:#?}", last_manifest_reads());

        mutate_main(
            &second,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "past_the_commit")], &[("$age", 41)]),
        )
        .await
        .unwrap();
        assert_eq!(
            count_rows(&second, "node:Person").await,
            people + 1,
            "the write lands past the configuration commit"
        );
        assert_eq!(
            count_rows(&owner, "node:Person").await,
            people + 1,
            "the handle that ran optimize reads it"
        );
    })
    .await;
}

#[tokio::test]
async fn cold_open_admits_contract_and_state_in_one_scan() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        drop(init_and_load(&dir).await);
        let uri = dir.path().to_str().unwrap();
        for read_only in [false, true] {
            let (opened, io) = measure(async {
                if read_only {
                    Omnigraph::open_read_only(uri).await
                } else {
                    Omnigraph::open(uri).await
                }
            })
            .await;
            let db = opened.unwrap();
            assert_eq!(db.schema_source().as_str(), TEST_SCHEMA);
            assert_eq!(io.manifest_scan_count, 1, "read_only={read_only}: {io:?}");
            assert_eq!(io.internal_open_count, 2, "read_only={read_only}: {io:?}");
            assert!(io.manifest_reads > 0);
            let db = session(db);
            let (rows, query_io) = measure(db.query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "get_person",
                &params(&[("$name", "Alice")]),
            ))
            .await;
            assert_eq!(rows.unwrap().num_rows(), 1);
            assert_eq!(query_io.manifest_scan_count, 0);
        }
    })
    .await;
}

#[tokio::test]
async fn named_read_borrows_write_capture_and_rejects_recreated_branch() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        let writer = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
        db.branch_create("feature").await.unwrap();
        for name in ["OldFeature", "OldFeature2", "OldFeature3"] {
            mutate_branch(
                &db,
                "feature",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", name)], &[("$age", 22)]),
            )
            .await
            .unwrap();
        }
        let old_head = db.resolve_snapshot("feature").await.unwrap();
        let old_version = db
            .graph_manifest_version_of(ReadTarget::branch("feature"))
            .await
            .unwrap();
        let (rows, io) = measure(db.query_with_head(
            ReadTarget::branch("feature"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "OldFeature")]),
        ))
        .await;
        let (rows, head) = rows.unwrap();
        assert_eq!(rows.num_rows(), 1);
        assert_eq!(head.as_deref(), Some(old_head.as_str()));
        assert_eq!(io.manifest_scan_count, 0);
        assert_eq!(io.version_probes, 1);

        writer.branch_delete("feature").await.unwrap();
        mutate_main(
            &writer,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Replacement")], &[("$age", 44)]),
        )
        .await
        .unwrap();
        let head = writer.resolve_snapshot("main").await.unwrap();
        writer.branch_create("feature").await.unwrap();
        assert_eq!(
            writer
                .graph_manifest_version_of(ReadTarget::branch("feature"))
                .await
                .unwrap(),
            old_version,
            "the ABA this test pins needs both lifetimes at one `__manifest` version: the new one \
             is born at main's version after the retired row, a main write and its own row, so \
             the old one wrote three times"
        );
        for _ in 0..2 {
            let (rows, io) = measure(db.query_with_head(
                ReadTarget::branch("feature"),
                TEST_QUERIES,
                "get_person",
                &params(&[("$name", "Replacement")]),
            ))
            .await;
            let (rows, served_head) = rows.unwrap();
            assert_eq!(rows.num_rows(), 1);
            assert_eq!(served_head.as_deref(), Some(head.as_str()));
            assert_eq!(
                io.manifest_scan_count, 1,
                "reads must not refill the write cache"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn branch_delete_reuses_only_a_current_write_capture() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        let writer = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
        let mut arms = Vec::new();
        for foreign in ["none", "write", "recreate"] {
            db.branch_create("feature").await.unwrap();
            mutate_branch(
                &db,
                "feature",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "Local")], &[("$age", 22)]),
            )
            .await
            .unwrap();
            if foreign == "write" {
                mutate_branch(
                    &writer,
                    "feature",
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", "Foreign")], &[("$age", 33)]),
                )
                .await
                .unwrap();
            }
            if foreign == "recreate" {
                for name in ["Local2", "Local3"] {
                    mutate_branch(
                        &db,
                        "feature",
                        MUTATION_QUERIES,
                        "insert_person",
                        &mixed_params(&[("$name", name)], &[("$age", 22)]),
                    )
                    .await
                    .unwrap();
                }
                let old_version = writer
                    .graph_manifest_version_of(ReadTarget::branch("feature"))
                    .await
                    .unwrap();
                writer.branch_delete("feature").await.unwrap();
                mutate_main(
                    &writer,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", "NewMain")], &[("$age", 44)]),
                )
                .await
                .unwrap();
                writer.branch_create("feature").await.unwrap();
                assert_eq!(
                    writer
                        .graph_manifest_version_of(ReadTarget::branch("feature"))
                        .await
                        .unwrap(),
                    old_version,
                    "the ABA this arm pins needs both lifetimes at one `__manifest` version: the \
                     new one is born at main's version after the retired row, a main write and \
                     its own row, so the old one wrote three times"
                );
            }
            let main_rows = count_rows(&writer, "node:Person").await;
            let (deleted, io) = measure(db.branch_delete("feature")).await;
            deleted.unwrap();
            assert!(io.manifest_reads > 0);
            arms.push((foreign, io.manifest_scan_count, io.version_probes));
            assert!(db.resolve_snapshot("feature").await.is_err());
            assert_eq!(count_rows(&db, "node:Person").await, main_rows);
        }
        assert_eq!(
            arms,
            [("none", 0, 2), ("write", 1, 2), ("recreate", 2, 2)],
            "(arm, `__manifest` scans, version probes): the cached capture's lifetime and \
             main's head are probed once each; a current capture is never scanned, a stale one \
             once as it reloads; a retired lifetime's capture is dropped and main has moved, so \
             main is reloaded once for the handle's view, its publisher adopting that read as \
             its image, and the branch is opened once"
        );
    })
    .await;
}

/// A warm query performs no contract read: 0 `read_text` and 0 `exists`
/// (before the row: 3 reads + 2 exists per query, the three contract files).
#[tokio::test]
async fn warm_query_validates_schema_contract_once() {
    use omnigraph::instrumentation::CountingStorageAdapter;
    use omnigraph::storage::storage_for_uri;

    let dir = tempfile::tempdir().unwrap();
    // Init through the standard path, then re-open behind a counting adapter to
    // measure the per-query schema-contract storage reads (delta around the
    // query excludes open-time reads).
    let _ = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let (adapter, counts) = CountingStorageAdapter::new(storage_for_uri(uri).unwrap());
    let db = session(Omnigraph::open_with_storage(uri, adapter).await.unwrap());

    let before_read_text = counts.read_text();
    let before_exists = counts.exists();
    db.query(
        ReadTarget::branch("main"),
        TEST_QUERIES,
        "total_people",
        &params(&[]),
    )
    .await
    .unwrap();

    assert_eq!(
        counts.read_text() - before_read_text,
        0,
        "a warm query reads no schema contract file"
    );
    assert_eq!(
        counts.exists() - before_exists,
        0,
        "a warm query probes no schema contract file"
    );
}

/// A handle serving 1,000 queries after open performs zero `StorageAdapter`
/// reads of any kind: the unchanged captured manifest image reuses its
/// validated contract row and accepted catalog.
#[tokio::test]
async fn thousand_warm_queries_read_no_schema_contract() {
    use omnigraph::instrumentation::CountingStorageAdapter;
    use omnigraph::storage::storage_for_uri;

    let dir = tempfile::tempdir().unwrap();
    let _ = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let (adapter, counts) = CountingStorageAdapter::new(storage_for_uri(uri).unwrap());
    let db = session(Omnigraph::open_with_storage(uri, adapter).await.unwrap());

    let before = [
        counts.read_text(),
        counts.read_text_if_exists(),
        counts.read_bytes_if_exists(),
        counts.exists(),
        counts.read_text_versioned(),
        counts.list_dir(),
    ];
    for _ in 0..1_000 {
        db.query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "total_people",
            &params(&[]),
        )
        .await
        .unwrap();
    }
    let after = [
        counts.read_text(),
        counts.read_text_if_exists(),
        counts.read_bytes_if_exists(),
        counts.exists(),
        counts.read_text_versioned(),
        counts.list_dir(),
    ];
    assert_eq!(
        after, before,
        "1,000 warm queries must perform no StorageAdapter read (read_text, read_text_if_exists, read_bytes_if_exists, exists, read_text_versioned, list_dir)"
    );
}

// ── Morphological-matrix coverage: branch-warm + stale-refresh cells ──────────

/// A WARM read on a non-main branch (handle synced to that branch) probes only
/// the held version in that branch's tree, whose name carries the lifetime: no
/// `__manifest` body, no scan, no witness (Fix 2's branch-owned-table open).
#[tokio::test]
async fn warm_branch_read_uses_one_ref_witness_without_manifest_scan() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        // The branch snapshot must stay warm and bounded at realistic history
        // depth; a shallow fixture would hide a cold manifest scan.
        commit_many(&db, 20).await;
        let inherited_head = db.resolve_snapshot("main").await.unwrap();
        db.branch_create("feature").await.unwrap();
        db.sync_branch("feature").await.unwrap();
        let (resolved, io) = measure(db.resolve_snapshot("feature")).await;
        assert_eq!(resolved.unwrap(), inherited_head);
        assert_eq!(io.version_probes, 1);
        assert_eq!(io.internal_open_count, 0);
        assert_eq!(io.manifest_scan_count, 0);
        assert_eq!(io.manifest_reads, 1, "{:#?}", last_manifest_reads());
        assert_only_the_branch_probe_head(&last_manifest_reads());
        // Write to the branch so its tables are branch-owned (under tree/feature).
        db.mutate(
            "feature",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
        )
        .await
        .unwrap();
        // Bind the handle's coordinator to the branch so reads of it take the warm path.
        db.sync_branch("feature").await.unwrap();

        let (out, io) = measure(db.query(
            ReadTarget::branch("feature"),
            TEST_QUERIES,
            "total_people",
            &params(&[]),
        ))
        .await;
        out.unwrap();

        assert_eq!(
            io.manifest_reads,
            1,
            "warm branch read spends one read, the probe's HEAD in the branch tree; reads: {:#?}",
            last_manifest_reads()
        );
        assert_only_the_branch_probe_head(&last_manifest_reads());
        assert_eq!(
            io.version_probes, 1,
            "warm branch read probes only the requested branch once"
        );
        assert_eq!(
            io.internal_open_count, 0,
            "the native lifetime witness must not reopen the manifest dataset"
        );
        assert_eq!(
            io.manifest_scan_count, 0,
            "the native lifetime witness must not scan manifest rows"
        );
    })
    .await;
}

/// Resolving a different branch cold needs both its table snapshot and lineage
/// head, but those are projections of the same immutable `__manifest` version.
/// The control-plane opener must therefore load and scan that branch exactly
/// once, rather than opening once for `ManifestCoordinator` and again for
/// `CommitGraph`.
#[tokio::test]
async fn cold_other_branch_resolution_uses_one_coherent_manifest_open() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        db.branch_create("feature").await.unwrap();
        db.mutate(
            "feature",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "coherent-head")], &[("$age", 22)]),
        )
        .await
        .unwrap();

        let (resolved, io) = measure(db.resolve_snapshot("feature")).await;
        let resolved = resolved.unwrap();
        eprintln!(
            "cold feature resolution: head={} internal_open_count={} manifest_scan_count={} \
             manifest_reads={}",
            resolved.as_str(),
            io.internal_open_count,
            io.manifest_scan_count,
            io.manifest_reads,
        );
        assert_eq!(
            io.internal_open_count, 1,
            "cold branch resolution must derive snapshot + lineage from one manifest open"
        );
        assert_eq!(
            io.manifest_scan_count, 1,
            "cold branch resolution must derive snapshot + lineage in one manifest row scan"
        );
    })
    .await;
}

/// Branch controls reuse a verified current view or take one coherent capture on a miss.
/// The owned source cannot change the handle's branch binding.
/// Deletion captures its target and native refs without scanning surviving table borrowers.
#[tokio::test]
async fn native_branch_controls_use_one_post_gate_manifest_capture() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        commit_many(&db, 3).await;
        let mut writer = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());

        // Keep each assertion phase on the heap: their control/write futures
        // are large in debug builds. All phases share this one tracked fixture.
        Box::pin(assert_bound_branch_control_cost(&db, &mut writer)).await;
        Box::pin(assert_non_bound_branch_control_cost(&db, &mut writer)).await;
        Box::pin(assert_branch_control_source_incarnation(&db, &mut writer)).await;
        #[cfg(feature = "failpoints")]
        Box::pin(assert_cached_borrower_survives_branch_delete(
            &db,
            &mut writer,
        ))
        .await;
    })
    .await;
}

async fn assert_bound_branch_control_cost(db: &Session, writer: &mut Session) {
    let (created, create_io) = measure(db.branch_create("feature")).await;
    created.unwrap();
    assert_eq!(
        (create_io.internal_open_count, create_io.manifest_scan_count),
        (0, 0),
        "warm branch create must reuse its coherent post-gate source view"
    );
    assert_eq!(
        create_io.version_probes, 1,
        "source reuse must prove freshness"
    );

    let (deleted, delete_io) = measure(db.branch_delete("feature")).await;
    deleted.unwrap();
    assert_eq!(
        (delete_io.internal_open_count, delete_io.manifest_scan_count),
        (1, 1),
        "branch delete needs one coherent target capture; main is the installed \
         coordinator the create adopted, so no second opener"
    );
    assert_eq!(
        delete_io.version_probes, 1,
        "deletion probes main's head once, where the branch row lives, and no surviving \
         branch snapshot"
    );

    db.branch_create("cold_delete").await.unwrap();
    mutate_main(
        writer,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "external_main")], &[("$age", 32)]),
    )
    .await
    .unwrap();
    let (deleted, stale_delete_io) = measure(db.branch_delete("cold_delete")).await;
    deleted.unwrap();
    assert_eq!(
        (
            stale_delete_io.internal_open_count,
            stale_delete_io.manifest_scan_count
        ),
        (2, 2),
        "main moved under this handle, so the delete reloads it once, for the handle's view, \
         and its publisher adopts that read as its acknowledged image (RFC \"Branch existence \
         in the catalog\" §Readers), then the branch publisher opens and reads the tree"
    );
    assert_eq!(
        stale_delete_io.version_probes, 1,
        "the one probe finds main's head moved, so the row is read from main's latest version"
    );
    let (created, stale_create_io) = measure(db.branch_create("main_fresh")).await;
    created.unwrap();
    assert_eq!(
        (
            stale_create_io.internal_open_count,
            stale_create_io.manifest_scan_count
        ),
        (0, 0),
        "the delete before it installed main at its latest version (RFC \"Branch existence in \
         the catalog\" §Readers), so the source is current and nothing is captured; the query \
         below proves the fork carries the external row"
    );
    let main_fresh = db
        .query(
            ReadTarget::branch("main_fresh"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "external_main")]),
        )
        .await
        .unwrap();
    assert_eq!(main_fresh.num_rows(), 1);
}

async fn assert_non_bound_branch_control_cost(db: &Session, writer: &mut Session) {
    db.branch_create("feature").await.unwrap();
    let (created_from, create_from_io) = measure(db.branch_create_from("feature", "review")).await;
    created_from.unwrap();
    assert_eq!(
        (
            create_from_io.internal_open_count,
            create_from_io.manifest_scan_count,
        ),
        (2, 2),
        "branch create-from opens its branch source once, and the main publisher built over \
         the main that open resolved through loads main's hot fragment once, for the row's \
         epoch and contract checks (RFC \"Branch existence in the catalog\" §Readers)"
    );

    let (created_from, warm_from_io) =
        measure(db.branch_create_from("feature", "review_warm")).await;
    created_from.unwrap();
    assert_eq!(
        (
            warm_from_io.internal_open_count,
            warm_from_io.manifest_scan_count
        ),
        (0, 0),
        "repeat create-from must share the existing exact non-bound source view"
    );
    assert_eq!(warm_from_io.version_probes, 1);

    // A different handle advances the cached source. The next capture must
    // refresh before forking, not treat the previous successful probe as a
    // durable lease. Keep the fixture small while checking real contents.
    mutate_branch(
        writer,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "fresh_source")], &[("$age", 31)]),
    )
    .await
    .unwrap();
    db.branch_create_from("feature", "review_fresh")
        .await
        .unwrap();
    let fresh = db
        .query(
            ReadTarget::branch("review_fresh"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "fresh_source")]),
        )
        .await
        .unwrap();
    assert_eq!(
        fresh.num_rows(),
        1,
        "fork must include the external source commit"
    );

    db.branch_create("binding_check").await.unwrap();
    let bound = db
        .query(
            ReadTarget::branch("binding_check"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "fresh_source")]),
        )
        .await
        .unwrap();
    assert_eq!(
        bound.num_rows(),
        0,
        "source captures must preserve main binding"
    );
}

async fn assert_branch_control_source_incarnation(db: &Session, writer: &mut Session) {
    // External deletion/recreation does not invalidate this handle's cache.
    // Reusing that slot must therefore compare native lifetime, including
    // when the replacement starts again at the same manifest version.
    db.branch_create_from("feature", "aba_seed").await.unwrap();
    let main_version = writer.graph_manifest_version_of("main").await.unwrap();
    let replacement_version = main_version + 6;
    let mut pad = 0;
    while writer.graph_manifest_version_of("feature").await.unwrap() < replacement_version {
        pad += 1;
        mutate_branch(
            writer,
            "feature",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", &format!("aba_pad_{pad}"))], &[("$age", 20)]),
        )
        .await
        .unwrap();
    }
    let old_source_version = writer.graph_manifest_version_of("feature").await.unwrap();
    for child in ["review", "review_warm", "review_fresh", "aba_seed"] {
        writer.branch_delete(child).await.unwrap();
    }
    writer.branch_delete("feature").await.unwrap();
    writer.branch_create("feature").await.unwrap();
    mutate_branch(
        writer,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "replacement_source")], &[("$age", 33)]),
    )
    .await
    .unwrap();
    assert_eq!(
        writer.graph_manifest_version_of("feature").await.unwrap(),
        old_source_version,
        "the ABA this fixture pins needs both lifetimes at one `__manifest` version: the \
         replacement forks main at the version its own row commit loaded, after four child \
         retirements and the source's, then writes once, so the source wrote up to that version"
    );
    db.branch_create_from("feature", "review_recreated")
        .await
        .unwrap();
    let recreated = db
        .query(
            ReadTarget::branch("review_recreated"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "fresh_source")]),
        )
        .await
        .unwrap();
    assert_eq!(
        recreated.num_rows(),
        0,
        "fork must use the recreated source lifetime"
    );
    let replacement = db
        .query(
            ReadTarget::branch("review_recreated"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "replacement_source")]),
        )
        .await
        .unwrap();
    assert_eq!(replacement.num_rows(), 1);
}

#[cfg(feature = "failpoints")]
async fn assert_cached_borrower_survives_branch_delete(db: &Session, writer: &mut Session) {
    for branch in ["main_fresh", "review_recreated"] {
        writer.branch_delete(branch).await.unwrap();
    }
    writer
        .branch_merge("feature", "binding_check")
        .await
        .unwrap();
    db.sync_branch("binding_check").await.unwrap();

    let manifest_uri = format!("{}/__manifest", db.uri());
    let manifest = lance::Dataset::open(&manifest_uri).await.unwrap();
    let rows_before = helpers::branch_rows(&manifest).await;
    let borrower_native = helpers::graph_native_ref(db.uri(), "binding_check").await;
    assert!(
        rows_before
            .branch(&borrower_native)
            .unwrap()
            .parent_is_main(),
        "borrower must not be a native descendant of the delete target"
    );
    let source = db.snapshot_of("feature").await.unwrap();
    let source_entry = source.dataset("node:Person").unwrap();
    let source_native = helpers::graph_native_ref(db.uri(), "feature").await;
    assert_eq!(
        source_entry.native_dataset_branch, None,
        "a branch write stages on main's table, never a fork"
    );
    let source_pin = helpers::pinned_version(db, "feature", "node:Person").await;
    assert!(helpers::is_detached_version(source_pin), "{source_pin}");
    let borrower = db.snapshot_of("binding_check").await.unwrap();
    let borrowed_entry = borrower.dataset("node:Person").unwrap();
    assert_eq!(
        borrowed_entry.native_dataset_branch, source_entry.native_dataset_branch,
        "the sibling must retain the source's exact table ref"
    );
    assert_eq!(
        borrowed_entry.published_dataset_version,
        source_entry.published_dataset_version
    );
    assert_eq!(borrowed_entry.entity_count, source_entry.entity_count);
    assert_eq!(
        helpers::pinned_version(db, "binding_check", "node:Person").await,
        source_pin,
        "the merge hands the sibling the source's pin"
    );

    let table_uri = format!("{}/{}", db.uri(), source_entry.dataset_path);
    let table = lance::Dataset::open(&table_uri).await.unwrap();
    let table_refs_before = table.list_branches().await.unwrap();
    let mut before = std::collections::BTreeMap::new();
    for branch in ["main", "binding_check"] {
        let snapshot = db.snapshot_of(branch).await.unwrap();
        let mut entries = snapshot.datasets().collect::<Vec<_>>();
        entries.sort_by(|a, b| a.type_key.cmp(&b.type_key));
        before.insert(
            branch,
            (
                snapshot.graph_manifest_version(),
                db.resolve_snapshot(branch).await.unwrap(),
                format!("{entries:?}"),
                helpers::read_table_branch(db, branch, "node:Person").await,
            ),
        );
    }

    let (deleted, io) = measure(db.branch_delete("feature")).await;
    deleted.expect("table borrowers must remain valid after logical owner deletion");
    assert_eq!(
        (
            io.internal_open_count,
            io.manifest_scan_count,
            io.version_probes
        ),
        (2, 1, 1),
        "the cached capture of the target is probed once and reused; the handle is bound to \
         the borrower, so main is opened and read once for the row, and its publisher adopts \
         that read as its acknowledged image, so the epoch check rereads nothing (RFC \"Branch \
         existence in the catalog\" §Readers); the capture's publisher, which never published, \
         opens the tree once and serves its rows from the image the capture's open adopted"
    );

    assert!(!rows_before.is_retired(&source_native));
    let rows_after = helpers::branch_rows(&manifest).await;
    assert!(rows_after.branch(&source_native).is_none());
    assert!(
        rows_after.is_retired(&source_native),
        "logical deletion retires the exact captured native lifetime"
    );
    let tree = manifest.checkout_branch(&source_native).await.unwrap();
    assert!(
        omnigraph_catalog::BranchRows::decode(tree.manifest())
            .unwrap()
            .tombstone()
            .is_some(),
        "the retired tree's head carries the delete's tombstone"
    );
    let surviving = |rows: &omnigraph_catalog::BranchRows| {
        rows.live()
            .filter(|row| row.native != source_native)
            .map(|row| (row.native.clone(), row.identifier.clone()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    assert_eq!(
        surviving(&rows_after),
        surviving(&rows_before),
        "deletion must retire the exact target and preserve every surviving row"
    );
    assert!(
        helpers::native_ref_for(&manifest, "feature")
            .await
            .is_none()
    );
    assert!(db.snapshot_of("feature").await.is_err());
    assert_eq!(
        serde_json::to_value(table.list_branches().await.unwrap()).unwrap(),
        serde_json::to_value(table_refs_before).unwrap(),
        "logical deletion must preserve every physical table ref"
    );
    for (branch, (version, head, pins, rows)) in before.clone() {
        let snapshot = db.snapshot_of(branch).await.unwrap();
        let retired_row = u64::from(branch == "main");
        assert_eq!(
            snapshot.graph_manifest_version(),
            version + retired_row,
            "{branch} version: the retired row is one commit on main and none on a sibling"
        );
        assert_eq!(
            db.resolve_snapshot(branch).await.unwrap(),
            head,
            "{branch} head moved"
        );
        let mut entries = snapshot.datasets().collect::<Vec<_>>();
        entries.sort_by(|a, b| a.type_key.cmp(&b.type_key));
        assert_eq!(format!("{entries:?}"), pins, "{branch} pins moved");
        assert_eq!(
            helpers::read_table_branch(db, branch, "node:Person").await,
            rows,
            "{branch} payload changed"
        );
    }
    db.cleanup_as(
        omnigraph::db::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        helpers::collector::detached_versions(&table_uri)
            .await
            .contains(&source_pin),
        "cleanup keeps the pin a live borrower names"
    );
    let reopened = Omnigraph::open(db.uri()).await.unwrap();
    let borrower_after = reopened.snapshot_of("binding_check").await.unwrap();
    assert!(
        borrower_after
            .dataset("node:Person")
            .unwrap()
            .same_registration(borrowed_entry)
    );
    for (branch, (_, _, _, rows)) in &before {
        assert_eq!(
            &helpers::read_table_branch(&reopened, branch, "node:Person").await,
            rows
        );
    }

    writer.branch_create("feature").await.unwrap();
    writer
        .mutate(
            "feature",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "after-owner-recreation")], &[("$age", 34)]),
        )
        .await
        .unwrap();
    let recreated_pin = helpers::pinned_version(writer, "feature", "node:Person").await;
    assert_ne!(recreated_pin, source_pin);
    db.cleanup_as(
        omnigraph::db::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();
    let pins = helpers::collector::detached_versions(&table_uri).await;
    assert!(pins.contains(&source_pin));
    assert!(pins.contains(&recreated_pin));
    let reopened = Omnigraph::open(db.uri()).await.unwrap();
    let borrower_after = reopened.snapshot_of("binding_check").await.unwrap();
    assert!(
        borrower_after
            .dataset("node:Person")
            .unwrap()
            .same_registration(borrowed_entry)
    );
    for (branch, (_, _, _, rows)) in before {
        assert_eq!(
            helpers::read_table_branch(&reopened, branch, "node:Person").await,
            rows
        );
    }
}

/// A non-main branch can be deleted and recreated at the same Lance version
/// number. Warm branch freshness therefore needs the manifest incarnation, not
/// just `version()`, or a reader pinned to the old incarnation can serve stale
/// rows from the deleted branch. This is the correctness guard for Phase 6A.
#[tokio::test]
async fn warm_read_on_recreated_branch_observes_new_incarnation() {
    let dir = tempfile::tempdir().unwrap();
    let writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let reader = session(Omnigraph::open(uri).await.unwrap());

    writer.branch_create("feature").await.unwrap();
    for name in ["Eve", "Frank", "Grace"] {
        mutate_branch(
            &writer,
            "feature",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", 22)]),
        )
        .await
        .unwrap();
    }

    reader.sync_branch("feature").await.unwrap();
    let old_feature = reader
        .query(
            ReadTarget::branch("feature"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Eve")]),
        )
        .await
        .unwrap();
    assert_eq!(
        old_feature.num_rows(),
        1,
        "test setup: old feature branch must contain Eve"
    );
    let old_feature_head = reader.resolve_snapshot("feature").await.unwrap();
    let old_feature_commits = reader.list_commits(Some("feature")).await.unwrap();
    assert!(
        old_feature_commits
            .iter()
            .any(|commit| commit.graph_commit_id == old_feature_head.as_str()),
        "test setup: the old feature head must belong to the old branch lineage"
    );
    let old_version = reader
        .graph_manifest_version_of(ReadTarget::branch("feature"))
        .await
        .unwrap();

    writer.branch_delete("feature").await.unwrap();
    mutate_main(
        &writer,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "MainOnly")], &[("$age", 44)]),
    )
    .await
    .unwrap();
    let replacement_inherited_head = writer.resolve_snapshot("main").await.unwrap();
    writer.branch_create("feature").await.unwrap();
    let new_version = writer
        .graph_manifest_version_of(ReadTarget::branch("feature"))
        .await
        .unwrap();
    assert_eq!(
        new_version, old_version,
        "test setup must exercise branch incarnation reuse at one Lance version: three writes \
         on feature, then the retired row, main's write and the new row each advance main by one"
    );

    assert_eq!(
        reader.resolve_snapshot("feature").await.unwrap(),
        replacement_inherited_head,
    );

    let (new_feature, io) = measure(reader.query_with_head(
        ReadTarget::branch("feature"),
        TEST_QUERIES,
        "get_person",
        &params(&[("$name", "MainOnly")]),
    ))
    .await;
    let (new_feature, served_head) = new_feature.unwrap();

    assert_eq!(
        new_feature.num_rows(),
        1,
        "warm reader must refresh to the recreated branch incarnation"
    );
    assert!(
        io.manifest_reads > 0,
        "recreated branch must re-read the manifest after the incarnation probe"
    );
    assert_eq!(
        io.version_probes, 1,
        "the stale branch probes once; the refresh runs on a clone and is installed"
    );
    assert_eq!(
        served_head.as_deref(),
        Some(replacement_inherited_head.as_str()),
        "replacement-branch rows and their effective inherited head must come from one refresh"
    );
    assert_ne!(
        served_head.as_deref(),
        Some(old_feature_head.as_str()),
        "the deleted branch's private head must not be paired with replacement rows"
    );

    let new_feature_head = reader.resolve_snapshot("feature").await.unwrap();
    assert_ne!(
        new_feature_head, old_feature_head,
        "delete/recreate at the same numeric version must replace the branch's logical head"
    );
    let new_feature_commits = reader.list_commits(Some("feature")).await.unwrap();
    assert!(
        new_feature_commits
            .iter()
            .any(|commit| commit.graph_commit_id == new_feature_head.as_str()),
        "the recreated branch's resolved head must belong to its fresh lineage projection"
    );
    assert!(
        new_feature_commits
            .iter()
            .all(|commit| commit.graph_commit_id != old_feature_head.as_str()),
        "the deleted branch incarnation's private head must not leak into the recreated branch"
    );
    let new_feature_head_commit = new_feature_commits
        .iter()
        .find(|commit| commit.graph_commit_id == new_feature_head.as_str())
        .unwrap();
    assert_eq!(
        new_feature_head_commit.graph_manifest_version, new_version,
        "without intervening physical-only maintenance, the recreated branch snapshot and \
         lineage head must come from one manifest version"
    );
}

/// A recreated branch's write stages a new detached pin on the same table at
/// the same published version, so the held table-handle cache must key on the
/// pin, not just `(table_path, branch, version)`, or it serves the old rows.
#[tokio::test]
async fn recreated_branch_owned_table_handle_uses_table_etag() {
    let dir = tempfile::tempdir().unwrap();
    let writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let reader = session(Omnigraph::open(uri).await.unwrap());

    writer.branch_create("feature").await.unwrap();
    mutate_branch(
        &writer,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "OldOnly")], &[("$age", 31)]),
    )
    .await
    .unwrap();

    reader.sync_branch("feature").await.unwrap();
    let old_person = reader
        .query(
            ReadTarget::branch("feature"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "OldOnly")]),
        )
        .await
        .unwrap();
    assert_eq!(old_person.num_rows(), 1);
    let old_entry = reader
        .snapshot_of(ReadTarget::branch("feature"))
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    assert_eq!(
        old_entry.native_dataset_branch, None,
        "a branch write stages on main's table, never a fork"
    );
    let old_pin = helpers::pinned_version(&reader, "feature", "node:Person").await;
    assert!(helpers::is_detached_version(old_pin), "{old_pin}");

    writer.branch_delete("feature").await.unwrap();
    writer.branch_create("feature").await.unwrap();
    mutate_branch(
        &writer,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "NewOnly")], &[("$age", 32)]),
    )
    .await
    .unwrap();
    let new_entry = writer
        .snapshot_of(ReadTarget::branch("feature"))
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    assert_eq!(new_entry.dataset_path, old_entry.dataset_path);
    assert_eq!(
        new_entry.native_dataset_branch, old_entry.native_dataset_branch,
        "both incarnations stage on main's table"
    );
    assert_ne!(
        helpers::pinned_version(&writer, "feature", "node:Person").await,
        old_pin,
        "the recreated branch's write stages a new detached pin"
    );
    assert_eq!(
        new_entry.published_dataset_version, old_entry.published_dataset_version,
        "test setup must force table handle identity to differ only by the pin"
    );

    let (new_person, io) = measure(reader.query(
        ReadTarget::branch("feature"),
        TEST_QUERIES,
        "get_person",
        &params(&[("$name", "NewOnly")]),
    ))
    .await;
    let new_person = new_person.unwrap();
    assert_eq!(
        new_person.num_rows(),
        1,
        "warm reader must open the recreated branch-owned table incarnation"
    );
    assert!(
        io.data_reads > 0,
        "table e_tag must force a held-handle cache miss for the recreated table"
    );
    assert!(
        io.manifest_reads > 0,
        "recreated branch must refresh the manifest"
    );
    assert_eq!(
        io.version_probes, 1,
        "the stale branch probes once; the refresh runs on a clone and is installed"
    );

    let stale_old_person = reader
        .query(
            ReadTarget::branch("feature"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "OldOnly")]),
        )
        .await
        .unwrap();
    assert_eq!(
        stale_old_person.num_rows(),
        0,
        "old branch-owned table contents must not leak after branch recreation"
    );
}

/// A recreated branch reuses the same edge table, native ref (`main`'s) and
/// version number as the deleted one. The graph-index cache key (A1) carries each
/// edge table's identity, version, detached pin (`staged_version`), native ref and
/// e_tag; the recreated branch's new random detached pin keeps its key apart from
/// the dead branch's on every store (the e_tag differs too where the store has
/// one, Linux local files included). This reader is
/// a second handle, so it also takes the manifest refresh; this traversal takes
/// the indexed path (single-source frontier), so it also exercises the table-handle
/// cache; the assertion is that recreated-branch topology is never stale
/// regardless of path. `recreated_branch_misses_cached_topology` checks the same
/// on one handle, with no refresh to clear the cache.
#[tokio::test]
async fn recreated_branch_traversal_uses_graph_index_incarnation() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let writer = init_and_load(&dir).await;
        let uri = dir.path().to_str().unwrap();
        let reader = session(Omnigraph::open(uri).await.unwrap());

        writer.branch_create("feature").await.unwrap();
        mutate_branch(
            &writer,
            "feature",
            MUTATION_QUERIES,
            "insert_person_and_friend",
            &mixed_params(
                &[("$name", "OldWalker"), ("$friend", "Alice")],
                &[("$age", 41)],
            ),
        )
        .await
        .unwrap();

        reader.sync_branch("feature").await.unwrap();
        let old_friends = reader
            .query(
                ReadTarget::branch("feature"),
                TEST_QUERIES,
                "friends_of",
                &params(&[("$name", "OldWalker")]),
            )
            .await
            .unwrap();
        assert_eq!(first_column_sorted(&old_friends), vec!["Alice"]);
        let old_edge_entry = reader
            .snapshot_of(ReadTarget::branch("feature"))
            .await
            .unwrap()
            .dataset("edge:Knows")
            .unwrap()
            .clone();
        assert_eq!(
            old_edge_entry.native_dataset_branch, None,
            "a branch write stages on main's table, never a fork"
        );
        let old_pin = helpers::pinned_version(&reader, "feature", "edge:Knows").await;

        writer.branch_delete("feature").await.unwrap();
        writer.branch_create("feature").await.unwrap();
        mutate_branch(
            &writer,
            "feature",
            MUTATION_QUERIES,
            "insert_person_and_friend",
            &mixed_params(
                &[("$name", "NewWalker"), ("$friend", "Bob")],
                &[("$age", 42)],
            ),
        )
        .await
        .unwrap();
        let new_edge_entry = writer
            .snapshot_of(ReadTarget::branch("feature"))
            .await
            .unwrap()
            .dataset("edge:Knows")
            .unwrap()
            .clone();
        assert_eq!(new_edge_entry.dataset_path, old_edge_entry.dataset_path);
        assert_eq!(
            new_edge_entry.native_dataset_branch, old_edge_entry.native_dataset_branch,
            "both incarnations stage on main's table"
        );
        assert_ne!(
            helpers::pinned_version(&writer, "feature", "edge:Knows").await,
            old_pin,
            "the recreated branch's write stages a new detached pin"
        );
        assert_eq!(
            new_edge_entry.published_dataset_version, old_edge_entry.published_dataset_version,
            "test setup must force graph-index identity to differ only by snapshot incarnation"
        );

        let (new_friends, io) = measure(reader.query(
            ReadTarget::branch("feature"),
            TEST_QUERIES,
            "friends_of",
            &params(&[("$name", "NewWalker")]),
        ))
        .await;
        let new_friends = new_friends.unwrap();
        assert_eq!(
            first_column_sorted(&new_friends),
            vec!["Bob"],
            "traversal must use the recreated branch's topology, not stale cached graph index"
        );
        assert!(
            io.manifest_reads > 0,
            "recreated branch traversal must refresh the manifest"
        );
        assert_eq!(
            io.version_probes, 1,
            "the stale branch probes once; the refresh runs on a clone and is installed"
        );

        let stale_old_friends = reader
            .query(
                ReadTarget::branch("feature"),
                TEST_QUERIES,
                "friends_of",
                &params(&[("$name", "OldWalker")]),
            )
            .await
            .unwrap();
        assert_eq!(
            first_column_sorted(&stale_old_friends),
            Vec::<String>::new(),
            "old branch topology must not leak after branch recreation"
        );
    })
    .await;
}

/// When an external writer advances a branch with an exact head row, the
/// reader's next query takes the cheap STALE path: it re-reads the manifest but
/// does not need the lineage fallback. Fresh branches without an exact row use
/// the coherent fallback covered by the branch-recreation test above.
#[tokio::test]
async fn stale_read_refreshes_manifest_only_when_exact_head_exists() {
    let dir = tempfile::tempdir().unwrap();
    let writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let reader = session(Omnigraph::open(uri).await.unwrap());
    // Establish the reader's warm coordinator.
    reader
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "total_people",
            &params(&[]),
        )
        .await
        .unwrap();

    // External commit advances the on-disk manifest behind the reader.
    mutate_main(
        &writer,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Frank")], &[("$age", 33)]),
    )
    .await
    .unwrap();

    let (out, io) = measure(reader.query(
        ReadTarget::branch("main"),
        TEST_QUERIES,
        "total_people",
        &params(&[]),
    ))
    .await;
    out.unwrap();

    assert!(
        io.manifest_reads > 0,
        "stale read must re-read the manifest"
    );
    assert_eq!(
        io.version_probes, 1,
        "a stale same-branch read probes once; the refresh runs on a clone and is installed"
    );
}

// ── Fix 3: held-handle cache — warm repeat reads stop re-opening tables ────────
//
// After Fix 1+2 a warm same-branch read still re-opened every touched table per
// query (the "never warms up" residual). Fix 3 holds the open `Dataset` per
// `(table, branch, version, e_tag)` (the version-keyed analogue of LanceDB's
// `DatasetConsistencyWrapper`) and shares one `Session` per graph, so a second
// identical warm read reuses the handle with zero table opens.

/// Headline: a second identical warm same-branch read does ZERO table opens
/// (the cold first read opens; the warm repeat serves from the held-handle
/// cache). Fails before Fix 3, where every read re-opens the table.
#[tokio::test]
async fn repeat_warm_read_reuses_table_handles() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        // Deep history: the win must hold regardless of commit count.
        commit_many(&db, 10).await;
        // A writer holds the version it landed (RFC 0067), so the cold read
        // is measured on a fresh handle.
        let db = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());

        // Cold first read: opens the touched table.
        let (cold_out, cold) = measure(db.query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "adults",
            &params(&[]),
        ))
        .await;
        cold_out.unwrap();
        assert!(
            cold.data_reads > 0,
            "the cold first read must open the table (`adults` reads rows; a count is answered from `__manifest` metadata)"
        );

        // Warm repeat: the held handle is reused, so no open happens through this
        // query's table wrapper. A fresh `measure()` isolates the warm repeat's cost.
        let (warm_out, warm) = measure(db.query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "adults",
            &params(&[]),
        ))
        .await;
        warm_out.unwrap();
        assert_eq!(
            warm.data_reads, 0,
            "a warm repeat read must reuse the held handle (0 table opens)"
        );
        assert_only_the_probe_head(warm.manifest_reads, "warm repeat read: 0 manifest opens");
        assert_eq!(
            warm.version_probes, 1,
            "warm repeat read: exactly one version probe"
        );
    })
    .await;
}

/// A write advances the table's version; the next read serves the new pin's
/// rows from the handle the write committed, never a stale one (invariant 6
/// for the cached path).
#[tokio::test]
async fn write_invalidates_table_cache_for_changed_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let before = count_rows(&db, "node:Person").await;

    // Warm the cache for Person.
    db.query(
        ReadTarget::branch("main"),
        TEST_QUERIES,
        "adults",
        &params(&[]),
    )
    .await
    .unwrap();

    // Write Person: its version advances, so the cached (table, branch, version)
    // key is now superseded.
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "cache_miss_one")], &[("$age", 50)]),
    )
    .await
    .unwrap();

    let (out, io) = measure(db.query(
        ReadTarget::branch("main"),
        TEST_QUERIES,
        "adults",
        &params(&[]),
    ))
    .await;
    out.unwrap();
    assert_eq!(
        io.data_reads, 0,
        "a row read after a write opens nothing: the write left the landed detached pin's \
         handle in the version-keyed cache, and the old pin's entry no longer matches"
    );

    let after = count_rows(&db, "node:Person").await;
    assert_eq!(
        after,
        before + 1,
        "the post-write read observes the new row (no stale handle served)"
    );
}

/// The index facts the planner read for `node:Person` in one `explain` of
/// `get_person`: the `statistic` rows named `index_facts(node:Person)`,
/// parsed to `(index name, covered, total)` fragments.
async fn person_index_coverage(db: &Session, branch: &str) -> Vec<(String, u64, u64)> {
    fn find(doc: &serde_json::Value, out: &mut Vec<String>) {
        match doc {
            serde_json::Value::Object(map) => {
                if map.get("statistic").and_then(|v| v.as_str()) == Some("index_facts(node:Person)")
                {
                    out.extend(
                        map.get("value")
                            .and_then(|v| v.as_str())
                            .map(str::to_string),
                    );
                }
                map.values().for_each(|v| find(v, out));
            }
            serde_json::Value::Array(items) => items.iter().for_each(|v| find(v, out)),
            _ => {}
        }
    }
    let doc = db
        .explain_query(
            ReadTarget::branch(branch),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap();
    let mut values = Vec::new();
    find(&doc, &mut values);
    assert!(
        !values.is_empty(),
        "the plan names the Person index facts: {doc}"
    );
    let facts: Vec<serde_json::Value> = serde_json::from_str(&values[0]).unwrap();
    let mut coverage: Vec<_> = facts
        .iter()
        .filter_map(|fact| {
            let covered = fact.pointer("/coverage/covered")?.as_u64()?;
            let total = fact.pointer("/coverage/total")?.as_u64()?;
            Some((fact["name"].as_str()?.to_string(), covered, total))
        })
        .collect();
    coverage.sort();
    coverage
}

/// How many pinned-table fact derivations one call performs.
async fn fact_derivations<F: std::future::Future>(call: F) -> (F::Output, u64) {
    let probes = QueryIoProbes::default();
    let out = with_query_io_probes(probes.clone(), call).await;
    (out, probes.table_fact_derivations.load(Ordering::Relaxed))
}

/// The planner's per-table facts (index coverage, fragment count, stored
/// bytes) are derived once per pinned table version and reused by every warm
/// read of that pin. They are cost inputs: a stale "fully covered" fact
/// changes the plan, never the rows (invariant 7), so row counts cannot show
/// it. This test reads the facts themselves, through `explain`, and counts
/// derivations: it fails when a fact outlives its pin (the coverage after a
/// write or an index build stays the old one, or no derivation follows) and
/// when nothing is ever reused (a warm repeat derives again).
#[tokio::test]
async fn pinned_table_facts_follow_the_pin_across_writes_branches_and_index_builds() {
    let dir = tempfile::tempdir().unwrap();
    let _loader = init_and_load(&dir).await;
    // A fresh handle holds no landed version and no warm facts.
    let db = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let person = |branch: &'static str, name: &'static str| {
        let db = &db;
        async move {
            db.query(
                ReadTarget::branch(branch),
                TEST_QUERIES,
                "get_person",
                &params(&[("$name", name)]),
            )
            .await
            .unwrap()
            .num_rows()
        }
    };
    let (rows, cold) = fact_derivations(async { person("main", "Alice").await }).await;
    assert_eq!(rows, 1);
    assert!(cold > 0, "a pin read for the first time derives its facts");
    let before = person_index_coverage(&db, "main").await;
    assert!(
        !before.is_empty()
            && before
                .iter()
                .all(|(_, covered, total)| covered == total && *total == 1),
        "the loaded and indexed table is one fragment, fully covered: {before:?}"
    );

    // A warm repeat of the same pin derives nothing, whatever the key.
    let ((), warm) = fact_derivations(async {
        assert_eq!(person("main", "Alice").await, 1);
        assert_eq!(person("main", "Zed").await, 0);
    })
    .await;
    assert_eq!(warm, 0, "a warm read of an unchanged pin reuses its facts");

    // A write adds a fragment the index does not cover: a new pin, so its
    // facts are derived again and say so.
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Zed")], &[("$age", 41)]),
    )
    .await
    .unwrap();
    let (rows, after_write) = fact_derivations(async { person("main", "Zed").await }).await;
    assert_eq!(rows, 1, "the unindexed row is found");
    assert!(
        after_write > 0,
        "the written table's new pin derives its facts"
    );
    let written = person_index_coverage(&db, "main").await;
    assert!(
        written
            .iter()
            .all(|(_, covered, total)| *total == 2 && *covered == 1),
        "one of two fragments is indexed after the write: {written:?}"
    );
    let ((), warm) = fact_derivations(async {
        assert_eq!(person("main", "Zed").await, 1);
    })
    .await;
    assert_eq!(warm, 0, "and the new pin's facts are then reused");

    // A branch is its own pin: it starts from the facts of its own table
    // version, and a write there leaves main's untouched.
    db.branch_create("feature").await.unwrap();
    assert_eq!(person("feature", "Zed").await, 1);
    mutate_branch(
        &db,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Yan")], &[("$age", 29)]),
    )
    .await
    .unwrap();
    assert_eq!(person("feature", "Yan").await, 1);
    assert_eq!(person("main", "Yan").await, 0);
    let on_branch = person_index_coverage(&db, "feature").await;
    assert!(
        on_branch
            .iter()
            .all(|(_, covered, total)| *total == 3 && *covered == 1),
        "the branch's write is a third fragment, uncovered: {on_branch:?}"
    );
    assert_eq!(
        person_index_coverage(&db, "main").await,
        written,
        "main's facts did not move with the branch's write"
    );

    // Reconciling the indexes publishes new table versions: the facts follow.
    db.ensure_indices_as(None).await.unwrap();
    let (rows, after_build) = fact_derivations(async { person("main", "Zed").await }).await;
    assert_eq!(rows, 1);
    assert!(
        after_build > 0,
        "the index build's new pin derives its facts"
    );
    let built = person_index_coverage(&db, "main").await;
    assert!(
        built.contains(&("__id_idx".to_string(), 2, 2)),
        "the id index covers both fragments after the build: {built:?}"
    );
    assert_ne!(built, written, "the coverage moved with the index build");
}

/// How many Lance scan plans one call builds.
async fn scan_plans_built<F: std::future::Future>(call: F) -> (F::Output, u64) {
    let probes = QueryIoProbes::default();
    let out = with_query_io_probes(probes.clone(), call).await;
    (out, probes.scan_plans_built.load(Ordering::Relaxed))
}

/// Planning builds a table's Lance scan plan to see which index it reads, and
/// the run takes that plan: a keyed point read builds one plan, not one at
/// planning and another at execution. A plan belongs to its query and its pin:
/// the next read plans afresh, and a write's new pin is read, not a plan built
/// for the old one.
#[tokio::test]
async fn a_point_read_builds_its_lance_scan_plan_once_per_query_and_pin() {
    let dir = tempfile::tempdir().unwrap();
    let _loader = init_and_load(&dir).await;
    let db = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let person = |name: &'static str| {
        let db = &db;
        async move {
            db.query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "get_person",
                &params(&[("$name", name)]),
            )
            .await
            .unwrap()
            .num_rows()
        }
    };
    // Warm the pin's facts so the counts below are the steady state.
    assert_eq!(person("Alice").await, 1);
    let (rows, built) = scan_plans_built(person("Alice")).await;
    assert_eq!(rows, 1);
    assert_eq!(built, 1, "planning's plan is the one the run executes");
    let (rows, built) = scan_plans_built(person("Bob")).await;
    assert_eq!(rows, 1);
    assert_eq!(built, 1, "another query plans its own scan once");

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Zed")], &[("$age", 41)]),
    )
    .await
    .unwrap();
    let (rows, built) = scan_plans_built(person("Zed")).await;
    assert_eq!(rows, 1, "the read sees the write's pin");
    assert_eq!(built, 1, "and plans against it once");
}

// ─── Topology-index build cost (A1 cross-branch reuse + A2 scoped build) ─────
//
// These force the CSR build path (the indexed path builds no topology) through
// `helpers::with_traversal` and read the `graph_build_count` /
// `graph_edges_built` probes off a directly-constructed `QueryIoProbes`.

/// A1: a fresh (unwritten) branch reuses main's cached CSR topology index
/// (`graph_build_count == 0`), and the reused index returns correct results for
/// the branch. Before A1 the branch-keyed snapshot id forced a rebuild (count 1).
#[tokio::test]
async fn fresh_branch_traversal_reuses_main_graph_index() {
    let dir = tempfile::tempdir().unwrap();
    let writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    // A Knows edge on main so there is topology to build and then reuse.
    mutate_main(
        &writer,
        MUTATION_QUERIES,
        "insert_person_and_friend",
        &mixed_params(
            &[("$name", "Walker"), ("$friend", "Alice")],
            &[("$age", 41)],
        ),
    )
    .await
    .unwrap();

    // Separate reader handle. As in production, the reader never creates the
    // branch, so creating it does not invalidate the reader's warm cache.
    let reader = session(Omnigraph::open(uri).await.unwrap());
    let csr_reader = with_traversal(&reader, Traversal::Csr);

    // Reader warms main on the CSR path: builds and caches the topology index.
    let warm = csr_reader
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "friends_of",
            &params(&[("$name", "Walker")]),
        )
        .await
        .unwrap();
    assert_eq!(
        first_column_sorted(&warm),
        vec!["Alice"],
        "test setup: main has the Knows edge"
    );

    // A separate writer creates the branch (lazy fork: feature's edge tables are
    // physically main's — same version + e_tag, table_branch=None).
    writer.branch_create("feature").await.unwrap();

    let graph_build = Arc::new(AtomicU64::new(0));
    let probes = QueryIoProbes {
        graph_build_count: Arc::clone(&graph_build),
        ..Default::default()
    };
    let on_branch = with_query_io_probes(
        probes,
        csr_reader.query(
            ReadTarget::branch("feature"),
            TEST_QUERIES,
            "friends_of",
            &params(&[("$name", "Walker")]),
        ),
    )
    .await
    .unwrap();

    assert_eq!(
        first_column_sorted(&on_branch),
        vec!["Alice"],
        "fresh branch sees main's edges (lazy fork) and the reused index is correct"
    );
    assert_eq!(
        graph_build.load(Ordering::Relaxed),
        0,
        "a fresh branch with unchanged edges must reuse main's cached CSR index, not rebuild it"
    );
}

/// A2: a query referencing one edge type builds the topology for only that edge,
/// not every edge in the catalog. Forces CSR (the build path) and counts edge
/// tables built. Before A2 the build materialized all catalog edges (the fixture
/// defines Knows + WorksAt, so a build-all touches >= 2) — the cold-build cost.
#[tokio::test]
async fn single_edge_query_builds_only_referenced_edge() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    // A Knows edge so the referenced build has topology; the fixture also defines
    // WorksAt, so a build-all would touch more than one edge.
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person_and_friend",
        &mixed_params(
            &[("$name", "Walker"), ("$friend", "Alice")],
            &[("$age", 41)],
        ),
    )
    .await
    .unwrap();

    let graph_edges = Arc::new(AtomicU64::new(0));
    let probes = QueryIoProbes {
        graph_edges_built: Arc::clone(&graph_edges),
        ..Default::default()
    };
    let csr_db = with_traversal(&db, Traversal::Csr);
    let result = with_query_io_probes(
        probes,
        csr_db.query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "friends_of",
            &params(&[("$name", "Walker")]),
        ),
    )
    .await
    .unwrap();

    assert_eq!(first_column_sorted(&result), vec!["Alice"]);
    assert_eq!(
        graph_edges.load(Ordering::Relaxed),
        1,
        "a query referencing only `knows` must build only that edge, not all catalog edges"
    );
}

/// A write keeps the cached topology of the edge tables it did not change. The
/// cache key carries each covered table's stamp, so after a `WorksAt` insert, a
/// node-only insert, a branch create, a `WorksAt` merge from that branch and its
/// delete, a `Knows` traversal on main on the writing handle reuses its CSR (no
/// build), and a `Knows` insert makes the next one build once and see the new
/// edge.
#[tokio::test]
async fn write_keeps_graph_index_of_untouched_edge_tables() {
    const HIRE: &str = r#"
query hire($person: String, $company: String) {
    insert WorksAt { from: $person, to: $company }
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person_and_friend",
        &mixed_params(
            &[("$name", "Walker"), ("$friend", "Alice")],
            &[("$age", 41)],
        ),
    )
    .await
    .unwrap();
    let csr_db = with_traversal(&db, Traversal::Csr);
    let friends_of_walker = || async {
        let builds = Arc::new(AtomicU64::new(0));
        let probes = QueryIoProbes {
            graph_build_count: Arc::clone(&builds),
            ..Default::default()
        };
        let result = with_query_io_probes(
            probes,
            csr_db.query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "friends_of",
                &params(&[("$name", "Walker")]),
            ),
        )
        .await
        .unwrap();
        (first_column_sorted(&result), builds.load(Ordering::Relaxed))
    };

    assert_eq!(
        friends_of_walker().await,
        (vec!["Alice".to_string()], 1),
        "test setup: the first traversal builds the Knows topology"
    );

    mutate_main(
        &db,
        HIRE,
        "hire",
        &params(&[("$person", "Walker"), ("$company", "Acme")]),
    )
    .await
    .unwrap();
    assert_eq!(
        friends_of_walker().await,
        (vec!["Alice".to_string()], 0),
        "a WorksAt insert must keep the cached Knows topology"
    );

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Loner")], &[("$age", 30)]),
    )
    .await
    .unwrap();
    assert_eq!(
        friends_of_walker().await,
        (vec!["Alice".to_string()], 0),
        "a node-only insert must keep the cached Knows topology"
    );

    db.branch_create("hiring").await.unwrap();
    mutate_branch(
        &db,
        "hiring",
        HIRE,
        "hire",
        &params(&[("$person", "Walker"), ("$company", "Globex")]),
    )
    .await
    .unwrap();
    assert_eq!(
        friends_of_walker().await,
        (vec!["Alice".to_string()], 0),
        "creating and writing another branch must keep main's cached Knows topology"
    );
    db.branch_merge("hiring", "main").await.unwrap();
    assert_eq!(
        friends_of_walker().await,
        (vec!["Alice".to_string()], 0),
        "a merge that changed only WorksAt must keep the cached Knows topology"
    );
    db.branch_delete("hiring").await.unwrap();
    assert_eq!(
        friends_of_walker().await,
        (vec!["Alice".to_string()], 0),
        "deleting another branch must keep main's cached Knows topology"
    );

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "add_friend",
        &params(&[("$from", "Walker"), ("$to", "Bob")]),
    )
    .await
    .unwrap();
    assert_eq!(
        friends_of_walker().await,
        (vec!["Alice".to_string(), "Bob".to_string()], 1),
        "a Knows insert must rebuild the Knows topology and show the new edge"
    );
}

/// On one handle, with no refresh in between, a branch deleted and recreated
/// at the same edge-table version misses the dead branch's cached topology. A
/// branch control clears no cache: both incarnations stage on `main`'s ref at
/// the same version number (docs/dev/execution.md, traversal and joins). This
/// checks the end result only. Three things keep the keys apart here, and each
/// is enough alone: the new random detached pin, the e_tag (Linux local files
/// have one) and the eviction by the second `Knows` write. The pin is the one
/// that holds on every store; `runtime_cache::tests::
/// same_counter_different_pin_splits_both_keys_without_etag` owns that rule.
#[tokio::test]
async fn recreated_branch_misses_cached_topology() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let csr_db = with_traversal(&db, Traversal::Csr);
    let friends_on_feature = || async {
        let builds = Arc::new(AtomicU64::new(0));
        let probes = QueryIoProbes {
            graph_build_count: Arc::clone(&builds),
            ..Default::default()
        };
        let result = with_query_io_probes(
            probes,
            csr_db.query(
                ReadTarget::branch("feature"),
                TEST_QUERIES,
                "friends_of",
                &params(&[("$name", "Walker")]),
            ),
        )
        .await
        .unwrap();
        (first_column_sorted(&result), builds.load(Ordering::Relaxed))
    };
    let write_walker_friend = |friend: &'static str| {
        let db = &db;
        async move {
            mutate_branch(
                db,
                "feature",
                MUTATION_QUERIES,
                "insert_person_and_friend",
                &mixed_params(&[("$name", "Walker"), ("$friend", friend)], &[("$age", 41)]),
            )
            .await
            .unwrap();
        }
    };
    let knows_entry = || async {
        db.snapshot_of(ReadTarget::branch("feature"))
            .await
            .unwrap()
            .dataset("edge:Knows")
            .unwrap()
            .clone()
    };

    db.branch_create("feature").await.unwrap();
    write_walker_friend("Alice").await;
    assert_eq!(
        friends_on_feature().await,
        (vec!["Alice".to_string()], 1),
        "test setup: the first traversal builds the branch's Knows topology"
    );
    let old_entry = knows_entry().await;
    let old_pin = helpers::pinned_version(&db, "feature", "edge:Knows").await;

    db.branch_delete("feature").await.unwrap();
    db.branch_create("feature").await.unwrap();
    write_walker_friend("Bob").await;
    let new_entry = knows_entry().await;
    assert_eq!(
        (
            new_entry.native_dataset_branch.as_deref(),
            new_entry.published_dataset_version
        ),
        (None, old_entry.published_dataset_version),
        "test setup: both incarnations stage on main's ref at the same version"
    );
    assert_ne!(
        helpers::pinned_version(&db, "feature", "edge:Knows").await,
        old_pin,
        "test setup: the recreated branch's write stages a new detached pin"
    );
    assert_eq!(
        friends_on_feature().await,
        (vec!["Bob".to_string()], 1),
        "the recreated branch must miss the dead branch's topology and build its own"
    );
}

/// Warm queries over unchanged contract bytes build no catalog and compile each
/// named query once (the key digests the source); a SchemaApply rewrites the
/// bytes, so both handles see the added type and the next query rebuilds once.
#[tokio::test]
async fn warm_query_memoizes_catalog_and_compiled_query_until_schema_apply() {
    let dir = tempfile::tempdir().unwrap();
    let writer = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let reader = session(Omnigraph::open(uri).await.unwrap());
    let no_params = params(&[]);
    let total_people = |probes: QueryIoProbes| {
        with_query_io_probes(
            probes,
            reader.query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "total_people",
                &no_params,
            ),
        )
    };

    let probes = QueryIoProbes::default();
    total_people(probes.clone()).await.unwrap();
    total_people(probes.clone()).await.unwrap();
    assert_eq!(
        probes.catalog_builds.load(Ordering::Relaxed),
        0,
        "open memoizes the catalog it validated, so unchanged contract bytes build nothing"
    );
    assert_eq!(
        probes.query_compiles.load(Ordering::Relaxed),
        1,
        "the same source and name against the same catalog compile once"
    );

    with_query_io_probes(
        probes.clone(),
        reader.query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "adults",
            &no_params,
        ),
    )
    .await
    .unwrap();
    assert_eq!(probes.catalog_builds.load(Ordering::Relaxed), 0);
    assert_eq!(
        probes.query_compiles.load(Ordering::Relaxed),
        2,
        "a different named query from the same source is its own compile"
    );
    assert_eq!(
        probes.fts_validations.load(Ordering::Relaxed),
        0,
        "a read with a typed filter, no full-text query and no SQL-string filter runs no full-text validation"
    );

    let limited = "query total_people() { match { $p: Person } return { $p.name } limit 1 }";
    let names = with_query_io_probes(
        probes.clone(),
        reader.query(
            ReadTarget::branch("main"),
            limited,
            "total_people",
            &no_params,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        probes.query_compiles.load(Ordering::Relaxed),
        3,
        "the same query name in a second source is a second compile: the key digests the source"
    );
    assert_eq!(names.num_rows(), 1);
    assert_eq!(
        names.concat_batches().unwrap().schema().field(0).name(),
        "p.name",
        "the second source answers with its own rows"
    );
    total_people(probes.clone()).await.unwrap();
    assert_eq!(
        probes.query_compiles.load(Ordering::Relaxed),
        3,
        "the first source's entry survives the second's"
    );

    let projects_query = "query projects() { match { $p: Project } return { $p.name } }";
    let before = writer
        .query(
            ReadTarget::branch("main"),
            projects_query,
            "projects",
            &no_params,
        )
        .await
        .expect_err("before apply_schema the catalog has no `Project`");
    assert!(
        before.to_string().contains("unknown node type `Project`"),
        "the refusal is the typecheck's unknown type, got: {before}"
    );

    let desired = format!("{TEST_SCHEMA}\nnode Project {{\n    name: String @key\n}}\n");
    writer.apply_schema(&desired).await.unwrap();

    let through_writer = writer
        .query(
            ReadTarget::branch("main"),
            projects_query,
            "projects",
            &no_params,
        )
        .await
        .expect("the applying handle answers a query naming the added type");
    assert_eq!(through_writer.num_rows(), 0, "the new type has no rows yet");

    let probes = QueryIoProbes::default();
    let projects = with_query_io_probes(
        probes.clone(),
        reader.query(
            ReadTarget::branch("main"),
            projects_query,
            "projects",
            &no_params,
        ),
    )
    .await
    .expect("the next query after another handle's SchemaApply must see the added type");
    assert_eq!(projects.num_rows(), 0);
    assert_eq!(
        probes.catalog_builds.load(Ordering::Relaxed),
        1,
        "rewritten contract bytes miss the memo and rebuild the catalog"
    );
    assert_eq!(probes.query_compiles.load(Ordering::Relaxed), 1);

    total_people(probes.clone()).await.unwrap();
    assert_eq!(
        probes.catalog_builds.load(Ordering::Relaxed),
        1,
        "the rebuilt catalog is memoized in turn"
    );
    assert_eq!(
        probes.query_compiles.load(Ordering::Relaxed),
        2,
        "a query cached under the old catalog recompiles under the rebuilt one"
    );
}

/// The probe plane of `__history`: its own object-store wrapper, and the
/// stores behind its opens, whose trackers also see direct local IO.
struct HistoryPlane {
    wrapper: IOTracker,
    stores: ProbedStores,
}

impl HistoryPlane {
    fn install() -> (QueryIoProbes, Self) {
        let wrapper = IOTracker::default();
        let probes = QueryIoProbes {
            history_wrapper: Some(Arc::new(wrapper.clone())),
            ..Default::default()
        };
        let stores = probes.history_stores.clone();
        (probes, Self { wrapper, stores })
    }

    /// The `(read, write)` requests `__history` received since the last call.
    fn requests(&self) -> (u64, u64) {
        let wrapper = self.wrapper.incremental_stats();
        let (mut reads, mut writes) = (wrapper.read_iops, wrapper.write_iops);
        for store in self.stores.stores() {
            let stats = store.io_stats_incremental();
            reads += stats.read_iops;
            writes += stats.write_iops;
        }
        (reads, writes)
    }
}

/// `count` publishes on main, each inserting one `Person` named after `label`.
async fn insert_people(db: &Session, label: &str, count: usize) {
    for i in 0..count {
        let name = format!("{label}_{i}");
        let person = mixed_params(&[("$name", &name)], &[("$age", 30)]);
        mutate_main(db, MUTATION_QUERIES, "insert_person", &person)
            .await
            .unwrap();
    }
}

/// Whether `__history` holds commit records. Init creates `__history/schemas/`,
/// so the directory alone says nothing about a release.
fn history_holds_commits(root: &std::path::Path) -> bool {
    ["blocks", "singletons"]
        .iter()
        .any(|records| root.join("__history").join(records).exists())
}

/// Publish on main until a publish finds its buffer full and appends it, which
/// writes the first commit records and leaves one commit in main's buffer.
async fn publish_until_history_exists(db: &Session, root: &std::path::Path) {
    for publish in 0..=TAIL_MAX_COMMITS {
        if history_holds_commits(root) {
            return;
        }
        insert_people(db, &format!("before_history_{publish}"), 1).await;
    }
    assert!(
        history_holds_commits(root),
        "{} publishes on main appended nothing to `__history`",
        TAIL_MAX_COMMITS + 1
    );
}

/// The commits a buffer took before its release when the release was counted.
const OLD_COMMIT_COUNT_BOUND: usize = 16;

/// Publish on main until a publish writes to `__history`: the one that finds
/// its buffer at the byte budget. Every publish before it found room and made
/// no request to `__history`. Returns the publishes made, the writing one last.
async fn publish_until_history_is_written(
    db: &Session,
    history: &HistoryPlane,
    label: &str,
) -> usize {
    for published in 1..=TAIL_MAX_COMMITS + 1 {
        insert_people(db, &format!("{label}_{published}"), 1).await;
        let (reads, writes) = history.requests();
        if writes > 0 {
            return published;
        }
        assert_eq!(reads, 0, "publish {published} found room in the buffer");
    }
    panic!(
        "{} publishes on main wrote nothing to `__history`",
        TAIL_MAX_COMMITS + 1
    );
}

/// Opening a graph, refreshing it and reading a branch read that branch's
/// `__manifest` and never `__history`. A publish appends to it only when it
/// finds its buffer full; a request for history older than the buffer reads it.
#[tokio::test]
async fn open_refresh_and_branch_reads_issue_no_request_to_history() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let writer = init_and_load(&dir).await;
    let release_writer = with_setting(&writer, "history_release_bytes", "2048");
    publish_until_history_exists(&release_writer, dir.path()).await;
    writer.branch_create("feature").await.unwrap();
    let insert = |name: &'static str| mixed_params(&[("$name", name)], &[("$age", 30)]);
    mutate_branch(
        &writer,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &insert("OnFeature"),
    )
    .await
    .unwrap();
    assert!(
        history_holds_commits(dir.path()),
        "test setup: the graph has settled commits"
    );
    let commits_on_main = writer.list_commits(Some("main")).await.unwrap().len();

    let (probes, history) = HistoryPlane::install();
    with_query_io_probes(
        probes,
        Box::pin(async {
            let reader = session(Omnigraph::open(uri).await.unwrap());
            assert_eq!(history.requests(), (0, 0), "open");

            let read_both_branches = || async {
                for branch in ["main", "feature"] {
                    reader
                        .query(
                            ReadTarget::branch(branch),
                            TEST_QUERIES,
                            "total_people",
                            &params(&[]),
                        )
                        .await
                        .unwrap();
                    reader.snapshot_of(branch).await.unwrap();
                    reader.resolve_snapshot(branch).await.unwrap();
                }
            };
            read_both_branches().await;
            assert_eq!(history.requests(), (0, 0), "branch reads");

            let foreign = publish_until_history_is_written(&release_writer, &history, "foreign").await;
            mutate_branch(
                &writer,
                "feature",
                MUTATION_QUERIES,
                "insert_person",
                &insert("ForeignOnFeature"),
            )
            .await
            .unwrap();
            assert_eq!(
                history.requests(),
                (0, 0),
                "a publish on a branch whose buffer has room"
            );

            read_both_branches().await;
            reader.refresh().await.unwrap();
            read_both_branches().await;
            reader.sync_branch("feature").await.unwrap();
            read_both_branches().await;
            reader.sync_branch("main").await.unwrap();
            assert_eq!(
                history.requests(),
                (0, 0),
                "refresh, stale reads and a branch switch"
            );

            let held = OLD_COMMIT_COUNT_BOUND + 1;
            for publish in 0..held {
                insert_people(&reader, &format!("own_{publish}"), 1).await;
                assert_eq!(
                    history.requests(),
                    (0, 0),
                    "publish {publish}: the production byte budget holds more than the old commit bound"
                );
            }
            let release_reader = with_setting(&reader, "history_release_bytes", "2048");
            let own = held
                + publish_until_history_is_written(&release_reader, &history, "own_release").await;

            let commits = reader.list_commits(Some("main")).await.unwrap();
            assert_eq!(commits.len(), commits_on_main + foreign + own);
            let (reads, writes) = history.requests();
            assert!(reads > 0, "a commit listing reads `__history`");
            assert_eq!(writes, 0);
        }),
    )
    .await;
}

/// A page of the commit list reads the `__history` objects its own commits
/// occupy and nothing below them. The newest page of a branch is its buffer
/// and reads nothing; the oldest page of a deep history reads what it reads in
/// a short one, while the whole listing reads every released block.
#[tokio::test]
async fn a_commit_list_page_reads_the_history_it_returns() {
    const PAGE: usize = 4;
    let mut curve: Vec<CommitPagePoint> = Vec::new();
    for releases in [2usize, 6] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let writer = init_and_load(&dir).await;
        let release_writer = with_setting(&writer, "history_release_bytes", "2048");
        let (probes, history) = HistoryPlane::install();
        let point = with_query_io_probes(
            probes,
            Box::pin(async {
                for release in 0..releases {
                    publish_until_history_is_written(
                        &release_writer,
                        &history,
                        &format!("release_{release}"),
                    )
                    .await;
                }
                insert_people(&writer, "buffered", PAGE).await;
                let listed = writer.list_commits(Some("main")).await.unwrap();
                let mut paged = Vec::new();
                let mut oldest_token = None;
                let mut next = None;
                loop {
                    let page = writer
                        .list_commits_page(None, next.as_deref(), Some(PAGE))
                        .await
                        .unwrap();
                    paged.extend(page.commits);
                    match page.next_page_token {
                        Some(token) => {
                            oldest_token = Some(token.clone());
                            next = Some(token);
                        }
                        None => break,
                    }
                }
                assert_eq!(paged, listed, "pages across released blocks");
                let oldest_token = oldest_token.expect("test setup: more than one page");
                history.requests();

                let cold = || async { session(Omnigraph::open(uri).await.unwrap()) };
                let reader = cold().await;
                history.requests();
                let first = reader
                    .list_commits_page(None, None, Some(PAGE))
                    .await
                    .unwrap();
                assert_eq!(first.commits, listed[..PAGE]);
                let first = history.requests();

                let reader = cold().await;
                history.requests();
                let oldest = reader
                    .list_commits_page(None, Some(&oldest_token), Some(PAGE))
                    .await
                    .unwrap();
                assert!(oldest.next_page_token.is_none());
                assert_eq!(oldest.commits.last(), listed.last());
                let oldest = history.requests();

                let reader = cold().await;
                history.requests();
                assert_eq!(reader.list_commits(Some("main")).await.unwrap(), listed);
                let whole = history.requests();
                eprintln!(
                    "COMMIT PAGE releases={releases} commits={}: first={first:?} \
                     oldest={oldest:?} whole={whole:?}",
                    listed.len()
                );
                CommitPagePoint {
                    releases,
                    first,
                    oldest,
                    whole,
                }
            }),
        )
        .await;
        curve.push(point);
    }
    for point in &curve {
        let releases = point.releases;
        assert_eq!(
            point.first,
            (0, 0),
            "{releases} releases: the newest page is the branch's buffer"
        );
        assert_eq!(
            point.oldest.1 + point.whole.1,
            0,
            "{releases} releases: a read writes nothing"
        );
        assert!(
            point.oldest.0 < point.whole.0,
            "{releases} releases: a page reads less than the whole listing"
        );
    }
    let (short, deep) = (&curve[0], &curve[1]);
    assert!(
        deep.whole.0 > short.whole.0,
        "the instrument sees history: the whole listing reads more blocks when there are more"
    );
    assert!(
        deep.oldest.0 <= short.oldest.0 + 1,
        "the oldest page must not read more of `__history` as the history above it grows: \
         {} releases read {}, {} releases read {}",
        short.releases,
        short.oldest.0,
        deep.releases,
        deep.oldest.0
    );
}

/// The `(read, write)` requests a cold handle sends `__history` for the first
/// page, the oldest page and the whole listing, after `releases` releases.
struct CommitPagePoint {
    releases: usize,
    first: (u64, u64),
    oldest: (u64, u64),
    whole: (u64, u64),
}

/// The `Person` rows of the graph as of `commit`, read by commit id.
async fn people_as_of(db: &Session, commit: &omnigraph::db::GraphCommit) -> usize {
    let id = omnigraph::db::SnapshotId::new(commit.graph_commit_id.clone());
    let snapshot = db.snapshot_of(ReadTarget::snapshot(id)).await.unwrap();
    let people = snapshot.open_dataset("node:Person").await.unwrap();
    people.count_rows(None).await.unwrap()
}

/// A commit the bound branch's `__manifest` holds is resolved and read by id
/// with no request to `__history`. A commit the branch appended is found, and
/// so is one that only another branch or a later version holds.
#[tokio::test]
async fn by_id_reads_of_held_commits_issue_no_request_to_history() {
    use omnigraph::changes::{
        ChangeFeedPosition, ChangeFeedRequest, ChangeFeedScope, ChangeFeedStart,
    };

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let writer = init_and_load(&dir).await;
    let release_writer = with_setting(&writer, "history_release_bytes", "2048");
    publish_until_history_exists(&release_writer, dir.path()).await;
    let buffered = 4;
    insert_people(&writer, "buffered", buffered - 1).await;
    writer.branch_create("feature").await.unwrap();
    for name in ["OnFeature", "HeadOfFeature"] {
        let person = mixed_params(&[("$name", name)], &[("$age", 30)]);
        mutate_branch(
            &writer,
            "feature",
            MUTATION_QUERIES,
            "insert_person",
            &person,
        )
        .await
        .unwrap();
    }
    let main = writer.list_commits(Some("main")).await.unwrap();
    let on_feature = writer
        .list_commits(Some("feature"))
        .await
        .unwrap()
        .remove(1);
    assert!(
        main.len() > buffered + 2,
        "test setup: main has appended commits"
    );
    let people_at_head = count_rows(&writer, "node:Person").await;

    let (probes, history) = HistoryPlane::install();
    with_query_io_probes(
        probes,
        Box::pin(async {
            let reader = session(Omnigraph::open(uri).await.unwrap());
            for (age, commit) in main.iter().take(buffered + 1).enumerate() {
                let resolved = reader.get_commit(&commit.graph_commit_id).await.unwrap();
                assert_eq!(&resolved, commit);
                assert_eq!(
                    people_as_of(&reader, commit).await,
                    people_at_head - age,
                    "state of the commit {age} publishes before the head"
                );
            }
            helpers::graph_diff(
                &reader,
                &main[2].graph_commit_id,
                &main[1].graph_commit_id,
                &ChangeFeedScope::default(),
            )
            .await
            .unwrap();
            assert_eq!(
                history.requests(),
                (0, 0),
                "by-id reads and a diff of the head and the buffered commits"
            );

            let poll_buffered = || {
                reader.poll_change_feed(ChangeFeedRequest {
                    branch: None,
                    position: ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(
                        main[buffered].graph_commit_id.clone(),
                    )),
                    scope: ChangeFeedScope::default(),
                    max_changes: None,
                    max_bytes: None,
                    max_commits: None,
                })
            };
            poll_buffered().await.unwrap();
            let (reads, writes) = history.requests();
            assert!(reads > 0, "the first poll of a handle reads the lineage");
            assert_eq!(writes, 0);
            let page = poll_buffered().await.unwrap();
            assert_eq!(page.blocks.len(), buffered);
            assert_eq!(
                history.requests(),
                (0, 0),
                "a poll over buffered commits once the handle holds the lineage"
            );

            let appended = &main[buffered + 1];
            let resolved = reader.get_commit(&appended.graph_commit_id).await.unwrap();
            assert_eq!(&resolved, appended);
            assert_eq!(
                people_as_of(&reader, appended).await,
                people_at_head - buffered - 1
            );
            let (reads, writes) = history.requests();
            assert!(reads > 0, "a commit the branch appended is in `__history`");
            assert_eq!(writes, 0);

            let resolved = reader
                .get_commit(&on_feature.graph_commit_id)
                .await
                .unwrap();
            assert_eq!(
                resolved, on_feature,
                "a commit only the `__manifest` of another branch buffers"
            );
            assert_eq!(people_as_of(&reader, &on_feature).await, people_at_head + 1);

            insert_people(&writer, "newer", 2).await;
            let newer = writer.list_commits(Some("main")).await.unwrap();
            let resolved = reader.get_commit(&newer[1].graph_commit_id).await.unwrap();
            assert_eq!(
                resolved, newer[1],
                "a commit buffered by a version later than the one this handle holds"
            );
            assert_eq!(people_as_of(&reader, &newer[1]).await, people_at_head + 1);

            writer.branch_delete("feature").await.unwrap();
            let resolved = reader
                .get_commit(&on_feature.graph_commit_id)
                .await
                .unwrap();
            assert_eq!(
                resolved, on_feature,
                "a commit a deleted branch buffered is in `__history`"
            );
        }),
    )
    .await;
}

/// A commit neither the handle nor `__history` holds is looked up in the
/// handle's own branch, then main, then the branches created last first: the
/// `__manifest` scans of a by-id read follow where recent commits are.
#[tokio::test]
async fn by_id_read_of_a_commit_held_elsewhere_scans_the_likely_branches_first() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let writer = init_and_load(&dir).await;
        let insert_on = |branch: &'static str, name: &'static str| {
            let person = mixed_params(&[("$name", name)], &[("$age", 30)]);
            let writer = &writer;
            async move {
                mutate_branch(writer, branch, MUTATION_QUERIES, "insert_person", &person)
                    .await
                    .unwrap();
            }
        };
        for branch in ["a_idle", "b_idle", "c_idle", "task", "z_recent"] {
            writer.branch_create(branch).await.unwrap();
        }
        insert_on("task", "BeforeOpen").await;

        let reader = session(Omnigraph::open(uri).await.unwrap());
        reader.sync_branch("task").await.unwrap();
        let held = writer.list_commits(Some("task")).await.unwrap().remove(0);
        let (found, held_io) = measure(reader.get_commit(&held.graph_commit_id)).await;
        assert_eq!(found.unwrap(), held);

        insert_on("task", "Later").await;
        insert_on("task", "Latest").await;
        let later = writer.list_commits(Some("task")).await.unwrap().remove(1);
        let (found, io) = measure(reader.get_commit(&later.graph_commit_id)).await;
        assert_eq!(found.unwrap(), later);
        let opens_and_scans = |io: &helpers::cost::IoCounts| {
            (
                io.internal_open_count - held_io.internal_open_count,
                io.manifest_scan_count - held_io.manifest_scan_count,
            )
        };
        assert_eq!(
            opens_and_scans(&io),
            (1, 1),
            "a commit the handle's branch published after the version the handle holds: one \
             open of `__manifest` and one scan of the branch; `__history` is asked by object \
             name, which opens no dataset"
        );

        insert_on("z_recent", "Recent").await;
        insert_on("z_recent", "MostRecent").await;
        let recent = writer
            .list_commits(Some("z_recent"))
            .await
            .unwrap()
            .remove(1);
        let (found, io) = measure(reader.get_commit(&recent.graph_commit_id)).await;
        assert_eq!(found.unwrap(), recent);
        assert_eq!(
            opens_and_scans(&io),
            (1, 3),
            "the handle's branch, main, then the branch created last"
        );
    })
    .await;
}

/// A by-id read remembers the branch it found a commit's history block on. A
/// later read of a commit of that block, as a history list or a review reads
/// a branch's commits one after another, opens `__manifest` once and scans
/// that branch alone. Once the branch is gone, the commit is found as before.
#[tokio::test]
async fn by_id_read_of_a_block_found_before_scans_only_its_branch() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let writer = init_and_load(&dir).await;
        let insert_on = |branch: &'static str, name: &'static str| {
            let person = mixed_params(&[("$name", name)], &[("$age", 30)]);
            let writer = &writer;
            async move {
                mutate_branch(writer, branch, MUTATION_QUERIES, "insert_person", &person)
                    .await
                    .unwrap();
            }
        };
        for branch in ["task", "b_idle", "c_idle", "d_idle", "z_recent"] {
            writer.branch_create(branch).await.unwrap();
        }
        insert_on("task", "First").await;
        insert_on("task", "Second").await;
        let task = writer.list_commits(Some("task")).await.unwrap();
        let (second, first) = (task[0].clone(), task[1].clone());
        let block = |id: &str| id.split('.').nth(1).map(str::to_string);
        assert_eq!(
            block(&first.graph_commit_id),
            block(&second.graph_commit_id),
            "one branch wrote both commits, so they share a history block"
        );
        let main_head = writer.list_commits(Some("main")).await.unwrap().remove(0);

        let reader = session(Omnigraph::open(uri).await.unwrap());
        let (found, held_io) = measure(reader.get_commit(&main_head.graph_commit_id)).await;
        assert_eq!(found.unwrap(), main_head);
        let opens_and_scans = |io: &helpers::cost::IoCounts| {
            (
                io.internal_open_count - held_io.internal_open_count,
                io.manifest_scan_count - held_io.manifest_scan_count,
            )
        };

        let (found, io) = measure(reader.get_commit(&first.graph_commit_id)).await;
        assert_eq!(found.unwrap(), first);
        assert_eq!(
            opens_and_scans(&io),
            (1, 6),
            "main, then the four branches created after `task`, then `task`"
        );

        let (found, io) = measure(reader.get_commit(&second.graph_commit_id)).await;
        assert_eq!(found.unwrap(), second);
        assert_eq!(
            opens_and_scans(&io),
            (1, 1),
            "a commit of a block found before: the branch it was found on, alone"
        );
        assert_eq!(
            people_as_of(&reader, &second).await,
            people_as_of(&reader, &main_head).await + 2,
            "the graph as of a commit read from the branch it was found on"
        );

        // `task` releases the block to `__history`: the hint now names a
        // branch that no longer buffers it.
        let release_writer = with_setting(&writer, "history_release_bytes", "2048");
        let control = omnigraph_core::lance_access::control_session();
        for published in 0..=TAIL_MAX_COMMITS + 1 {
            let released =
                omnigraph_catalog::history::read_commit(uri, &control, &first.graph_commit_id)
                    .await
                    .unwrap();
            if released.is_some() {
                break;
            }
            assert!(
                published <= TAIL_MAX_COMMITS,
                "test setup: {published} publishes on `task` released nothing"
            );
            let name = format!("Release{published}");
            let person = mixed_params(&[("$name", &name)], &[("$age", 30)]);
            mutate_branch(
                &release_writer,
                "task",
                MUTATION_QUERIES,
                "insert_person",
                &person,
            )
            .await
            .unwrap();
        }
        let (found, io) = measure(reader.get_commit(&first.graph_commit_id)).await;
        assert_eq!(found.unwrap(), first);
        assert_eq!(
            opens_and_scans(&io),
            (1, 1),
            "the hinted branch, which no longer holds the block, then `__history`"
        );
        let (found, io) = measure(reader.get_commit(&second.graph_commit_id)).await;
        assert_eq!(found.unwrap(), second);
        assert_eq!(
            opens_and_scans(&io),
            (0, 0),
            "the miss dropped the hint: `__history` alone"
        );

        // A deleted branch keeps its hint while its tree is on disk: the
        // checkout opens the tree without reading the ref, and the retired
        // tree still buffers the block, so every later lookup of the block
        // reads that tree, until `cleanup` reclaims it.
        insert_on("d_idle", "Third").await;
        insert_on("d_idle", "Fourth").await;
        let idle = writer.list_commits(Some("d_idle")).await.unwrap();
        let (fourth, third) = (idle[0].clone(), idle[1].clone());
        assert_eq!(
            block(&third.graph_commit_id),
            block(&fourth.graph_commit_id),
            "one branch wrote both commits, so they share a history block"
        );
        let (found, _) = measure(reader.get_commit(&third.graph_commit_id)).await;
        assert_eq!(found.unwrap(), third, "the first lookup learns the hint");
        writer.branch_delete("d_idle").await.unwrap();
        for commit in [&fourth, &third, &fourth] {
            let (found, io) = measure(reader.get_commit(&commit.graph_commit_id)).await;
            assert_eq!(&found.unwrap(), commit);
            assert_eq!(
                opens_and_scans(&io),
                (1, 1),
                "the deleted branch's retired tree answers, and the hint stays"
            );
        }

        writer.branch_delete("task").await.unwrap();
        let resolved = reader.get_commit(&first.graph_commit_id).await.unwrap();
        assert_eq!(
            resolved, first,
            "a commit of a deleted branch is found in `__history`"
        );
    })
    .await;
}

/// A merge appends the source commits after the merge base it resolved: three merges
/// of one open source branch into main, main releasing its buffer after each so it
/// holds no merge commit at the next, archive each source commit in one range extent.
#[tokio::test]
async fn repeated_merges_of_an_open_branch_append_each_source_commit_once() {
    use omnigraph_core::graph_commit_id::parse_history_block_id;
    const MERGES: usize = 3;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let writer = init_and_load(&dir).await;
    let release_writer = with_setting(&writer, "history_release_bytes", "2048");
    writer.branch_create("feature").await.unwrap();
    let (probes, history) = HistoryPlane::install();
    with_query_io_probes(
        probes,
        Box::pin(async {
            for merge in 1..=MERGES {
                let name = format!("Merged{merge}");
                let person = mixed_params(&[("$name", &name)], &[("$age", 30)]);
                mutate_branch(
                    &writer,
                    "feature",
                    MUTATION_QUERIES,
                    "insert_person",
                    &person,
                )
                .await
                .unwrap();
                let merged = writer.branch_merge("feature", "main").await.unwrap();
                let merge_commit = merged
                    .commit
                    .expect("test setup: each merge publishes a merge commit")
                    .graph_commit_id;
                history.requests();
                publish_until_history_is_written(
                    &release_writer,
                    &history,
                    &format!("release_{merge}"),
                )
                .await;
                let released = omnigraph_catalog::history::read_commit(
                    uri,
                    &omnigraph_core::lance_access::control_session(),
                    &merge_commit,
                )
                .await
                .unwrap();
                assert!(
                    released.is_some(),
                    "test setup: main's release after merge {merge} archived its merge commit, \
                     so main holds no merge commit at merge {}",
                    merge + 1
                );
            }
        }),
    )
    .await;

    let source = writer.list_commits(Some("feature")).await.unwrap();
    let source_block = parse_history_block_id(&source[0].graph_commit_id)
        .unwrap()
        .expect("the source head is a history block commit");
    let mut source_slots: Vec<u16> = source
        .iter()
        .filter_map(|commit| parse_history_block_id(&commit.graph_commit_id).unwrap())
        .filter(|id| id.block == source_block.block)
        .map(|id| id.slot)
        .collect();
    source_slots.sort_unstable();
    assert_eq!(
        source_slots.len(),
        MERGES,
        "test setup: the source block holds the {MERGES} merged commits"
    );

    let block_dir = dir
        .path()
        .join("__history")
        .join("blocks")
        .join(source_block.block.to_string());
    let mut stored: Vec<String> = std::fs::read_dir(&block_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    stored.sort();
    let mut expected: Vec<String> = source_slots
        .iter()
        .map(|slot| format!("{slot}-{slot}.lance"))
        .collect();
    expected.sort();
    assert_eq!(
        stored, expected,
        "main held no merge commit at any merge after the first, and merge i still archives \
         source slot i alone: the merge base passed by `branch_merge_impl` cuts the source run"
    );
}

/// A `branch merge` and a `load` publish under the session's `history_release_bytes` as a
/// mutation does: at 2048 bytes each closes its branch's block (slot 0) within
/// `OLD_COMMIT_COUNT_BOUND` publishes of its own kind, and the publish after it releases.
#[tokio::test]
async fn merge_and_load_close_a_block_under_the_session_budget() {
    use omnigraph_core::graph_commit_id::parse_history_block_id;
    let slot_of = |graph_commit_id: &str| {
        parse_history_block_id(graph_commit_id)
            .unwrap()
            .expect("a publish of this build mints a history block commit id")
            .slot
    };
    let dir = tempfile::tempdir().unwrap();
    let lowered = with_setting(&init_and_load(&dir).await, "history_release_bytes", "2048");
    lowered.branch_create("feature").await.unwrap();
    let (probes, history) = HistoryPlane::install();
    with_query_io_probes(
        probes,
        Box::pin(async {
            let (lowered, history) = (&lowered, &history);
            let merge_feature_into_main = move |name: String| async move {
                let person = mixed_params(&[("$name", &name)], &[("$age", 30)]);
                mutate_branch(
                    lowered,
                    "feature",
                    MUTATION_QUERIES,
                    "insert_person",
                    &person,
                )
                .await
                .unwrap();
                history.requests();
                let merged = lowered.branch_merge("feature", "main").await.unwrap();
                merged.commit.expect("each merge publishes a merge commit")
            };
            let block_dir_of = |graph_commit_id: &str| {
                dir.path().join("__history").join("blocks").join(
                    parse_history_block_id(graph_commit_id)
                        .unwrap()
                        .expect("a publish of this build mints a history block commit id")
                        .block
                        .to_string(),
                )
            };
            let released_files = |block_dir: &std::path::Path| {
                std::fs::read_dir(block_dir).map_or(0, |entries| entries.count())
            };
            let mut closing_merge = None;
            for merge in 1..=OLD_COMMIT_COUNT_BOUND {
                let commit = merge_feature_into_main(format!("Merged{merge}")).await;
                if slot_of(&commit.graph_commit_id) == 0 {
                    closing_merge = Some(commit);
                    break;
                }
            }
            let closing_merge = closing_merge.unwrap_or_else(|| {
                panic!(
                    "{OLD_COMMIT_COUNT_BOUND} merges closed no block on main: the merge published \
                     under the production budget"
                )
            });
            let closed_block = block_dir_of(
                closing_merge
                    .parent_commit_id
                    .as_deref()
                    .expect("a merge commit on main has a first parent"),
            );
            assert_eq!(
                released_files(&closed_block),
                0,
                "the block the slot-0 merge closed is not under `__history` until the publish after it"
            );
            merge_feature_into_main("MergedAfterClose".to_string()).await;
            assert!(
                released_files(&closed_block) > 0,
                "the merge after the closing one releases main's buffer: the closed block gains a \
                 `__history` extent (every merge writes the source's records, so the \
                 `__history` write count alone cannot tell a release from the archive)"
            );

            lowered.branch_create("loaded").await.unwrap();
            let load_one = move |name: &str| {
                let line =
                    format!(r#"{{"type": "Person", "data": {{"name": "{name}", "age": 30}}}}"#);
                async move {
                    history.requests();
                    let receipt = lowered
                        .load_as_with_receipt("loaded", None, &line, LoadMode::Append, None)
                        .await
                        .unwrap();
                    receipt.commit.graph_commit_id
                }
            };
            let mut load_closed_a_block = false;
            for load in 1..=OLD_COMMIT_COUNT_BOUND {
                if slot_of(&load_one(&format!("Loaded{load}")).await) == 0 {
                    load_closed_a_block = true;
                    break;
                }
            }
            assert!(
                load_closed_a_block,
                "{OLD_COMMIT_COUNT_BOUND} loads closed no block on `loaded`: the load published \
                 under the production budget"
            );
            load_one("LoadedAfterClose").await;
            assert!(
                history.requests().1 > 0,
                "the load after the closing one releases the branch's buffer"
            );
        }),
    )
    .await;
}

async fn registry_manifest_files(root: &str) -> (Vec<String>, String, usize) {
    let manifest = omnigraph_catalog::layout::open_manifest_dataset(root, None)
        .await
        .unwrap();
    let hot = manifest
        .fragments()
        .iter()
        .max_by_key(|fragment| fragment.id)
        .unwrap();
    assert_eq!(hot.files.len(), 1);
    let mut cold = Vec::new();
    let mut cold_rows = 0;
    for fragment in manifest
        .fragments()
        .iter()
        .filter(|fragment| fragment.id != hot.id)
    {
        cold_rows += fragment
            .physical_rows
            .expect("a written fragment has its row count");
        cold.extend(fragment.files.iter().map(|file| file.path.clone()));
    }
    cold.sort();
    (cold, hot.files[0].path.clone(), cold_rows)
}

fn registry_manifest_data_files(root: &std::path::Path) -> std::collections::BTreeMap<String, u64> {
    std::fs::read_dir(root.join("__manifest").join("data"))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            assert!(metadata.is_file());
            (entry.file_name().into_string().unwrap(), metadata.len())
        })
        .collect()
}

/// Repeated merges import no copy of a registry already held by the target.
#[tokio::test]
async fn repeated_merges_reuse_shared_cold_registry_files() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = with_setting(&init_and_load(&dir).await, "history_release_bytes", "2048");
    let mut shared = None;
    for age in 1..=1024 {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Alice")], &[("$age", age)]),
        )
        .await
        .unwrap();
        let files = registry_manifest_files(uri).await;
        if files.2 > 64 {
            shared = Some(files.0);
            break;
        }
    }
    let shared = shared.expect("bounded preparation must cross the 64-row cold-push boundary");
    assert!(!shared.is_empty());
    db.branch_create("feature").await.unwrap();

    let mut observations = Vec::new();
    for round in 1..=2 {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Alice")], &[("$age", 2000 + round)]),
        )
        .await
        .unwrap();
        mutate_branch(
            &db,
            "feature",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Bob")], &[("$age", 3000 + round)]),
        )
        .await
        .unwrap();
        let before = registry_manifest_data_files(dir.path());
        let merged = db.branch_merge("feature", "main").await.unwrap();
        assert_eq!(merged.outcome, omnigraph::db::MergeOutcome::Merged);
        let (cold, hot, _) = registry_manifest_files(uri).await;
        let after = registry_manifest_data_files(dir.path());
        let written: Vec<_> = after
            .iter()
            .filter(|(path, _)| !before.contains_key(*path))
            .map(|(path, bytes)| (path.clone(), *bytes))
            .collect();
        observations.push((cold, hot, written));
    }

    for (round, (cold, hot, written)) in observations.iter().enumerate() {
        assert_eq!(
            cold,
            &shared,
            "merge {} must retain the shared cold files",
            round + 1
        );
        assert_eq!(
            written.len(),
            1,
            "merge {} must stage only the hot file: {written:?}",
            round + 1
        );
        assert_eq!(
            written[0].0, *hot,
            "all newly staged manifest data belongs to the hot fragment"
        );
        assert!(
            written[0].1 <= 64 * 1024,
            "the fixed-schema hot write must stay bounded: {written:?}"
        );
    }
}

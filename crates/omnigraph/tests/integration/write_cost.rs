//! Cost-budget tests for the WRITE path (RFC-013 step 1) — the safety/latency
//! twin of `warm_read_cost.rs`, on the shared `helpers::cost` harness. A
//! committing write's per-table opens and internal-table scans must be bounded
//! and **flat across commit-history depth**, measured at the object-store
//! boundary. Guards invariant 15 (cost bounded by work, not history) on writes.
//!
//! **Backend split (see docs/dev/testing.md / RFC-013).** This file runs on
//! **local FS** and gates the **internal-table** term (`__manifest` fragment
//! scans, including inline lineage/actor rows — O(fragments) on any backend,
//! step 2's target). The former standalone lineage tables are retired.
//!
//! The **data-table opener** term (step 3a's win) is a per-object-store-RPC
//! phenomenon and is NOT gated here: local-FS latest-resolution is cheap whether
//! the open goes through the namespace builder or direct-by-URI, so the
//! namespace→direct switch is invisible on local. Measured: the local data-table
//! read count grows with depth too (~+0.9/depth), but that is a *different* term —
//! the merge-insert/RI scan reading O(depth) **fragments**, unchanged by the
//! opener switch (depth-100 = 92 ops both before and after step 3a, same slope)
//! and reduced only by compaction. The opener term shows up only on a real object
//! store (per-version GETs, ~+12/depth → flat after step 3a), so it is gated in
//! `write_cost_s3.rs` (bucket-gated). Same `measure`/`IoCounts` harness, different
//! backend; each term gated where it actually manifests.

use crate::helpers;

use crate::helpers::cost::{
    DEEP_HISTORY_DEPTH, IoCounts, assert_flat, cost_harness, last_manifest_reads, local_graph,
    measure, measure_insert, measure_insert_as, measure_with_staged,
};
use crate::helpers::{
    MUTATION_QUERIES, commit_many, commit_many_as, init_and_load, mixed_params, mutate_main,
};

// ── (A) The internal-table LOCK — the acceptance test for step 2 (compaction) ──
//
// The `__manifest` scan on a write must be O(1) in commit-history depth **on a
// compacted graph**. Graph lineage lives in `__manifest` (RFC-013 Phase 7 — the
// `_graph_commits`/`_graph_commit_actors` tables are retired), so the manifest scan
// also covers the lineage and actor rows the authenticated write path appends.
// Without internal-table compaction these scans are O(fragments) and grow forever;
// step 2 brings the internal tables into `db.optimize_as(None, omnigraph::db::OptimizeRequest::default())`, so after compaction the
// per-write scan is flat. The test runs the **authenticated (actorful) write path**
// — every commit carries an actor — and compacts at each depth checkpoint before
// measuring, pinning the production invariant "a periodically-compacted graph's
// write cost does not grow with version history."
#[tokio::test]
async fn internal_table_scans_are_flat_in_history() {
    // `cost_harness` installs the ground-truth __manifest tracker for the whole body,
    // so `manifest_reads` includes the warm-coordinator probe (a constant per write
    // that cancels in this depth-difference assertion).
    cost_harness(async {
        const ACTOR: &str = "act-cost-gate";
        let dir = tempfile::tempdir().unwrap();
        let db = local_graph(&dir).await;

        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        let mut current = 0u64;
        for d in [10u64, DEEP_HISTORY_DEPTH] {
            if d > current {
                commit_many_as(&db, (d - current) as usize, ACTOR).await;
                current = d;
            }
            // Step 2: compaction folds all three internal tables' O(depth) fragments back
            // to a small constant, so the following write's scan of them is flat.
            db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
                .await
                .unwrap();
            let io = measure_insert_as(&db, &format!("lock_{d}"), ACTOR).await;
            current += 1; // the measured write advanced depth by one
            eprintln!(
                "depth~{d}: data={} __manifest={}",
                io.data_reads, io.manifest_reads
            );
            curve.push((d, io));
        }

        // Lineage + actor rows live in `__manifest` now, so this single flat-assertion
        // gates the whole internal-table scan (including the authenticated path's actor
        // rows) across history.
        assert_flat(&curve, |c| c.manifest_reads, 4, "__manifest scan");
    })
    .await;
}

/// A fresh graph at `depth` commits, compacted (the periodically-compacted
/// production shape the gates pin), built for both depths at once before the
/// sequential measures: `measure` resets the ambient tracker on install.
async fn compacted_graph_at_depth(depth: u64) -> (u64, tempfile::TempDir, helpers::Session) {
    let dir = tempfile::tempdir().unwrap();
    let db = local_graph(&dir).await;
    commit_many(&db, depth as usize).await;
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    (depth, dir, db)
}

/// EnsureIndices is a graph-visible writer too: after data/internal compaction,
/// its manifest work must be bounded by the affected table set rather than by
/// commit-history depth. The physical index scan itself is intentionally not a
/// cost assertion here; compaction merely keeps the fixture shape comparable.
#[tokio::test]
async fn ensure_indices_manifest_reads_are_flat_in_history() {
    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        let graphs = tokio::join!(
            Box::pin(compacted_graph_at_depth(10)),
            Box::pin(compacted_graph_at_depth(DEEP_HISTORY_DEPTH))
        );
        for (depth, _dir, db) in [graphs.0, graphs.1] {
            let indexed_schema = helpers::TEST_SCHEMA.replace("age: I32?", "age: I32? @index");
            db.apply_schema(&indexed_schema).await.unwrap();
            let (result, io) = measure(db.ensure_indices_as(None)).await;
            result.unwrap();
            eprintln!(
                "ensure_indices depth~{depth}: __manifest={} data={}",
                io.manifest_reads, io.data_reads
            );
            curve.push((depth, io));
        }

        assert_flat(
            &curve,
            |counts| counts.manifest_reads,
            6,
            "ensure_indices __manifest reads",
        );
    })
    .await;
}

/// RFC 0067: the index writer arms no recovery sidecar either. A pass with
/// work on one table writes and deletes no control object.
#[tokio::test]
async fn ensure_indices_writes_no_control_object() {
    use omnigraph::instrumentation::CountingStorageAdapter;
    use omnigraph::storage::storage_for_uri;

    let dir = tempfile::tempdir().unwrap();
    let _ = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let (adapter, counts) = CountingStorageAdapter::new(storage_for_uri(uri).unwrap());
    let db = helpers::session(
        omnigraph::db::Omnigraph::open_with_storage(uri, adapter)
            .await
            .unwrap(),
    );
    db.apply_schema(&helpers::TEST_SCHEMA.replace("age: I32?", "age: I32? @index"))
        .await
        .unwrap();

    let before_write_text = counts.write_text();
    let before_delete = counts.delete();
    db.ensure_indices_as(None).await.unwrap();
    assert_eq!(
        counts.write_text() - before_write_text,
        0,
        "a detached index batch arms no recovery sidecar: no control-object write"
    );
    assert_eq!(
        counts.delete() - before_delete,
        0,
        "a detached index batch has no sidecar to delete after publication"
    );
}

/// A property addition rewrites a detached table and publishes its contract
/// in main's manifest. Schema apply writes or deletes no adapter control object.
#[tokio::test]
async fn schema_apply_writes_no_control_object() {
    use omnigraph::instrumentation::CountingStorageAdapter;
    use omnigraph::storage::storage_for_uri;

    let dir = tempfile::tempdir().unwrap();
    let _ = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let (adapter, counts) = CountingStorageAdapter::new(storage_for_uri(uri).unwrap());
    let db = helpers::session(
        omnigraph::db::Omnigraph::open_with_storage(uri, adapter)
            .await
            .unwrap(),
    );

    let before_write_text = counts.write_text();
    let before_delete = counts.delete();
    db.apply_schema(&helpers::TEST_SCHEMA.replace("age: I32?", "age: I32?\n    city: String?"))
        .await
        .unwrap();
    assert_eq!(
        counts.write_text() - before_write_text,
        0,
        "schema apply publishes its contract without control-object writes"
    );
    assert_eq!(
        counts.delete() - before_delete,
        0,
        "schema apply has no contract files to delete"
    );
    assert!(
        !dir.path().join("__recovery").exists()
            || std::fs::read_dir(dir.path().join("__recovery"))
                .unwrap()
                .next()
                .is_none(),
        "no recovery sidecar may exist after a schema apply"
    );
}

/// RFC 0067: a branch merge arms no recovery sidecar either. A fast-forward
/// merge with one table effect writes and deletes no control object.
#[tokio::test]
async fn branch_merge_writes_no_control_object() {
    use omnigraph::instrumentation::CountingStorageAdapter;
    use omnigraph::storage::storage_for_uri;

    let dir = tempfile::tempdir().unwrap();
    let _ = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let (adapter, counts) = CountingStorageAdapter::new(storage_for_uri(uri).unwrap());
    let db = helpers::session(
        omnigraph::db::Omnigraph::open_with_storage(uri, adapter)
            .await
            .unwrap(),
    );
    db.branch_create("feature").await.unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "merged")], &[("$age", 30)]),
    )
    .await
    .unwrap();

    let before_write_text = counts.write_text();
    let before_delete = counts.delete();
    db.branch_merge("feature", "main").await.unwrap();
    assert_eq!(
        counts.write_text() - before_write_text,
        0,
        "a detached merge chain arms no recovery sidecar: no control-object write"
    );
    assert_eq!(
        counts.delete() - before_delete,
        0,
        "a detached merge has no sidecar to delete after publication"
    );
}

/// RFC 0067: Optimize with compaction work on one table stages the rewrite
/// detached, publishes its pin, and writes or deletes no control object (the
/// adjacency artifact is written only when an edge table advances).
#[tokio::test]
async fn optimize_writes_no_control_object() {
    use omnigraph::instrumentation::CountingStorageAdapter;
    use omnigraph::storage::storage_for_uri;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    for (name, age) in [("opt-a", 41), ("opt-b", 42), ("opt-c", 43)] {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", age)]),
        )
        .await
        .unwrap();
    }
    drop(db);
    let uri = dir.path().to_str().unwrap();
    let (adapter, counts) = CountingStorageAdapter::new(storage_for_uri(uri).unwrap());
    let db = helpers::session(
        omnigraph::db::Omnigraph::open_with_storage(uri, adapter)
            .await
            .unwrap(),
    );

    let before_write_text = counts.write_text();
    let before_delete = counts.delete();
    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    assert!(
        stats
            .iter()
            .any(|stat| stat.type_key == "node:Person" && stat.committed()),
        "Person must compact: {stats:?}"
    );
    assert_eq!(
        counts.write_text() - before_write_text,
        0,
        "a detached compaction arms no recovery sidecar: no control-object write"
    );
    assert_eq!(
        counts.delete() - before_delete,
        0,
        "a detached compaction has no sidecar to delete after publication"
    );
}

/// Optimize is now one graph-wide writer rather than one writer per productive
/// table. Its planning and monotonic batch publication must stay bounded by the
/// current table set, not by graph commit-history depth. Each depth fixture is
/// normalized first, then receives the same three-commit productive tail so the
/// measured physical work is comparable.
#[tokio::test]
async fn optimize_manifest_reads_are_flat_in_history() {
    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        let graphs = tokio::join!(
            Box::pin(compacted_graph_at_depth(10)),
            Box::pin(compacted_graph_at_depth(DEEP_HISTORY_DEPTH))
        );
        for (depth, _dir, db) in [graphs.0, graphs.1] {
            commit_many(&db, 3).await;

            let commits_before = db.list_commits(None).await.unwrap().len();
            let (result, io) =
                measure(db.optimize_as(None, omnigraph::db::OptimizeRequest::default())).await;
            result.unwrap();
            assert_eq!(
                db.list_commits(None).await.unwrap().len(),
                commits_before + 1,
                "productive graph-wide Optimize must publish exactly one lineage commit"
            );
            eprintln!(
                "optimize depth~{depth}: __manifest={} data={} opens={}",
                io.manifest_reads, io.data_reads, io.data_open_count
            );
            curve.push((depth, io));
        }

        assert_flat(
            &curve,
            |counts| counts.manifest_reads,
            8,
            "graph-wide Optimize __manifest reads",
        );
        assert_flat(
            &curve,
            |counts| counts.data_open_count,
            2,
            "graph-wide Optimize data-table opens",
        );
    })
    .await;
}

/// Served-regime twin of `internal_table_scans_are_flat_in_history`: without
/// `optimize` between writes, the per-write `__manifest` reads stay flat because
/// every publish leaves one live fragment (formerly the `assert_grows` tripwire).
#[tokio::test]
async fn internal_table_scans_are_flat_without_compaction() {
    cost_harness(async {
        const ACTOR: &str = "act-cost-gate-served";
        let dir = tempfile::tempdir().unwrap();
        let db = local_graph(&dir).await;

        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        let mut current = 0u64;
        for d in [10u64, DEEP_HISTORY_DEPTH] {
            if d > current {
                commit_many_as(&db, (d - current) as usize, ACTOR).await;
                current = d;
            }
            // NO `db.optimize_as(None, omnigraph::db::OptimizeRequest::default())` here — that omission is the whole point. The flat gate
            // above compacts before measuring and so never exercises this served regime.
            let io = measure_insert_as(&db, &format!("served_{d}"), ACTOR).await;
            current += 1; // the measured write advanced depth by one
            eprintln!(
                "depth~{d} (uncompacted): data={} __manifest={}",
                io.data_reads, io.manifest_reads
            );
            curve.push((d, io));
        }

        assert_flat(
            &curve,
            |c| c.manifest_reads,
            4,
            "__manifest scan (uncompacted/served)",
        );
    })
    .await;
}

// The data-table OPENER history-gate (opener flat across depth) lives in
// `write_cost_s3.rs` — its history-dependence is an S3-only phenomenon. But the
// *probe that isolates* the opener (the `PrefixCounter` split) is validated here,
// every-PR, on local FS:

/// Proves the `PrefixCounter` opener/scan split — and that BOTH terms are now
/// flat in history on local FS. The opener was always O(1) locally (step 3a);
/// the merge-insert/RI fragment-scan term used to grow with fragment count and
/// was flattened by the dataset-opener unification attaching the shared
/// per-graph `Session` to write-side opens: fragment/manifest metadata is
/// immutable per version, so repeat writes serve it from the session cache
/// instead of re-reading O(depth) objects. This pins (a) the classifier
/// actually attributes reads to the opener bucket (non-zero, so a flat
/// assertion isn't vacuously flat-at-zero), and (b) the session-flattened scan
/// term stays flat — a regression red here means a write-side open dropped the
/// session. (The opener's history-dependence on a real object store stays
/// gated by `write_cost_s3.rs`.)
#[tokio::test]
async fn data_table_reads_split_into_flat_opener_and_scan_flat_with_session() {
    let dir = tempfile::tempdir().unwrap();
    let db = local_graph(&dir).await;

    let mut curve: Vec<(u64, IoCounts)> = Vec::new();
    let mut current = 0u64;
    for d in [10u64, DEEP_HISTORY_DEPTH] {
        if d > current {
            commit_many(&db, (d - current) as usize).await;
            current = d;
        }
        let io = measure_insert(&db, &format!("split_{d}")).await;
        current += 1;
        eprintln!(
            "depth~{d}: opener={} scan={} data_total={}",
            io.data_opener_reads, io.data_scan_reads, io.data_reads
        );
        curve.push((d, io));
    }

    // RFC 0067: a write on a warm handle opens nothing. The writer stages on
    // the handle the previous write landed in the read-handle cache, so the
    // opener term is zero at every depth; the flat assertion below therefore
    // pins zero, and a non-zero opener read here means a write-side open
    // stopped going through the held handle.
    assert_eq!(
        curve[0].1.data_opener_reads, 0,
        "a write on a warm handle stages on the held pin and opens nothing"
    );
    assert_flat(
        &curve,
        |c| c.data_opener_reads,
        4,
        "local data-table opener",
    );
    // Pre-session this term GREW with fragment count (the merge-insert/RI scan
    // re-reading O(depth) fragment metadata per write); the shared session
    // makes repeat reads of immutable metadata cache hits, so it is now flat.
    assert_flat(
        &curve,
        |c| c.data_scan_reads,
        4,
        "local data-table scan (session-cached)",
    );
}

// ── (B) Green-today regression guards — run on every PR ──

/// A single insert's *data-table* write cost is O(1): the table commit is a small
/// constant number of writes, independent of history.
#[tokio::test]
async fn single_insert_data_write_is_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let db = local_graph(&dir).await;
    commit_many(&db, 5).await;
    let io = measure_insert(&db, "w").await;
    eprintln!("single insert: data_writes={}", io.data_writes);
    assert!(
        io.data_writes <= 4,
        "data-table write_iops should be a small constant, got {}",
        io.data_writes
    );
}

/// The writer epoch check reads what the publish already loaded, so holding a
/// branch costs a write no request.
#[tokio::test]
async fn branch_claim_adds_no_request_to_a_write() {
    let (unclaimed, held) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    helpers::cost::assert_branch_claim_adds_no_request_to_a_write(
        &local_graph(&unclaimed).await,
        &local_graph(&held).await,
    )
    .await;
}

/// At a fixed shallow depth, the per-write object-store read count is below a
/// documented ceiling. Fails the moment a change *adds* a round-trip on the write
/// path — the "no new round-trip" guard.
///
/// Two folds keep the count low: RFC-013 Phase 7 put the `graph_commit` +
/// `graph_head` rows in the same publish merge-insert (no extra `__manifest`
/// write/scan per commit), and RFC-013 P2 collapsed the publish path's FOUR
/// `__manifest` scans (table locations + version entries + tombstones + a
/// separate `read_graph_lineage` for the parent) into ONE — the
/// `manifest_reads` sub-ceiling below would trip if any of those scans crept
/// back. Calibrated at depth ~5: ~26 `__manifest` reads / ~36 total after the
/// P2 fold (was ~44 / ~54 with the four separate scans).
#[tokio::test]
async fn write_op_count_ceiling_at_shallow_depth() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = local_graph(&dir).await;
        commit_many(&db, 5).await;
        let io = measure_insert(&db, "ceil").await;
        eprintln!(
            "depth~5: data={} __manifest={} total_reads={}",
            io.data_reads,
            io.manifest_reads,
            io.total_reads()
        );
        // Sub-ceiling on ground-truth `__manifest` reads. ~18 measured at this depth =
        // ~15 publish-path scans (one fold, not four — RFC-013 P2) + ~3 from the
        // warm-coordinator freshness probe, which ground truth now counts (the
        // `version_probes=1` call is 3 object-store RPCs). A re-added publish scan trips
        // this; `last_manifest_reads()` dumps the read log (method + path) so a breach
        // names the offending objects. (Deterministic on local FS.)
        const MANIFEST_CEILING: u64 = 24;
        assert!(
            io.manifest_reads <= MANIFEST_CEILING,
            "per-write __manifest reads {} exceeded ceiling {MANIFEST_CEILING} — a publish-path \
         scan was re-added (RFC-013 P2 folds them into one). Reads: {:#?}",
            io.manifest_reads,
            last_manifest_reads(),
        );
        const CEILING: u64 = 80;
        assert!(
            io.total_reads() <= CEILING,
            "per-write read ops {} exceeded ceiling {CEILING} — a new round-trip was added",
            io.total_reads()
        );
    })
    .await;
}

/// Multi-table staging (#504) stages independent tables concurrently. Concurrency
/// is a latency change, not a cost change: the work a two-table mutation does must
/// stay bounded by the tables it touches and stay **flat across commit-history
/// depth**, exactly like the single-table writes above. Without this gate the
/// concurrent path could regress into re-resolving per-table state at depth — each
/// stage paying its own history-proportional scan — and the equivalence test in
/// `writes.rs` would still pass, because the results would remain correct while the
/// write got quadratically slower on a deep graph.
#[tokio::test]
async fn multi_table_staging_is_flat_in_history() {
    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        let graphs = tokio::join!(
            Box::pin(compacted_graph_at_depth(10)),
            Box::pin(compacted_graph_at_depth(DEEP_HISTORY_DEPTH))
        );
        for (depth, _dir, db) in [graphs.0, graphs.1] {
            // One mutation, two tables (Person node + Knows edge) — the shape that
            // actually exercises concurrent staging. The edge points at a node
            // `commit_many` already created, so referential integrity passes.
            let (result, io) = measure(db.mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person_and_friend",
                &mixed_params(
                    &[
                        ("$name", &format!("staged_{depth}")),
                        ("$friend", "commit_many_0"),
                    ],
                    &[("$age", 30)],
                ),
            ))
            .await;
            result.unwrap();
            eprintln!(
                "multi-table staging depth~{depth}: __manifest={} data={} total={}",
                io.manifest_reads,
                io.data_reads,
                io.total_reads()
            );
            curve.push((depth, io));
        }

        assert_flat(
            &curve,
            |counts| counts.manifest_reads,
            6,
            "multi-table staging __manifest reads",
        );
        assert_flat(
            &curve,
            |counts| counts.data_reads,
            6,
            "multi-table staging data reads",
        );
    })
    .await;
}

// ── (C) Fitness assert via the staged-write probes ──

/// A keyed `Person` insert routes through the exact-id fenced adapter exactly
/// once, does no bare `stage_append`, and builds no vector-index artifact. The
/// standard graph's `Person` table has an id BTREE, so the upsert's exact-id
/// probe finds the key absent and stages the join-free fenced insert rather
/// than the merge join (#1248); `forbidden_apis` separately closes generic/bare
/// graph call sites.
#[tokio::test]
async fn keyed_insert_routes_through_fenced_adapter_only() {
    let dir = tempfile::tempdir().unwrap();
    let db = local_graph(&dir).await;
    let (res, _io, staged) = measure_with_staged(db.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "fit")], &[("$age", 30)]),
    ))
    .await;
    res.unwrap();
    assert_eq!(
        staged.stage_fenced_insert, 1,
        "keyed Person insert stages one exact-id fenced insert"
    );
    assert_eq!(
        staged.stage_merge_insert, 0,
        "an all-new keyed insert on an indexed table pays no merge join"
    );
    assert_eq!(
        staged.stage_append, 0,
        "keyed insert must not use bare stage_append"
    );
    assert_eq!(
        staged.stage_vector_index, 0,
        "no vector-index artifact build on a plain insert"
    );
}

// ── (D) Step-3b capture-once fitness asserts (RED today → GREEN after WriteTxn) ──

/// A write reads no schema contract file (0 `read_text` + 0 `exists`; 7 + 4
/// before the row): the identity rides the pinned manifest version and the
/// pre-effect gate compares the live version's identity against the token.
#[tokio::test]
async fn write_schema_io_is_bounded_to_capture_fence_and_effect_gate() {
    use omnigraph::instrumentation::CountingStorageAdapter;
    use omnigraph::storage::storage_for_uri;

    let dir = tempfile::tempdir().unwrap();
    let _ = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let (adapter, counts) = CountingStorageAdapter::new(storage_for_uri(uri).unwrap());
    let db = helpers::session(
        omnigraph::db::Omnigraph::open_with_storage(uri, adapter)
            .await
            .unwrap(),
    );

    let before_read_text = counts.read_text();
    let before_exists = counts.exists();
    let before_write_text = counts.write_text();
    let before_delete = counts.delete();
    db.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "schema_once")], &[("$age", 30)]),
    )
    .await
    .unwrap();

    let read_text_delta = counts.read_text() - before_read_text;
    let exists_delta = counts.exists() - before_exists;
    let write_text_delta = counts.write_text() - before_write_text;
    let delete_delta = counts.delete() - before_delete;
    eprintln!(
        "schema-contract reads on one write: read_text={read_text_delta} exists={exists_delta}"
    );
    assert_eq!(
        read_text_delta, 0,
        "a write reads no schema contract file: the identity rides the pinned manifest version",
    );
    assert_eq!(exists_delta, 0, "a write probes no schema contract file",);
    assert_eq!(
        write_text_delta, 0,
        "a detached write arms no recovery sidecar (RFC 0067): no control-object write",
    );
    assert_eq!(
        delete_delta, 0,
        "a detached write has no sidecar to delete after publication",
    );
}

/// A keyed single-table write must open its DATA table AT MOST ONCE. Today it opens
/// ~4× (accumulation, staging, commit drift-guard, publish-prepare/index-build), each
/// a fresh cold `Dataset::open`. Step 3b opens the base once (a *session-aware* base
/// open is deferred to step 5), threads the commit-return handle, and replaces the
/// drift-guard open with a cheap `latest_version_id` probe — collapsing to 1 open.
/// Counted by `data_open_count`, the
/// table-class-scoped chokepoint probe: the internal-table opens (publisher CAS +
/// commit-graph append) are EXCLUDED, since they are unrelated to data-table reuse and
/// would otherwise keep this count >1 regardless of threading. (`forbidden_apis` keeps
/// engine code outside the storage layer from opening datasets except through the
/// instrumented chokepoints — `table_store.rs`'s own direct opens are branch-management
/// ops, not this keyed-write path.)
#[tokio::test]
async fn keyed_insert_opens_table_at_most_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = local_graph(&dir).await;
    let io = {
        let (res, io) = measure(db.mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "opens")], &[("$age", 30)]),
        ))
        .await;
        res.unwrap();
        io
    };
    eprintln!(
        "data_open_count={} internal_open_count={} for a single-table keyed insert",
        io.data_open_count, io.internal_open_count
    );
    assert!(
        io.data_open_count <= 1,
        "a keyed single-table write must open its data table at most once, got {}",
        io.data_open_count,
    );
}

// ── (E) Ground-truth __manifest counting (PR2.1) — the blind-spot guard ──

/// Named-branch probes use the warm coordinator's store; the whole-operation
/// meter must include reads that a fresh-opener-only meter misses.
#[tokio::test]
async fn manifest_reads_capture_warm_probe() {
    async fn warm_write() -> u64 {
        let dir = tempfile::tempdir().unwrap();
        let db = local_graph(&dir).await;
        commit_many(&db, 3).await;
        db.branch_create("meter").await.unwrap();
        db.sync_branch("meter").await.unwrap();
        let (result, io) = measure(db.mutate(
            "meter",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "metered")], &[("$age", 30)]),
        ))
        .await;
        result.unwrap();
        io.manifest_reads
    }
    let (fresh, (full, reads)) = tokio::join!(
        Box::pin(warm_write()),
        cost_harness(async move {
            let full = warm_write().await;
            (full, last_manifest_reads())
        })
    );
    assert!(
        full > fresh,
        "warm-coordinator probe reads must enter the full meter: full={full}, fresh={fresh}, reads={reads:#?}"
    );
}

// ── (F) Batched committed `@unique` probes — flat in DELTA rows ──

/// The committed cross-version `@unique` probe is BATCHED per (table, group):
/// one dataset open + one filtered scan per group regardless of how many rows
/// the delta carries. Pre-batching shape (the ~40× S3 merge-vs-overwrite gap):
/// Pass 3 of `evaluate_unique` awaited one probe PER ROW, and each probe
/// re-opened the dataset (validation snapshots deliberately carry no read
/// caches), so `data_open_count` grew ~1:1 with delta rows. This sweeps DELTA
/// SIZE (not history depth) at a fixed shallow history and pins the flat term.
#[tokio::test]
async fn unique_probe_io_is_flat_in_delta_rows() {
    const UNIQUE_COST_SCHEMA: &str = r#"
node User {
    name: String @key
    email: String? @unique
}
"#;
    fn users_jsonl(tag: &str, rows: u64) -> String {
        (0..rows)
            .map(|i| {
                format!(
                    r#"{{"type":"User","data":{{"name":"{tag}-{i}","email":"{tag}-{i}@example.com"}}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    let mut curve: Vec<(u64, IoCounts)> = Vec::new();
    for rows in [4u64, 64] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::session(
            omnigraph::db::Omnigraph::init(uri, UNIQUE_COST_SCHEMA)
                .await
                .unwrap(),
        );
        // Committed baseline so the cross-version `@unique` probe has a
        // non-empty committed view (an empty view skips the probe entirely).
        db.load_jsonl(&users_jsonl("seed", 4), omnigraph::loader::LoadMode::Append)
            .await
            .unwrap();
        let (res, io) = measure(db.load_jsonl(
            &users_jsonl(&format!("delta{rows}"), rows),
            omnigraph::loader::LoadMode::Append,
        ))
        .await;
        res.unwrap();
        eprintln!(
            "unique-probe load of {rows} rows: data_open_count={} data_scan_reads={}",
            io.data_open_count, io.data_scan_reads
        );
        curve.push((rows, io));
    }
    // Pre-batching this grew ~1:1 with rows (4 → ~8 opens vs 64 → ~68); batched
    // it is one probe open per (table, group) plus the load's own constant opens.
    assert_flat(
        &curve,
        |c| c.data_open_count,
        4,
        "data-table opens per load (batched unique probe)",
    );
    assert_flat(
        &curve,
        |c| c.data_scan_reads,
        16,
        "data-table scan reads per load (batched unique probe)",
    );
}

#[tokio::test]
async fn named_write_capture_reuses_the_exact_local_publication() {
    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        db.branch_create("feature").await.unwrap();
        for (age, expected_scans) in [(31, 1), (32, 0)] {
            let (result, io) = measure(helpers::mutate_branch(
                &db,
                "feature",
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Alice")], &[("$age", age)]),
            ))
            .await;
            result.unwrap();
            assert_eq!(io.manifest_scan_count, expected_scans, "age {age}: {io:?}");
            assert!(io.version_probes > 0 && io.manifest_reads > 0);
        }
        let foreign = helpers::session(
            omnigraph::db::Omnigraph::open(dir.path().to_str().unwrap())
                .await
                .unwrap(),
        );
        helpers::mutate_branch(
            &foreign,
            "feature",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Bob")], &[("$age", 77)]),
        )
        .await
        .unwrap();
        let (result, io) = measure(helpers::mutate_branch(
            &db,
            "feature",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Alice")], &[("$age", 33)]),
        ))
        .await;
        result.unwrap();
        assert!(io.manifest_scan_count > 0 && io.manifest_read_bytes > 0);
        for (branch, name, age) in [
            ("feature", "Alice", 33),
            ("feature", "Bob", 77),
            ("main", "Alice", 30),
            ("main", "Bob", 25),
        ] {
            let result = db
                .query(
                    omnigraph::db::ReadTarget::branch(branch),
                    helpers::TEST_QUERIES,
                    "get_person",
                    &helpers::params(&[("$name", name)]),
                )
                .await
                .unwrap();
            let batch = result.concat_batches().unwrap();
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<arrow_array::Int32Array>()
                    .unwrap()
                    .value(0),
                age
            );
        }
    })
    .await;
}

/// A deterministic cross-run I/O assertion; GQT --measure reports counts,
/// but baseline differences do not fail a case. A validation opens each
/// committed table once under either pool, so the reuse shows in the reads.
#[tokio::test]
async fn load_csv_reuses_endpoint_reads_and_falls_back_under_a_small_pool() {
    use omnigraph::db::Omnigraph;
    use omnigraph::loader::{CsvLoadRequest, LoadMode};
    use omnigraph::settings::{SettingId, SettingValue, Source};
    use omnigraph::{ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy};
    use omnigraph_compiler::query::ast::LoadTarget;

    const SCHEMA: &str = "node Person { name: String @key }\nedge Knows: Person -> Person\n";
    const PEOPLE: &str = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Person","data":{"name":"Bob"}}"#;
    cost_harness(async {
        let source_dir = tempfile::tempdir().unwrap();
        let csv_path = source_dir.path().join("knows.csv");
        std::fs::write(&csv_path, "from,to\nAlice,Bob\nBob,Alice\n").unwrap();
        for mode in [LoadMode::Overwrite, LoadMode::Append, LoadMode::Merge] {
            let mut counts = Vec::new();
            for budget in [3 * 1024 * 1024, 150 * 1024 * 1024] {
                let policy = ExternalBlobPolicy::allow(vec![
                    ExternalBlobBase::new(
                        url::Url::from_directory_path(source_dir.path()).unwrap(),
                        ExternalBlobExecutionScope::EmbeddedOnly,
                    )
                    .unwrap(),
                ])
                .unwrap();
                let graph_dir = tempfile::tempdir().unwrap();
                let mut db = helpers::session(
                    Omnigraph::init(graph_dir.path().to_str().unwrap(), SCHEMA)
                        .await
                        .unwrap()
                        .with_external_blob_policy(policy)
                        .unwrap(),
                );
                db.load_jsonl(PEOPLE, LoadMode::Overwrite).await.unwrap();
                db.set(SettingId::QueryMemoryBytes, &SettingValue::Integer(budget), Source::File).unwrap();
                let request = CsvLoadRequest {
                    source: format!("file://{}", csv_path.display()),
                    target: LoadTarget::Edge("Knows".into()),
                    mode,
                    delimiter: b',',
                    header: true,
                    columns: None,
                };
                let (receipt, io) = measure(db.load_csv_as_with_receipt("main", &request, None)).await;
                let receipt = receipt.unwrap_or_else(|error| panic!("{mode:?}, {budget}: {error}"));
                assert_eq!(receipt.result.edges_loaded.values().sum::<usize>(), 2);
                assert_eq!(helpers::count_rows_branch(&db, "main", "edge:Knows").await, 2);
                assert_eq!(helpers::count_rows_branch(&db, "main", "node:Person").await, 2);
                counts.push(io);
            }
            let [uncached, cached] = counts.as_slice() else { unreachable!() };
            assert!(cached.data_open_count <= uncached.data_open_count,
                "{mode:?}: reuse must not open more tables; uncached={uncached:?}, cached={cached:?}");
            assert!(cached.data_reads < uncached.data_reads,
                "{mode:?}: reuse must reduce total data-table reads; uncached={uncached:?}, cached={cached:?}");
        }
    }).await;
}

// ── (D) Keyed merge routes: the decision AND what each route reads ──
//
// Contract: keeps E2, E3, E5, write:5; the cost claim is for the Sync activity
// (small keyed upserts into a large table) and Acquire (keyed loads in bounded
// batches) of docs/dev/workload.md, in opposite directions.
//
// A `load --mode merge` that mixes new and present keys stages through Lance's
// merge-insert on one of two routes (`choose_keyed_merge_route`): the indexed
// route takes every source column of the present rows through the id BTREE and
// reads nothing else of the table; the join reads the id column of every
// fragment. The price compares those two reads, so each case pins the route the
// engine chose (the `StagedCounts` probe) and the bytes that route read, on a
// local store where Lance's request log is deterministic. Two table sizes above
// the crossover show the indexed route's read does not follow the table and the
// join's does; a wide table shows the same batch changing route.

const KEYED_COST_SCHEMA_NARROW: &str = "node Item {\n  slug: String @key\n  n: I32\n}\n";

fn keyed_cost_schema_wide() -> String {
    let mut schema = String::from("node Item {\n  slug: String @key\n");
    for column in 0..12 {
        schema.push_str(&format!("  p{column}: String?\n"));
    }
    schema.push_str("}\n");
    schema
}

fn keyed_cost_row(wide: bool, id: usize, tag: &str) -> String {
    let mut data = format!("\"slug\":\"item-{id:08}\"");
    if wide {
        for column in 0..12 {
            data.push_str(&format!(",\"p{column}\":\"{tag}-{column}-{id}\""));
        }
    } else {
        data.push_str(&format!(",\"n\":{}", id % 1000));
    }
    format!("{{\"type\":\"Item\",\"data\":{{{data}}}}}\n")
}

/// A table of `rows` items with its id BTREE built. Callers measure on a
/// session opened afterwards (`keyed_cost_session`): a handle the build kept
/// warm would carry no tracker, and its reads would go uncounted.
async fn keyed_cost_table(dir: &tempfile::TempDir, wide: bool, rows: usize) {
    let schema = if wide {
        keyed_cost_schema_wide()
    } else {
        KEYED_COST_SCHEMA_NARROW.to_string()
    };
    let db = helpers::session(
        omnigraph::db::Omnigraph::init(dir.path().to_str().unwrap(), &schema)
            .await
            .unwrap(),
    );
    let data: String = (0..rows)
        .map(|id| keyed_cost_row(wide, id, "base"))
        .collect();
    db.load_jsonl(&data, omnigraph::loader::LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
}

async fn keyed_cost_session(dir: &tempfile::TempDir) -> omnigraph::Session {
    helpers::session(
        omnigraph::db::Omnigraph::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    )
}

/// One merge load of `present` existing keys spread over the table and `new`
/// new keys: the route the engine took and the data bytes and requests read.
async fn keyed_merge_cost(
    dir: &tempfile::TempDir,
    wide: bool,
    rows: usize,
    present: usize,
    new: usize,
) -> (crate::helpers::cost::StagedCounts, IoCounts) {
    let mut batch = String::new();
    for k in 0..present {
        batch.push_str(&keyed_cost_row(wide, k * (rows / present.max(1)), "upd"));
    }
    for k in 0..new {
        batch.push_str(&keyed_cost_row(wide, rows + k, "new"));
    }
    let db = keyed_cost_session(dir).await;
    let (result, io, staged) =
        measure_with_staged(db.load_jsonl(&batch, omnigraph::loader::LoadMode::Merge)).await;
    result.unwrap();
    eprintln!(
        "keyed merge {} rows={rows} present={present} new={new}: merge_insert={} indexed={} known_present={} fenced={} | data reads={} bytes={}",
        if wide { "wide" } else { "narrow" },
        staged.stage_merge_insert,
        staged.stage_indexed_merge_insert,
        staged.stage_known_present_update,
        staged.stage_fenced_insert,
        io.data_reads,
        io.data_read_bytes
    );
    (staged, io)
}

#[tokio::test]
async fn keyed_merge_route_and_its_reads_follow_the_price() {
    cost_harness(async {
        // Narrow table, two sizes above the crossover for a few present keys.
        let mut few_present: Vec<(usize, IoCounts)> = Vec::new();
        let mut many_present: Vec<(usize, IoCounts)> = Vec::new();
        for rows in [50_000usize, 200_000] {
            let dir = tempfile::tempdir().unwrap();
            keyed_cost_table(&dir, false, rows).await;

            // Mostly new keys, one present: the indexed route, which reads next
            // to nothing of the table whatever its size.
            let (staged, io) = keyed_merge_cost(&dir, false, rows, 1, 49).await;
            assert_eq!(staged.stage_merge_insert, 1, "{rows} rows, 1 present");
            assert_eq!(
                staged.stage_indexed_merge_insert, 1,
                "{rows} rows, 1 present: indexed route"
            );
            assert!(
                io.data_read_bytes < (rows as u64) * 9 / 2,
                "{rows} rows: the indexed route read {} bytes, half an id scan is {}",
                io.data_read_bytes,
                rows * 9 / 2
            );
            few_present.push((rows, io));

            // Many present keys: the take costs more than the id scan, so the
            // join, which reads the id column of every row.
            let (staged, io) = keyed_merge_cost(&dir, false, rows, 1_500, 10).await;
            assert_eq!(staged.stage_merge_insert, 1, "{rows} rows, 1500 present");
            assert_eq!(
                staged.stage_indexed_merge_insert, 0,
                "{rows} rows, 1500 present: join"
            );
            assert!(
                io.data_read_bytes > (rows as u64) * 4,
                "{rows} rows: the join read {} bytes, an id scan is about {}",
                io.data_read_bytes,
                rows * 9
            );
            many_present.push((rows, io));
        }
        let (small, large) = (&few_present[0].1, &few_present[1].1);
        assert!(
            large.data_read_bytes <= small.data_read_bytes * 2 + 64 * 1024,
            "the indexed route's read followed the table: 50k rows {} bytes, 200k rows {} bytes",
            small.data_read_bytes,
            large.data_read_bytes
        );
        let (small, large) = (&many_present[0].1, &many_present[1].1);
        assert!(
            large.data_read_bytes > small.data_read_bytes * 2,
            "the join's read did not follow the table: 50k rows {} bytes, 200k rows {} bytes",
            small.data_read_bytes,
            large.data_read_bytes
        );

        // The same batch over the same number of rows: a wide table costs more
        // to take per present row, so it changes route.
        let rows = 60_000usize;
        let narrow_dir = tempfile::tempdir().unwrap();
        keyed_cost_table(&narrow_dir, false, rows).await;
        let (staged, narrow_io) = keyed_merge_cost(&narrow_dir, false, rows, 40, 10).await;
        assert_eq!(
            staged.stage_indexed_merge_insert, 1,
            "narrow, 40 present: indexed route"
        );
        let wide_dir = tempfile::tempdir().unwrap();
        keyed_cost_table(&wide_dir, true, rows).await;
        let (staged, wide_io) = keyed_merge_cost(&wide_dir, true, rows, 40, 10).await;
        assert_eq!(staged.stage_merge_insert, 1, "wide, 40 present");
        assert_eq!(
            staged.stage_indexed_merge_insert, 0,
            "wide, 40 present: join"
        );
        assert!(
            wide_io.data_read_bytes > (rows as u64) * 4,
            "the join over the wide table read {} bytes, an id scan is about {}",
            wide_io.data_read_bytes,
            rows * 9
        );
        let _ = narrow_io;

        // All present, few: the same price picks the known-present update.
        // On a fresh table: the merges above left an uncovered tail.
        let fresh_dir = tempfile::tempdir().unwrap();
        keyed_cost_table(&fresh_dir, false, rows).await;
        let (staged, _) = keyed_merge_cost(&fresh_dir, false, rows, 5, 0).await;
        assert_eq!(staged.stage_known_present_update, 1, "5 present, none new");
    })
    .await;
}

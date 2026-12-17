//! EMPIRICAL VALIDATION of the branch-merge latency analysis (investigation
//! artifact). Two claims from the code review, measured at the object-store
//! boundary with the shared `helpers::cost` harness:
//!
//!  1. `merge_validation_opens_untouched_tables` — `validate_merge_candidates`
//!     loops EVERY catalog node/edge type and opens each (untouched tables fall
//!     through to the target snapshot), so a merge whose delta touches ONE table
//!     still opens ALL tables. Cost ∝ #types (whole graph), not ∝ delta.
//!
//!  2. `merge_manifest_cost_grows_with_history` — retained manifest probes and
//!     coherent state+lineage decoding cap the diverged route at four manifest
//!     opens/scans, but each surviving append-only journal fold remains
//!     O(history). On an un-compacted graph, merge `__manifest` reads therefore
//!     still grow with commit depth (Regime A — the production RustFS/S3 case).
//!
//! Both bodies run on a 64 MiB-stack thread: the debug-build merge future plus
//! the `cost_harness`/`measure` task-local layers overflow the default 2 MiB test
//! stack (the same reason these cost tests raise `recursion_limit`).

use std::future::Future;

use crate::helpers::cost::{
    DEEP_HISTORY_DEPTH, IoCounts, assert_flat, cost_harness, local_graph, measure,
    measure_with_staged,
};
use crate::helpers::{
    MUTATION_QUERIES, collect_column_strings, commit_many, mixed_params, read_table_branch,
    with_setting,
};
use omnigraph::db::MergeOutcome;
use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};

/// Run an async test body on a thread with a large stack. The debug merge future
/// is deep enough to overflow the default test-thread stack under the cost
/// harness's extra async layers.
fn on_big_stack<F>(body: impl FnOnce() -> F + Send + 'static)
where
    F: Future<Output = ()>,
{
    std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(body());
        })
        .unwrap()
        .join()
        .unwrap();
}

/// CLAIM 1 (post-#5): merge validation is Δ-scoped, not whole-graph. The fixture
/// has 4 tables (Person, Company, Knows, WorksAt). A merge whose only change is
/// one inserted Person must NOT open the untouched tables for validation — cost
/// follows the delta, not the catalog. Pre-#5 this opened ~6 tables via a
/// full-graph validation scan; the index-backed evaluator probes only the
/// committed Person table (for uniqueness) plus the delta, and RFC-022 v4
/// re-opens the one physical effect to prove its exact transaction history
/// before confirmation.
#[test]
fn merge_validation_is_delta_scoped() {
    on_big_stack(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db = local_graph(&dir).await;

        // Control: a 1-row insert on main — the write path opens only the
        // touched table (Person).
        let (ctrl_res, ctrl) = measure(db.mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "ctrl")], &[("$age", 30)]),
        ))
        .await;
        ctrl_res.unwrap();

        // Branch + a one-row change touching ONLY Person.
        db.branch_create("feature").await.unwrap();
        db.mutate(
            "feature",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "f1")], &[("$age", 41)]),
        )
        .await
        .unwrap();

        let insert_probes = MergeWriteProbes::default();
        let (res, io, staged) = measure_with_staged(with_merge_write_probes(
            insert_probes.clone(),
            db.branch_merge("feature", "main"),
        ))
        .await;
        res.unwrap();

        eprintln!(
            "CONTROL  1-row insert on main : data_open_count={} internal_open_count={} \
             manifest_scan_count={} data_reads={} manifest_reads={}",
            ctrl.data_open_count,
            ctrl.internal_open_count,
            ctrl.manifest_scan_count,
            ctrl.data_reads,
            ctrl.manifest_reads
        );
        eprintln!(
            "MERGE    1-Person-row delta   : data_open_count={} internal_open_count={} \
             manifest_scan_count={} data_reads={} manifest_reads={} \
             [stage_append={} stage_merge_insert={} stage_fenced_insert={} stage_vector_index={}] \
             proven_history_reads={}",
            io.data_open_count,
            io.internal_open_count,
            io.manifest_scan_count,
            io.data_reads,
            io.manifest_reads,
            staged.stage_append,
            staged.stage_merge_insert,
            staged.stage_fenced_insert,
            staged.stage_vector_index,
            insert_probes.proven_insert_history_read_calls(),
        );

        assert!(
            (1..=1024).contains(&insert_probes.proven_insert_history_read_calls()),
            "pure-insert history must use the bounded transaction-only reader"
        );

        // The proof: only Person changed, so the merge opens only Person-related
        // state: pinned base + source, fresh source-authority recheck, target
        // pre-arm handle, and post-effect exact-chain confirmation. The final
        // reopen is required to prove the landed transaction chain is still at
        // HEAD rather than buried by an external writer. None of these opens an
        // untouched Company / Knows / WorksAt table.
        // Pre-#5 this was ~6 (every catalog table, full-scanned).
        assert!(
            io.data_open_count <= 5,
            "merge of a 1-Person delta opened {} data tables; expected <= 5 (Δ-scoped, including source authority and exact-chain confirmation). \
             Pre-#5 it opened every catalog table (~6) via a whole-graph validation scan.",
            io.data_open_count
        );
        const COMMON_MERGE_MANIFEST_OPEN_CEILING: u64 = 3;
        const COMMON_MERGE_MANIFEST_SCAN_CEILING: u64 = 3;
        assert!(
            io.internal_open_count <= COMMON_MERGE_MANIFEST_OPEN_CEILING,
            "common one-table fast-forward merge opened internal tables {} times; expected <= \
             {COMMON_MERGE_MANIFEST_OPEN_CEILING}",
            io.internal_open_count,
        );
        assert!(
            io.manifest_scan_count <= COMMON_MERGE_MANIFEST_SCAN_CEILING,
            "common one-table fast-forward merge scanned __manifest {} times; expected <= \
             {COMMON_MERGE_MANIFEST_SCAN_CEILING}",
            io.manifest_scan_count,
        );

        // True three-way scalar merge: source and target both advance from the
        // same base on disjoint rows. The Blob descriptor preflight must not
        // add a second full base/source/target scan to an ordinary table.
        db.branch_create("scalar-three-way").await.unwrap();
        db.mutate(
            "scalar-three-way",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "source-only")], &[("$age", 42)]),
        )
        .await
        .unwrap();
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "target-only")], &[("$age", 43)]),
        )
        .await
        .unwrap();
        db.mutate(
            "scalar-three-way",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "ctrl")], &[("$age", 31)]),
        )
        .await
        .unwrap();
        let probes = MergeWriteProbes::default();
        let (res, three_way_io) = measure(with_merge_write_probes(
            probes.clone(),
            db.branch_merge("scalar-three-way", "main"),
        ))
        .await;
        res.unwrap();
        assert_eq!(probes.stage_fenced_insert_calls(), 1);
        assert_eq!(probes.stage_fenced_insert_rows(), 1);
        assert_eq!(probes.stage_known_present_update_calls(), 1);
        assert_eq!(probes.stage_known_present_update_rows(), 1);
        assert_eq!(
            probes.stage_merge_insert_calls(),
            0,
            "general merge must preserve insertion/update presence instead of staging upserts"
        );
        let walks = probes.completed_full_walk_classification_calls();
        let lineage = probes.completed_lineage_classification_calls();
        assert!(
            (1..=2).contains(&(walks + lineage)),
            "one table must complete classification"
        );
        assert!(walks <= 1 && lineage <= 1, "each classifier may run once");
        assert_eq!(
            probes.ordered_cursor_scan_calls(),
            3 * walks,
            "only the full-walk classifier opens three full cursors; Blob selection must not repeat them"
        );
        eprintln!(
            "MERGE    scalar three-way      : data_reads={} ordered_cursors={} full_walks={} lineage={}",
            three_way_io.data_reads,
            probes.ordered_cursor_scan_calls(),
            walks,
            lineage,
        );

        // One deletion inside a shared fragment must fetch only its known
        // base-live offset. Grow that fragment with a fixed one-row delta;
        // default debug Verify checks both classifiers against the same pins.
        {
            let rows = 1024;
            let prefix = format!("dv-{rows}");
            let jsonl = (0..rows).map(|i| format!(
                "{{\"type\":\"Person\",\"data\":{{\"name\":\"{prefix}-{i}\",\"age\":20}}}}\n"
            )).collect::<String>();
            db.load("main", &jsonl, omnigraph::loader::LoadMode::Append)
                .await
                .unwrap();
            db.branch_create(&prefix).await.unwrap();
            let deleted_name = format!("{prefix}-0");
            db.mutate(
                &prefix,
                MUTATION_QUERIES,
                "remove_person",
                &mixed_params(&[("$name", &deleted_name)], &[]),
            )
            .await
            .unwrap();
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", &format!("{prefix}-target"))], &[("$age", 42)]),
            )
            .await
            .unwrap();
            let deletion = MergeWriteProbes::default();
            let (result, deletion_io) = measure(with_merge_write_probes(
                deletion.clone(),
                db.branch_merge(&prefix, "main"),
            ))
            .await;
            eprintln!(
                "MERGE    shared-fragment delete: fragment_rows={rows} data_reads={} manifest_reads={} full_walks={} lineage={} candidate_scan_rows={} address_take_calls={} address_take_rows={} address_take_max_rows={}",
                deletion_io.data_reads,
                deletion_io.manifest_reads,
                deletion.completed_full_walk_classification_calls(),
                deletion.completed_lineage_classification_calls(),
                deletion.lineage_candidate_scan_rows(),
                deletion.lineage_candidate_address_take_calls(),
                deletion.lineage_candidate_address_take_rows(),
                deletion.lineage_candidate_address_take_max_rows(),
            );
            assert_eq!(result.unwrap().outcome, omnigraph::db::MergeOutcome::Merged);
            assert_eq!(
                deletion.completed_lineage_classification_calls(),
                1,
                "the eligible deletion fixture must exercise lineage discovery, not silently fall back"
            );
            assert_eq!(deletion.lineage_candidate_address_take_calls(), 1);
            assert_eq!(deletion.lineage_candidate_address_take_rows(), 1);
            assert_eq!(deletion.lineage_candidate_address_take_max_rows(), 1);
            assert_eq!(
                deletion.lineage_candidate_scan_rows(),
                1,
                "only the target's new one-row fragment may be scanned, not the {rows}-row deletion fragment"
            );
            let snapshot = db
                .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
                .await
                .unwrap();
            let table = snapshot.open_dataset("node:Person").await.unwrap();
            assert_eq!(
                table
                    .count_rows(Some(format!("name = '{deleted_name}'")))
                    .await
                    .unwrap(),
                0
            );
            assert_eq!(
                table
                    .count_rows(Some(format!("name = '{prefix}-1'")))
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                table
                    .count_rows(Some(format!("name = '{prefix}-target'")))
                    .await
                    .unwrap(),
                1
            );
        }
    });
}

#[test]
fn merge_lineage_setting_selects_the_completed_classifier() {
    on_big_stack(|| async {
        let mut merged_names: Vec<(&str, Vec<String>)> = Vec::new();
        for (mode, expected_walks, expected_lineage) in
            [("off", 1, 0), ("on", 0, 1), ("verify", 1, 1)]
        {
            let dir = tempfile::tempdir().unwrap();
            let db = with_setting(&local_graph(&dir).await, "merge_lineage", mode);
            assert_eq!(
                db.settings().merge_lineage(),
                omnigraph::settings::MergeLineage::from_spelling(mode).unwrap()
            );
            let jsonl = (0..8)
                .map(|i| {
                    format!("{{\"type\":\"Person\",\"data\":{{\"name\":\"lm-{i}\",\"age\":20}}}}\n")
                })
                .collect::<String>();
            db.load("main", &jsonl, omnigraph::loader::LoadMode::Append)
                .await
                .unwrap();
            db.branch_create("feature").await.unwrap();
            db.mutate(
                "feature",
                MUTATION_QUERIES,
                "remove_person",
                &mixed_params(&[("$name", "lm-0")], &[]),
            )
            .await
            .unwrap();
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "lm-target")], &[("$age", 42)]),
            )
            .await
            .unwrap();

            let probes = MergeWriteProbes::default();
            let outcome =
                with_merge_write_probes(probes.clone(), db.branch_merge("feature", "main"))
                    .await
                    .unwrap();
            assert_eq!(
                outcome.outcome,
                MergeOutcome::Merged,
                "merge_lineage = {mode}"
            );
            assert_eq!(
                probes.completed_full_walk_classification_calls(),
                expected_walks,
                "merge_lineage = {mode}: completed full-walk classifications"
            );
            assert_eq!(
                probes.completed_lineage_classification_calls(),
                expected_lineage,
                "merge_lineage = {mode}: completed lineage classifications"
            );

            let mut names = collect_column_strings(
                &read_table_branch(&db, "main", "node:Person").await,
                "name",
            );
            names.sort();
            assert!(
                !names.iter().any(|name| name == "lm-0"),
                "merge_lineage = {mode}"
            );
            assert_eq!(names.iter().filter(|name| *name == "lm-target").count(), 1);
            assert_eq!(names.iter().filter(|name| *name == "lm-1").count(), 1);
            merged_names.push((mode, names));
        }
        for (mode, names) in &merged_names[1..] {
            assert_eq!(
                names, &merged_names[0].1,
                "merge_lineage = {mode} must merge the same rows as {}",
                merged_names[0].0
            );
        }
    });
}

/// A Blob table both sides changed classifies from lineage candidates like any
/// other table. On `on`, neither the descriptor selection nor the staging reads
/// the whole table (no full ordered cursor), `verify` runs both classifiers,
/// and every mode merges the same rows and Blob bytes.
#[test]
fn three_way_blob_merge_reads_only_lineage_candidates_issue_1222() {
    const BLOB_SCHEMA: &str =
        "node Document {\n    title: String @key\n    content: Blob?\n    note: String?\n}\n";
    const BLOB_MUTATIONS: &str = r#"
query insert_doc($title: String, $content: Blob, $note: String) {
    insert Document { title: $title, content: $content, note: $note }
}

query update_doc_note($title: String, $note: String) {
    update Document set { note: $note } where title = $title
}
"#;
    on_big_stack(|| async {
        let mut merged_rows: Vec<(&str, Vec<String>)> = Vec::new();
        // (mode, full walks, lineage classifications, full ordered-cursor scans)
        for (mode, expected_walks, expected_lineage, expected_full_scans) in
            [("off", 1, 0, 6), ("on", 0, 1, 0), ("verify", 1, 1, 6)]
        {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let db = crate::helpers::session(
                omnigraph::db::Omnigraph::init(uri, BLOB_SCHEMA)
                    .await
                    .unwrap(),
            );
            let db = with_setting(&db, "merge_lineage", mode);
            let jsonl = (0..8)
                .map(|i| {
                    format!(
                        "{{\"type\":\"Document\",\"data\":{{\"title\":\"doc-{i}\",\"content\":\"base64:RG9j\",\"note\":\"seed\"}}}}\n"
                    )
                })
                .collect::<String>();
            db.load("main", &jsonl, omnigraph::loader::LoadMode::Overwrite)
                .await
                .unwrap();
            db.branch_create("feature").await.unwrap();
            db.mutate(
                "feature",
                BLOB_MUTATIONS,
                "insert_doc",
                &crate::helpers::params(&[
                    ("$title", "branch-doc"),
                    ("$content", "base64:SGVsbG8="),
                    ("$note", "branch insert"),
                ]),
            )
            .await
            .unwrap();
            db.mutate(
                "feature",
                BLOB_MUTATIONS,
                "update_doc_note",
                &crate::helpers::params(&[("$title", "doc-1"), ("$note", "on feature")]),
            )
            .await
            .unwrap();
            db.mutate(
                "main",
                BLOB_MUTATIONS,
                "update_doc_note",
                &crate::helpers::params(&[("$title", "doc-2"), ("$note", "on main")]),
            )
            .await
            .unwrap();

            let probes = MergeWriteProbes::default();
            let outcome =
                with_merge_write_probes(probes.clone(), db.branch_merge("feature", "main"))
                    .await
                    .unwrap();
            assert_eq!(
                outcome.outcome,
                MergeOutcome::Merged,
                "merge_lineage = {mode}"
            );
            assert_eq!(
                probes.completed_full_walk_classification_calls(),
                expected_walks,
                "merge_lineage = {mode}: completed full-walk classifications"
            );
            assert_eq!(
                probes.completed_lineage_classification_calls(),
                expected_lineage,
                "merge_lineage = {mode}: completed lineage classifications"
            );
            assert_eq!(
                probes.ordered_cursor_scan_calls(),
                expected_full_scans,
                "merge_lineage = {mode}: full ordered-cursor scans of the Blob table \
                 (three per pass over base, source and target)"
            );

            assert_eq!(
                crate::helpers::read_managed_blob_bytes(
                    &db,
                    omnigraph::db::ReadTarget::branch("main"),
                    crate::helpers::node_blob_cell("Document", "branch-doc", "content"),
                )
                .await,
                b"Hello",
                "merge_lineage = {mode}: the inserted Blob payload"
            );
            let table = read_table_branch(&db, "main", "node:Document").await;
            let titles = collect_column_strings(&table, "title");
            let notes = collect_column_strings(&table, "note");
            let mut rows: Vec<String> = titles
                .iter()
                .zip(notes.iter())
                .map(|(title, note)| format!("{title}={note}"))
                .collect();
            rows.sort();
            assert!(
                rows.contains(&"doc-1=on feature".to_string()),
                "{mode}: {rows:?}"
            );
            assert!(
                rows.contains(&"doc-2=on main".to_string()),
                "{mode}: {rows:?}"
            );
            assert_eq!(rows.len(), 9, "merge_lineage = {mode}: {rows:?}");
            merged_rows.push((mode, rows));
        }
        for (mode, rows) in &merged_rows[1..] {
            assert_eq!(
                rows, &merged_rows[0].1,
                "merge_lineage = {mode} must merge the same rows as {}",
                merged_rows[0].0
            );
        }
    });
}

/// After a three-way merge, main's pin does not descend from the base pin;
/// merging main back must still take lineage discovery, not the walk (rows:
/// `merge_back_after_three_way_merge.gqt`).
#[test]
fn merge_back_after_three_way_merge_uses_lineage() {
    on_big_stack(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db = with_setting(&local_graph(&dir).await, "merge_lineage", "on");
        db.branch_create("feature").await.unwrap();
        for (branch, name) in [("feature", "mb-carol"), ("main", "mb-dave")] {
            db.mutate(
                branch,
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", name)], &[("$age", 50)]),
            )
            .await
            .unwrap();
        }
        assert_eq!(
            db.branch_merge("feature", "main").await.unwrap().outcome,
            MergeOutcome::Merged
        );
        db.mutate(
            "feature",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "mb-carol")], &[("$age", 51)]),
        )
        .await
        .unwrap();

        let probes = MergeWriteProbes::default();
        let outcome = with_merge_write_probes(probes.clone(), db.branch_merge("main", "feature"))
            .await
            .unwrap();
        assert_eq!(outcome.outcome, MergeOutcome::Merged);
        assert_eq!(probes.completed_full_walk_classification_calls(), 0);
        assert_eq!(probes.completed_lineage_classification_calls(), 1);

        let names = collect_column_strings(
            &read_table_branch(&db, "feature", "node:Person").await,
            "name",
        );
        for name in ["mb-carol", "mb-dave"] {
            assert_eq!(names.iter().filter(|n| *n == name).count(), 1, "{name}");
        }
    });
}

/// CLAIM 2: a merge's `__manifest` reads are flat in history on a graph that is
/// never compacted: its four coherent scans (five for a non-bound target) each
/// read the one live fragment.
#[test]
fn merge_manifest_cost_is_flat_in_history() {
    on_big_stack(|| cost_harness(assert_merge_manifest_cost_is_flat_in_history(false)));
}

/// CLAIM 2 for a named, non-bound target, which adds one coherent authority
/// capture. Its own test: two fixtures cannot share one ambient `__manifest`
/// tracker, so the variants run as separate tests instead of one after another.
#[test]
fn merge_manifest_cost_is_flat_in_history_for_inactive_target() {
    on_big_stack(|| cost_harness(assert_merge_manifest_cost_is_flat_in_history(true)));
}

/// The shared body of the two CLAIM 2 gates: at each depth a branch write, a
/// control single write (logged as the merge/write ratio) and the measured
/// merge; the handle stays bound to main whether or not the target is named.
async fn assert_merge_manifest_cost_is_flat_in_history(inactive_target: bool) {
    let dir = tempfile::tempdir().unwrap();
    let db = local_graph(&dir).await;

    let mut curve: Vec<(u64, IoCounts)> = Vec::new();
    let mut current = 0u64;
    for d in [5u64, DEEP_HISTORY_DEPTH] {
        if d > current {
            commit_many(&db, (d - current) as usize).await;
            current = d;
        }
        let target = if inactive_target {
            let target = format!("target_{d}");
            db.branch_create(&target).await.unwrap();
            target
        } else {
            "main".to_string()
        };
        let br = format!("feat_{d}");
        db.branch_create(&br).await.unwrap();
        db.mutate(
            &br,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", &format!("p_{d}"))], &[("$age", 30)]),
        )
        .await
        .unwrap();
        current += 1;

        let (cres, ctrl) = measure(db.mutate(
            &target,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", &format!("c_{d}"))], &[("$age", 30)]),
        ))
        .await;
        cres.unwrap();
        current += 1;

        let (res, io) = measure(db.branch_merge(&br, &target)).await;
        assert_eq!(res.unwrap().outcome, omnigraph::db::MergeOutcome::Merged);
        let merged = db
            .snapshot_of(omnigraph::db::ReadTarget::branch(&target))
            .await
            .unwrap();
        let people = merged.open_dataset("node:Person").await.unwrap();
        for name in [format!("p_{d}"), format!("c_{d}")] {
            assert_eq!(
                people
                    .count_rows(Some(format!("name = '{name}'")))
                    .await
                    .unwrap(),
                1,
                "{target} must contain both sides after merge"
            );
        }
        current += 1;

        eprintln!(
            "inactive_target={inactive_target} depth~{d}: MERGE manifest_reads={} data_reads={} data_open_count={} \
                         internal_open_count={} manifest_scan_count={}  | single-write \
                         manifest_reads={} internal_open_count={} manifest_scan_count={} \
                         (merge/write ratio = {:.1}x)",
            io.manifest_reads,
            io.data_reads,
            io.data_open_count,
            io.internal_open_count,
            io.manifest_scan_count,
            ctrl.manifest_reads,
            ctrl.internal_open_count,
            ctrl.manifest_scan_count,
            io.manifest_reads as f64 / ctrl.manifest_reads.max(1) as f64,
        );
        curve.push((d, io));
    }

    assert_flat(&curve, |c| c.manifest_reads, 4, "merge __manifest scan");
    let manifest_ceiling = if inactive_target { 5 } else { 4 };
    for (depth, io) in &curve {
        assert!(
            io.internal_open_count <= manifest_ceiling,
            "diverged merge inactive_target={inactive_target} at depth {depth} opened internal tables {} times; expected \
             <= {manifest_ceiling}: a named, non-bound target adds one coherent authority capture and is \
             not opened again to mint lineage or to begin its independently fenced publish",
            io.internal_open_count,
        );
        assert!(
            io.manifest_scan_count <= manifest_ceiling,
            "diverged merge inactive_target={inactive_target} at depth {depth} scanned __manifest {} times; expected \
             <= {manifest_ceiling}: the cached starting publication view must not add a full-history read",
            io.manifest_scan_count,
        );
    }
    assert_flat(
        &curve,
        |c| c.data_open_count,
        1,
        "merge data-table opens (delta-scoped validation, no per-merge catalog scan)",
    );
}

/// Issue #1295: a branch merge stages each delete chunk by the target-side
/// `_rowid` the merge walk already read. Lance turns `_rowid IN (...)` into a
/// take, so the delete reads no data column; `id IN (...)` searched the `id`
/// BTREE and scanned the `id` column of every fragment it did not cover
/// (measured in `lance_surface_guards::delete_chunk_reads_by_filter_form_issue_1295`).
/// The merge's Delete transaction records the filter it ran. Both
/// classifiers (the full walk and lineage) and `verify`, which compares their
/// `(id, _rowid)` pairs, are covered.
///
/// All 64 rows start in one fragment. The source and the target each update
/// rows next to the ones the source deletes, so the merge's update link
/// rewrites rows of the fragment its delete link then takes from. The delete
/// is correct only if each `_rowid` the target-side read returned still names
/// the same live row after that rewrite (stable row ids).
#[test]
fn merge_delete_selects_rows_by_rowid_issue_1295() {
    on_big_stack(|| async {
        for lineage in ["off", "on", "verify"] {
            let dir = tempfile::tempdir().unwrap();
            let db = with_setting(&local_graph(&dir).await, "merge_lineage", lineage);
            let rows = (0..64)
                .map(|i| {
                    format!("{{\"type\":\"Person\",\"data\":{{\"name\":\"dv-{i}\",\"age\":20}}}}\n")
                })
                .collect::<String>();
            db.load("main", &rows, omnigraph::loader::LoadMode::Append)
                .await
                .unwrap();
            db.branch_create("feature").await.unwrap();
            for name in ["dv-0", "dv-63"] {
                db.mutate(
                    "feature",
                    MUTATION_QUERIES,
                    "remove_person",
                    &mixed_params(&[("$name", name)], &[]),
                )
                .await
                .unwrap();
            }
            for name in ["dv-1", "dv-62"] {
                db.mutate(
                    "feature",
                    MUTATION_QUERIES,
                    "set_age",
                    &mixed_params(&[("$name", name)], &[("$age", 21)]),
                )
                .await
                .unwrap();
            }
            // The target also changes Person, so the merge replays the
            // source's deletes onto it; an unchanged target table takes the
            // source's table version by pointer and replays nothing.
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "dv-2")], &[("$age", 22)]),
            )
            .await
            .unwrap();
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "target-only")], &[("$age", 42)]),
            )
            .await
            .unwrap();
            let before =
                crate::helpers::open_pinned_dataset_for_test(db.db(), "main", "node:Person")
                    .await
                    .count_rows(None)
                    .await
                    .unwrap();

            let probes = MergeWriteProbes::default();
            let result =
                with_merge_write_probes(probes.clone(), db.branch_merge("feature", "main"))
                    .await
                    .unwrap();
            assert_eq!(result.outcome, MergeOutcome::Merged);
            let (walks, lineages) = (
                probes.completed_full_walk_classification_calls(),
                probes.completed_lineage_classification_calls(),
            );
            assert_eq!(
                (walks, lineages),
                match lineage {
                    "on" => (0, 1),
                    "verify" => (1, 1),
                    _ => (1, 0),
                },
                "merge_lineage = {lineage}"
            );

            let person =
                crate::helpers::open_pinned_dataset_for_test(db.db(), "main", "node:Person").await;
            let transaction = person.read_transaction().await.unwrap().unwrap();
            let lance::dataset::transaction::Operation::Delete { predicate, .. } =
                &transaction.operation
            else {
                panic!(
                    "merge_lineage = {lineage}: the merge's last Person transaction is not its \
                     delete: {:?}",
                    transaction.operation
                );
            };
            assert!(
                predicate.starts_with("_rowid IN (") && !predicate.contains("dv-"),
                "merge_lineage = {lineage}: the merge delete must take its rows by `_rowid`, \
                 not search the `id` column; Lance recorded the filter `{predicate}`"
            );
            assert_eq!(person.count_rows(None).await.unwrap(), before - 2);
            for (filter, expected) in [
                ("name = 'dv-0'", 0),
                ("name = 'dv-63'", 0),
                ("name = 'dv-1' AND age = 21", 1),
                ("name = 'dv-62' AND age = 21", 1),
                ("name = 'dv-2' AND age = 22", 1),
                ("name = 'dv-3' AND age = 20", 1),
                ("name = 'target-only' AND age = 42", 1),
                ("name IN ('dv-1', 'dv-2', 'dv-62')", 3),
            ] {
                assert_eq!(
                    person.count_rows(Some(filter.to_string())).await.unwrap(),
                    expected,
                    "merge_lineage = {lineage}: rows where {filter}"
                );
            }
        }
    });
}

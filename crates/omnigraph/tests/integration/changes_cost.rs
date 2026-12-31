//! Cost-budget tests for per-commit change pages, on the shared
//! `helpers::cost` harness.
//!
//! A per-commit page has two derivation paths. When the commit's effect on a
//! table is a proven row-set-preserving shape (ADR 0030), it is derived in
//! from the adjacent transaction's touched fragments: new child fragments and
//! only the parent fragments that transaction updated or removed are streamed
//! in id order. No secondary index is required, so absent and stale-index states
//! have the same bounded shape. When the effect is unproven (delete, overwrite,
//! …), it falls back to the exact ordered merge of both pinned versions —
//! O(dataset extent), pinned honestly as a GROWING tripwire. The terms
//! asserted here:
//!
//!  * dataset opens per page — at most parent + child of each changed
//!    interval; an untouched table contributes zero opens;
//!  * transaction operations inspected after pin verification — exactly one
//!    for an adjacent interval and zero for a wider interval;
//!  * pruned-path data reads — flat in dataset extent without index coverage;
//!  * fragment-metadata steps — logarithmic lookup plus touched fragments, not
//!    a walk of the complete parent/child manifests;
//!  * fallback-path data reads — growing in dataset extent (exact merge);
//!  * max-changes=1 candidate work — one emitted row plus one sentinel, with
//!    scanner targets derived from the current row/byte page budget;
//!  * Blob payload work — proportional to emitted changes, never to the
//!    number of unchanged Blob rows scanned (descriptor identity short-circuit).

use crate::helpers;

use crate::helpers::cost::{IoCounts, assert_flat, assert_grows, cost_harness, measure};
use omnigraph::IndexCoverage;
use omnigraph::changes::ChangeFeedScope;
use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::loader::LoadMode;
use omnigraph_compiler::ir::ParamMap;

/// A commit's adjacent interval is proved by the transaction its child
/// manifest records, whatever Lance named that transaction's file: the page
/// uses that same record to plan the interval.
#[tokio::test]
async fn changes_page_proves_adjacency_by_the_recorded_transaction_not_its_file_name() {
    use omnigraph_core::staging::transaction_fixture::{Edit, edit};

    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::session(
            Omnigraph::init(
                uri,
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap(),
        );
        db.load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"a","age":1}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
        let updated = db
            .load_with_receipt(
                "main",
                r#"{"type":"Person","data":{"name":"a","age":2}}"#,
                LoadMode::Replace,
            )
            .await
            .unwrap();
        let table = helpers::open_pinned_dataset_for_test(&db, "main", "node:Person").await;
        drop(db);
        edit(&table, Edit::FileName).await;

        let db = helpers::session(Omnigraph::open(uri).await.unwrap());
        let (page, io) = measure(db.commit_changes_page(
            &updated.commit.graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            Some(10),
            None,
        ))
        .await;
        let page = page.unwrap();
        assert_eq!(
            page.block.changes.len(),
            1,
            "the commit is a one-row update"
        );
        assert_eq!(
            io.candidate_transaction_reads, 1,
            "the child's recorded transaction proves the adjacent interval"
        );
    })
    .await;
}

/// One page over a Δ=1 update commit: opens stay bounded by the changed
/// interval AND the data-read term stays flat in the changed table's physical
/// extent, because the proven interval is derived from only its new child
/// fragments and transaction-touched parent fragments. Run the same curve with
/// the `id` index absent and stale: neither state may affect the plan. Both
/// extent sweep points publish the same number of graph commits — the smaller
/// point pads history with commits on the untouched dataset — so the known
/// `__manifest` fold term stays comparable; every point keeps at least one
/// padding commit, so the stale arm's index build covers the same table set
/// at both points and its `__manifest` footprint compares like with like.
#[tokio::test]
async fn changes_page_opens_and_data_reads_are_bounded_by_delta() {
    const SEED_COMMITS: u64 = 9;
    const ROWS_PER_COMMIT: u64 = 64;
    cost_harness(async {
        for stale_index in [false, true] {
            let mut curve: Vec<(u64, IoCounts)> = Vec::new();
            for person_commits in [2u64, 8] {
                let dir = tempfile::tempdir().unwrap();
                let db = Omnigraph::init(
                    dir.path().to_str().unwrap(),
                    r#"
node Person {
    name: String @key
    age: I32?
}
node Company {
    slug: String @key
}
"#,
                )
                .await
                .unwrap();
                let db = helpers::session(db);
                for commit in 0..SEED_COMMITS {
                    let batch = if commit < person_commits {
                        (0..ROWS_PER_COMMIT)
                            .map(|row| {
                                let name = commit * ROWS_PER_COMMIT + row;
                                format!(
                                    r#"{{"type":"Person","data":{{"name":"p{name:05}","age":1}}}}"#
                                )
                            })
                            .collect::<Vec<_>>()
                            .join("\n")
                    } else {
                        format!(r#"{{"type":"Company","data":{{"slug":"filler-{commit}"}}}}"#)
                    };
                    db.load_with_receipt("main", &batch, LoadMode::Replace)
                        .await
                        .unwrap();
                }
                if stale_index {
                    // Build full coverage, then append a new parent fragment.
                    // The measured update therefore runs with a normal partial
                    // / stale index state. The false arm never builds an index.
                    db.ensure_indices_as(None).await.unwrap();
                    db.load_with_receipt(
                        "main",
                        r#"{"type":"Person","data":{"name":"stale-index-tail","age":1}}"#,
                        LoadMode::Replace,
                    )
                    .await
                    .unwrap();
                }
                let parent = db
                    .snapshot_of(ReadTarget::branch("main"))
                    .await
                    .unwrap()
                    .open_dataset("node:Person")
                    .await
                    .unwrap();
                assert_eq!(
                    parent.has_btree_index("__id").await.unwrap(),
                    stale_index,
                    "the two cost cells must distinguish absent from physically present index"
                );
                assert!(
                    matches!(
                        parent.index_coverage("__id").await.unwrap(),
                        IndexCoverage::Degraded { .. }
                    ),
                    "both absent and stale/partial coverage must be normal degraded states"
                );
                let updated = db
                    .load_with_receipt(
                        "main",
                        r#"{"type":"Person","data":{"name":"p00000","age":2}}"#,
                        LoadMode::Replace,
                    )
                    .await
                    .unwrap();

                let (page, io) = measure(db.commit_changes_page(
                    &updated.commit.graph_commit_id,
                    &ChangeFeedScope::default(),
                    None,
                    Some(10),
                    None,
                ))
                .await;
                let page = page.unwrap();
                assert_eq!(
                    page.block.changes.len(),
                    1,
                    "the measured commit is a one-row update"
                );
                assert_eq!(
                    io.candidate_transaction_reads, 1,
                    "an adjacent candidate interval reads exactly its child's transaction"
                );
                assert!(
                    io.candidate_fragment_metadata_steps <= 32,
                    "candidate planning must binary-search manifests rather than walk them: {io:?}"
                );
                eprintln!(
                    "PAGE stale_index={stale_index} person_commits={person_commits}: \
                     data_open_count={} data_reads={} candidate_fragment_steps={}",
                    io.data_open_count, io.data_reads, io.candidate_fragment_metadata_steps,
                );
                curve.push((person_commits, io));
            }
            for (person_commits, io) in &curve {
                assert!(
                    io.data_open_count <= 2,
                    "one changed interval opens at most its parent and child pinned \
                     datasets; untouched datasets contribute zero \
                     (stale_index={stale_index}, person_commits={person_commits}): {io:?}"
                );
            }
            assert_flat(&curve, |io| io.data_open_count, 0, "changed-interval opens");
            assert_flat(&curve, |io| io.manifest_reads, 0, "manifest reads per page");
            assert_flat(
                &curve,
                |io| io.data_reads,
                3,
                "candidate-pruned page data reads (touched fragments, not dataset extent)",
            );
            // Two binary searches may grow logarithmically as fragments grow;
            // a full-manifest walk would exceed this tight delta immediately.
            assert_flat(
                &curve,
                |io| io.candidate_fragment_metadata_steps,
                8,
                "candidate fragment metadata work (logarithmic + touched fragments)",
            );
        }
    })
    .await;
}

/// A large all-changing delta with `max_changes=1` must not prepare the former
/// 8,192-row parent-probe chunk. The emitter reads one row for the response and
/// one look-ahead row to prove truncation; its Lance row/byte batch targets are
/// derived from this page's remaining budget. Blob descriptions make the byte
/// target meaningful without paying payload I/O for un-emitted rows.
#[tokio::test]
async fn changes_page_size_one_bounds_large_candidate_delta() {
    const DELTA_ROWS: usize = 4_096;
    const PAGE_BYTES: u64 = 4 * 1_024;

    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = Omnigraph::init(
            dir.path().to_str().unwrap(),
            r#"
node Document {
    slug: String @key
    payload: Blob?
}
"#,
        )
        .await
        .unwrap();
        let db = helpers::session(db);
        // A table's first write also declares the `slug` full-text index in a
        // chained commit, which the candidate path does not step through (the
        // exact path serves that window); measure ordinary later writes.
        db.load(
            "main",
            r#"{"type":"Document","data":{"slug":"seed"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
        let batch = (0..DELTA_ROWS)
            .map(|row| {
                format!(
                    r#"{{"type":"Document","data":{{"slug":"document-{row:012}","payload":"base64:QQ=="}}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let inserted = db
            .load_with_receipt("main", &batch, LoadMode::Replace)
            .await
            .unwrap();

        let deleted = db.mutate_with_receipt(
            "main",
            "query del() { delete Document where slug != \"\" }",
            "del",
            &ParamMap::new(),
        ).await.unwrap().commit.unwrap();
        let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let table = snapshot.dataset("node:Document").unwrap();
        let spill_dir = dir.path().join(&table.dataset_path).join("_omnigraph/deleted_ids");
        let spills: Vec<_> = std::fs::read_dir(spill_dir).unwrap().map(|entry| entry.unwrap()).collect();
        assert_eq!(spills.len(), 1, "the measured delete must use a spilled ID record");
        assert!(spills[0].metadata().unwrap().len() > 64 * 1024);

        for (commit_id, op) in [
            (inserted.commit.graph_commit_id, omnigraph::changes::ChangeOpKind::Insert),
            (deleted.graph_commit_id, omnigraph::changes::ChangeOpKind::Delete),
        ] {
            let (page, io) = measure(db.commit_changes_page(
                &commit_id,
                &ChangeFeedScope::default(),
                None,
                Some(1),
                Some(PAGE_BYTES),
            ))
            .await;
            let first = page.unwrap();
            assert_eq!(first.block.changes.len(), 1);
            let token = first
                .next_page_token
                .expect("the large delta must continue");
            let (second, second_io) = measure(db.commit_changes_page(
                &commit_id,
                &ChangeFeedScope::default(),
                Some(&token),
                Some(1),
                Some(PAGE_BYTES),
            ))
            .await;
            let second = second.unwrap();
            assert_eq!(second.block.changes.len(), 1);
            assert_ne!(first.block.changes[0].id, second.block.changes[0].id);

            for io in [io, second_io] {
                assert_eq!(io.candidate_transaction_reads, 1);
                assert_eq!(
                    io.candidate_rows_examined, 2,
                    "one emitted candidate plus one continuation sentinel; no 8,192-row queue"
                );
                assert_eq!(
                    io.candidate_scan_target_rows_peak, 2,
                    "candidate scanner row target follows max_changes + one sentinel"
                );
                assert_eq!(
                    io.candidate_scan_target_bytes_peak, PAGE_BYTES,
                    "candidate scanner byte target follows the current page budget"
                );
                assert_eq!(
                    io.change_images_materialized, 1,
                    "the continuation sentinel must not materialize JSON or Blob payloads"
                );
            }
            assert_eq!(first.block.changes[0].op, op);
            assert_eq!(second.block.changes[0].op, op);
        }
    })
    .await;
}

/// On the adjacent path, only the candidate ids can contribute payload
/// rows, at most one child and one matching parent per id in a page walk.
/// Dense matches must still batch.
#[tokio::test]
async fn changes_page_parent_hydration_is_flat_in_touched_fragment_extent() {
    use omnigraph::changes::ChangeOpKind;
    use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};

    cost_harness(async {
        let sparse = &[None, Some(1), Some(2)][..];
        let batched = &[None][..];
        let mut cases = Vec::new();
        for extent in [512u64, 8_192] {
            cases.extend([
                ("first then gap", extent, vec![0, 128], sparse, None),
                ("insert between updates", extent, vec![0, 64, 128], sparse, Some(64)),
                (
                    "spread",
                    extent,
                    vec![extent / 4, extent / 2, extent * 3 / 4],
                    sparse,
                    None,
                ),
                (
                    "alternating",
                    extent,
                    (0..256).step_by(2).collect(),
                    batched,
                    None,
                ),
                (
                    "run then gap",
                    extent,
                    (0..128).chain([extent - 8]).collect(),
                    batched,
                    None,
                ),
                ("contiguous", extent, (0..256).collect(), batched, None),
            ]);
        }
        let dense: Vec<_> = (0..4_096).step_by(4).collect();
        let dense_pages = [None, Some(dense.len())];
        cases.push(("dense", 4_096, dense, &dense_pages, None));
        for (name, extent, touched, page_sizes, inserted) in cases {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            let person = |index: u64, age: u64| {
                format!(r#"{{"type":"Person","data":{{"name":"p{index:06}","age":{age}}}}}"#)
            };
            let rows: Vec<String> = (0..extent)
                .filter(|&index| Some(index) != inserted)
                .map(|index| person(index, 0))
                .collect();
            db.load_with_receipt("main", &rows.join("\n"), LoadMode::Replace)
                .await
                .unwrap();
            let updates: Vec<String> = touched.iter().map(|&index| person(index, 1)).collect();
            let updated = db
                .load_with_receipt("main", &updates.join("\n"), LoadMode::Replace)
                .await
                .unwrap();
            let expected: Vec<String> =
                touched.iter().map(|index| format!("p{index:06}")).collect();

            for &page_size in page_sizes {
                let case = format!("{name}, extent {extent}, page size {page_size:?}");
                let probes = MergeWriteProbes::default();
                let mut token = None;
                let mut ids = Vec::new();
                loop {
                    let before = probes.ordered_cursor_hydration_rows();
                    let (page, io) = measure(with_merge_write_probes(
                        probes.clone(),
                        db.commit_changes_page(
                            &updated.commit.graph_commit_id,
                            &ChangeFeedScope::default(),
                            token.as_deref(),
                            page_size,
                            None,
                        ),
                    ))
                    .await;
                    let page = page.unwrap();
                    assert_eq!(
                        io.candidate_transaction_reads, 1,
                        "the update's page takes the adjacent candidate path"
                    );
                    assert_eq!(
                        io.candidate_rows_examined,
                        page.block.changes.len() as u64 + u64::from(page.next_page_token.is_some()),
                        "{case}: examined the page and its continuation sentinel"
                    );
                    // A final chunk can prefetch candidates beyond the sentinel.
                    // On a complete page the two bounds coincide.
                    let hydrated = probes.ordered_cursor_hydration_rows() - before;
                    let remaining = (expected.len() - ids.len()) as u64;
                    // Each candidate has a child image. Only updates have a parent.
                    let images = |count: u64| {
                        let candidates = &touched[ids.len()..][..count as usize];
                        count + candidates.iter().filter(|&&id| Some(id) != inserted).count() as u64
                    };
                    assert!(
                        (images(io.candidate_rows_examined)..=images(remaining)).contains(&hydrated),
                        "{case}: hydrated {hydrated} rows for {} examined of {remaining} candidates",
                        io.candidate_rows_examined
                    );
                    for change in &page.block.changes {
                        if Some(touched[ids.len()]) == inserted {
                            assert_eq!(change.op, ChangeOpKind::Insert);
                            assert!(change.before.is_none());
                        } else {
                            assert_eq!(change.op, ChangeOpKind::Update, "{}", change.id);
                            assert_eq!(
                                change.before.as_ref().unwrap().properties["age"],
                                serde_json::json!(0)
                            );
                        }
                        assert_eq!(
                            change.after.as_ref().unwrap().properties["age"],
                            serde_json::json!(1)
                        );
                        ids.push(change.id.clone());
                    }
                    match page.next_page_token {
                        Some(next) => token = Some(next),
                        None => break,
                    }
                }
                assert_eq!(ids, expected, "{case}");
                if page_size.is_none() {
                    assert!(
                        probes.ordered_cursor_hydration_calls() <= 64,
                        "{case}: expected batched hydration, got {} scans",
                        probes.ordered_cursor_hydration_calls()
                    );
                }
            }
        }
    })
    .await;
}

/// A delete's commit path proves it from the recorded ids, so its page data
/// reads stay flat as the table grows.
#[tokio::test]
async fn changes_page_unproven_op_scan_term_grows_with_table_extent() {
    const SEED_COMMITS: u64 = 8;
    const ROWS_PER_COMMIT: u64 = 64;
    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        for person_commits in [2u64, 8] {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\nnode Company {\n    slug: String @key\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            for commit in 0..SEED_COMMITS {
                let batch = if commit < person_commits {
                    (0..ROWS_PER_COMMIT)
                        .map(|row| {
                            let name = commit * ROWS_PER_COMMIT + row;
                            format!(r#"{{"type":"Person","data":{{"name":"p{name:05}","age":1}}}}"#)
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                } else {
                    format!(r#"{{"type":"Company","data":{{"slug":"filler-{commit}"}}}}"#)
                };
                db.load_with_receipt("main", &batch, LoadMode::Replace)
                    .await
                    .unwrap();
            }
            // A delete is an unproven (row-removing) operation, so the enumerator
            // falls back to the exact ordered merge of both pinned versions.
            let deleted = db
                .mutate_with_receipt(
                    "main",
                    "query del() { delete Person where name = \"p00000\" }",
                    "del",
                    &ParamMap::new(),
                )
                .await
                .unwrap();
            let commit_id = deleted
                .commit
                .expect("a row-removing delete publishes one commit")
                .graph_commit_id;

            let (page, io) = measure(db.commit_changes_page(
                &commit_id,
                &ChangeFeedScope::default(),
                None,
                Some(10),
                None,
            ))
            .await;
            let page = page.unwrap();
            assert_eq!(page.block.changes.len(), 1, "the measured commit is one delete");
            let change = &page.block.changes[0];
            assert_eq!(change.op, omnigraph::changes::ChangeOpKind::Delete);
            assert!(
                change.before.is_some() && change.after.is_none(),
                "a delete carries only its before-image: {change:?}"
            );
            curve.push((person_commits, io));
        }
        for (_, io) in &curve {
            assert_eq!(
                io.candidate_transaction_reads, 1,
                "the recorded delete reads exactly its own transaction"
            );
        }
        assert_flat(
            &curve,
            |io| io.data_reads,
            3,
            "recorded-delete page data reads (touched parent fragments, not dataset extent)",
        );
    })
    .await;
}

const REVISED_DOCUMENT: &str =
    r#"{"type":"Document","data":{"title":"d000","note":"revised","payload":"base64:QQ=="}}"#;

async fn blob_documents(uri: &str, blob_rows: u64) -> omnigraph::Session {
    let db = Omnigraph::init(
        uri,
        r#"
node Document {
    title: String @key
    note: String?
    payload: Blob?
}
"#,
    )
    .await
    .unwrap();
    let db = helpers::session(db);
    let batch: Vec<String> = (0..blob_rows)
        .map(|i| {
            format!(
                r#"{{"type":"Document","data":{{"title":"d{i:03}","note":"one","payload":"base64:QQ=="}}}}"#
            )
        })
        .collect();
    db.load_with_receipt("main", &batch.join("\n"), LoadMode::Replace)
        .await
        .unwrap();
    db
}

/// Blob laziness: a Δ=1 scalar-only update on a Blob-bearing table pays
/// payload I/O only for the one emitted image. Unchanged sibling rows compare
/// by descriptor identity and are never dereferenced, so total data reads stay
/// flat as the number of unchanged Blob rows grows. Eager per-row payload
/// materialization (the pre-lazy shape) grows this curve by roughly two
/// payload reads per extra row and trips the flat assertion.
#[tokio::test]
async fn changes_page_blob_payload_work_tracks_emitted_changes_not_scanned_rows() {
    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        for blob_rows in [8u64, 32] {
            let dir = tempfile::tempdir().unwrap();
            let db = blob_documents(dir.path().to_str().unwrap(), blob_rows).await;
            let updated = db
                .load_with_receipt("main", REVISED_DOCUMENT, LoadMode::Replace)
                .await
                .unwrap();

            let (page, io) = measure(db.commit_changes_page(
                &updated.commit.graph_commit_id,
                &ChangeFeedScope::default(),
                None,
                Some(10),
                None,
            ))
            .await;
            let page = page.unwrap();
            assert_eq!(
                page.block.changes.len(),
                1,
                "only the scalar-updated row is a logical change"
            );
            eprintln!(
                "BLOB PAGE rows={blob_rows}: data_open_count={} data_reads={} manifest_reads={}",
                io.data_open_count, io.data_reads, io.manifest_reads,
            );
            curve.push((blob_rows, io));
        }
        assert_flat(
            &curve,
            |io| io.data_reads,
            3,
            "blob page data reads vs unchanged blob-row count",
        );
    })
    .await;
}

/// Contract E7. The cache eliminates data reads only after the pin is
/// verified. A child changing one document reads exactly its two images.
#[tokio::test]
async fn fingerprint_reuses_the_pin_and_reads_only_changed_blob_cells() {
    use omnigraph::db::FingerprintMode::{Full, Reuse};
    use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};

    cost_harness(async {
        for blob_rows in [8u64, 32] {
            let dir = tempfile::tempdir().unwrap();
            let db = blob_documents(dir.path().to_str().unwrap(), blob_rows).await;
            let read = async |target: ReadTarget, mode| {
                let probes = MergeWriteProbes::default();
                let (result, io) = measure(with_merge_write_probes(
                    probes.clone(),
                    db.fingerprint_for_bench(target, mode),
                ))
                .await;
                let (report, stats) = result.unwrap();
                assert_eq!((io.data_writes, io.manifest_writes), (0, 0));
                (report, stats, io, probes.blob_payload_read_calls())
            };

            let (base, cold, _, cells) = read(ReadTarget::branch("main"), Reuse).await;
            assert!(cold.payload_bytes > 0);
            assert_eq!(cells, blob_rows);
            let (repeated, warm, io, cells) = read(ReadTarget::branch("main"), Reuse).await;
            assert_eq!(base, repeated);
            assert_eq!(warm.reused_types, 1);
            assert_eq!((io.data_scan_reads, warm.payload_bytes, cells), (0, 0, 0));

            db.branch_create("fork").await.unwrap();
            db.load("fork", REVISED_DOCUMENT, LoadMode::Replace)
                .await
                .unwrap();
            let (changed, delta, io, cells) = read(ReadTarget::branch("fork"), Reuse).await;
            assert_ne!(base.graph_digest, changed.graph_digest);
            assert_eq!((delta.incremental_types, delta.fallbacks), (1, 0));
            assert!(io.candidate_fragment_metadata_steps > 0);
            assert_eq!(cells, 2, "one before-image and one after-image");
            let (reference, _, _, cells) = read(ReadTarget::branch("fork"), Full).await;
            assert_eq!(cells, blob_rows);
            assert_eq!(changed, reference);

            // An older cached base must not trigger a history walk on an exact hit.
            let (_, repeat, _, cells) = read(ReadTarget::branch("fork"), Reuse).await;
            assert_eq!(
                (repeat.reused_types, repeat.lineage_checks, cells),
                (1, 0, 0)
            );

            // A main-bound reader gets the fork's buffered ancestry and the
            // selected generation even after a newer commit lands on the fork.
            let revise = |note: &str| REVISED_DOCUMENT.replace("revised", note);
            db.load("fork", &revise("second"), LoadMode::Replace)
                .await
                .unwrap();
            let pinned = ReadTarget::snapshot(db.resolve_snapshot("fork").await.unwrap());
            db.load("fork", &revise("third"), LoadMode::Replace)
                .await
                .unwrap();
            let reader = Omnigraph::open(db.uri()).await.unwrap();
            reader
                .fingerprint(ReadTarget::snapshot(
                    db.resolve_snapshot("main").await.unwrap(),
                ))
                .await
                .unwrap();
            let (expected, _, _, _) = read(pinned.clone(), Full).await;
            for attempt in 0..2 {
                let probes = MergeWriteProbes::default();
                let (actual, stats) = with_merge_write_probes(
                    probes.clone(),
                    reader.fingerprint_for_bench(pinned.clone(), Reuse),
                )
                .await
                .unwrap();
                assert_eq!(actual, expected);
                if attempt == 0 {
                    assert_eq!((stats.incremental_types, stats.fallbacks), (1, 0));
                    assert_eq!(probes.blob_payload_read_calls(), 2);
                } else {
                    assert_eq!(
                        (
                            stats.reused_types,
                            stats.lineage_checks,
                            stats.payload_bytes
                        ),
                        (1, 0, 0)
                    );
                }
            }
        }
    })
    .await;
}

/// The fingerprint commits to each byte-range component without asking
/// the object store whether this forbidden object exists.
#[cfg(feature = "failpoints")]
#[tokio::test]
async fn fingerprint_never_probes_or_reads_external_blob_payloads() {
    use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = Omnigraph::init(uri, "node Document { title: String @key content: Blob? }")
        .await
        .unwrap();
    helpers::seed_ranged_external_blob_row(&db, uri).await;
    db.ensure_indices_as(None).await.unwrap();
    let probes = MergeWriteProbes::default();
    let read =
        || with_merge_write_probes(probes.clone(), helpers::checked_fingerprint(&db, "main"));
    let initial = read().await;
    helpers::replace_ranged_external_blob_range(&db, uri, 5, 8).await;
    db.ensure_indices_as(None).await.unwrap();
    let shifted = read().await;
    helpers::replace_ranged_external_blob_range(&db, uri, 5, 9).await;
    db.ensure_indices_as(None).await.unwrap();
    let longer = read().await;
    assert_ne!(initial.graph_digest, shifted.graph_digest);
    assert_ne!(shifted.graph_digest, longer.graph_digest);
    assert_eq!(probes.external_blob_probe_calls(), 0);
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    assert_eq!(probes.blob_payload_read_calls(), 0);
    assert_eq!(probes.blob_managed_batch_read_calls(), 0);
}

/// One more insertion than the native row-identity candidate limit must
/// trigger one target scan, with no candidate or base payloads first.
#[tokio::test]
async fn fingerprint_falls_back_once_above_the_candidate_limit() {
    use omnigraph::db::FingerprintMode::{Full, Reuse};
    use std::fmt::Write as _;

    const ROWS: u64 = 65_537;
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Person { name: String @key }",
        )
        .await
        .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"seed"}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    db.fingerprint(ReadTarget::branch("main")).await.unwrap();

    let mut input = String::new();
    for i in 0..ROWS {
        writeln!(input, r#"{{"type":"Person","data":{{"name":"p{i}"}}}}"#).unwrap();
    }
    db.load_jsonl(&input, LoadMode::Overwrite).await.unwrap();
    let (result, io) = measure(db.fingerprint_for_bench(ReadTarget::branch("main"), Reuse)).await;
    let (changed, stats) = result.unwrap();
    assert!(io.candidate_fragment_metadata_steps > 0);
    assert_eq!((stats.incremental_types, stats.fallbacks), (0, 1));
    let (reference, full) = db
        .fingerprint_for_bench(ReadTarget::branch("main"), Full)
        .await
        .unwrap();
    assert_eq!(reference.types[0].row_count, ROWS);
    assert_eq!(changed, reference);
    assert!(full.payload_bytes > 0);
    assert_eq!(stats.payload_bytes, full.payload_bytes);
}

/// A caught-up poll examines zero commits: it captures the cut, proves the
/// cursor current, and touches NO data tables — so data work is flat (zero
/// opens) regardless of dataset extent. The manifest capture term is printed as
/// a recorded diagnostic; it is the known `__manifest` fold cost, not claimed
/// flat here.
#[tokio::test]
async fn change_feed_caught_up_poll_is_data_flat() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        for rows in [64u64, 256] {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            let batch: Vec<String> = (0..rows)
                .map(|i| format!(r#"{{"type":"Person","data":{{"name":"p{i:05}","age":1}}}}"#))
                .collect();
            db.load_with_receipt("main", &batch.join("\n"), LoadMode::Replace)
                .await
                .unwrap();
            let now = db
                .poll_change_feed(omnigraph::changes::ChangeFeedRequest {
                    branch: None,
                    position: ChangeFeedPosition::Start(ChangeFeedStart::Now),
                    scope: ChangeFeedScope::default(),
                    max_changes: None,
                    max_bytes: None,
                    max_commits: None,
                })
                .await
                .unwrap();
            let cursor = match now.continuation {
                omnigraph::changes::ChangeFeedContinuation::AtBlockBoundary { cursor, .. } => {
                    cursor
                }
                other => panic!("expected boundary, got {other:?}"),
            };

            let (page, io) = measure(db.poll_change_feed(omnigraph::changes::ChangeFeedRequest {
                branch: None,
                position: ChangeFeedPosition::Cursor(cursor),
                scope: ChangeFeedScope::default(),
                max_changes: None,
                max_bytes: None,
                max_commits: None,
            }))
            .await;
            let page = page.unwrap();
            assert!(page.blocks.is_empty(), "the poll is caught up");
            eprintln!(
                "CAUGHT-UP rows={rows}: data_open_count={} data_reads={} manifest_reads={}",
                io.data_open_count, io.data_reads, io.manifest_reads,
            );
            curve.push((rows, io));
        }
        assert_flat(
            &curve,
            |io| io.data_open_count,
            0,
            "caught-up poll opens no data tables",
        );
        assert_flat(&curve, |io| io.data_reads, 0, "caught-up poll data reads");
    })
    .await;
}

/// A caught-up poll of the branch the handle is bound to must reuse the warm
/// coordinator: no cold manifest open, no lineage re-fold. Swept over
/// COMMIT-HISTORY DEPTH (not rows), its `__manifest` reads must stay flat —
/// otherwise every poll pays an O(total history) fold, and a long-lived feed
/// consumer gets more expensive forever. The prior caught-up test swept rows and
/// deliberately left the manifest term un-asserted; this pins the term the warm
/// path exists to bound.
#[tokio::test]
async fn change_feed_caught_up_poll_manifest_reads_are_flat_in_history() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        for depth in [5u64, 40] {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            // Build commit-history depth: one commit per load.
            for i in 0..depth {
                db.load_with_receipt(
                    "main",
                    &format!(r#"{{"type":"Person","data":{{"name":"p{i:05}","age":1}}}}"#),
                    LoadMode::Replace,
                )
                .await
                .unwrap();
            }
            let now = db
                .poll_change_feed(omnigraph::changes::ChangeFeedRequest {
                    branch: None,
                    position: ChangeFeedPosition::Start(ChangeFeedStart::Now),
                    scope: ChangeFeedScope::default(),
                    max_changes: None,
                    max_bytes: None,
                    max_commits: None,
                })
                .await
                .unwrap();
            let cursor = match now.continuation {
                omnigraph::changes::ChangeFeedContinuation::AtBlockBoundary { cursor, .. } => {
                    cursor
                }
                other => panic!("expected boundary, got {other:?}"),
            };

            let (page, io) = measure(db.poll_change_feed(omnigraph::changes::ChangeFeedRequest {
                branch: None,
                position: ChangeFeedPosition::Cursor(cursor),
                scope: ChangeFeedScope::default(),
                max_changes: None,
                max_bytes: None,
                max_commits: None,
            }))
            .await;
            assert!(page.unwrap().blocks.is_empty(), "the poll is caught up");
            eprintln!(
                "CAUGHT-UP depth={depth}: manifest_reads={} data_open_count={}",
                io.manifest_reads, io.data_open_count,
            );
            curve.push((depth, io));
        }
        assert_flat(
            &curve,
            |io| io.manifest_reads,
            2,
            "caught-up poll manifest reads must not grow with commit history",
        );
    })
    .await;
}

/// Resolving a graph diff's sides reads no `__manifest` per live branch. A
/// side spelled as a branch name cannot be a commit id, so it skips the
/// commit lookup, whose miss path checks out every live branch's
/// `__manifest`. Both sides here are branch names; the sweep adds idle
/// branches, which neither side reads. A continuation resolves its sides
/// again to check the token's commits against them, the branch form through
/// one more merge-base capture, so it costs what its first page costs, and
/// neither grows with idle branches either.
#[tokio::test]
async fn graph_diff_side_resolution_is_flat_in_live_branches() {
    use omnigraph::changes::{GraphDiffRequest, GraphDiffSides};

    cost_harness(async {
        // (idle branches, first page, continuation) per diff form.
        let mut between: Vec<(u64, IoCounts, IoCounts)> = Vec::new();
        let mut branch: Vec<(u64, IoCounts, IoCounts)> = Vec::new();
        for idle in [1u64, 9] {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            db.load_with_receipt(
                "main",
                r#"{"type":"Person","data":{"name":"base","age":1}}"#,
                LoadMode::Replace,
            )
            .await
            .unwrap();
            db.branch_create("feature").await.unwrap();
            db.load_with_receipt(
                "feature",
                concat!(
                    r#"{"type":"Person","data":{"name":"feature","age":2}}"#,
                    "\n",
                    r#"{"type":"Person","data":{"name":"feature-two","age":3}}"#,
                ),
                LoadMode::Replace,
            )
            .await
            .unwrap();
            for i in 0..idle {
                db.branch_create(&format!("idle{i}")).await.unwrap();
            }

            for (sides, curve) in [
                (
                    GraphDiffSides::Between {
                        from: "main".to_string(),
                        to: "feature".to_string(),
                    },
                    &mut between,
                ),
                (
                    GraphDiffSides::Branch {
                        source: "feature".to_string(),
                        target: "main".to_string(),
                    },
                    &mut branch,
                ),
            ] {
                let request = |page_token: Option<String>| GraphDiffRequest {
                    sides: sides.clone(),
                    scope: ChangeFeedScope::default(),
                    page_token,
                    max_changes: Some(1),
                    max_bytes: None,
                };
                let (first, first_io) = measure(db.diff_page(&request(None))).await;
                let first = first.unwrap();
                assert_eq!(first.changes.len(), 1);
                let token = first.next_page_token.expect("two changes, pages of one");
                let (next, next_io) = measure(db.diff_page(&request(Some(token)))).await;
                let next = next.unwrap();
                assert_eq!(next.changes.len(), 1);
                assert_eq!(next.to_commit_id, first.to_commit_id);
                eprintln!(
                    "DIFF {sides:?} idle_branches={idle}: first manifest_reads={} \
                     continuation manifest_reads={}",
                    first_io.manifest_reads, next_io.manifest_reads,
                );
                curve.push((idle, first_io, next_io));
            }
        }
        for (form, curve) in [("two-point", &between), ("branch", &branch)] {
            let first: Vec<(u64, IoCounts)> = curve.iter().map(|(n, f, _)| (*n, *f)).collect();
            let next: Vec<(u64, IoCounts)> = curve.iter().map(|(n, _, c)| (*n, *c)).collect();
            assert_flat(
                &first,
                |io| io.manifest_reads,
                1,
                &format!("a {form} diff must not read a __manifest per live branch"),
            );
            assert_flat(
                &next,
                |io| io.manifest_reads,
                1,
                &format!("a {form} diff continuation must not read a __manifest per live branch"),
            );
            for (idle, first, next) in curve {
                assert!(
                    next.manifest_reads <= first.manifest_reads,
                    "a {form} diff continuation re-resolves the first page's sides and reads no \
                     more: {idle} idle branches, first {} continuation {}",
                    first.manifest_reads,
                    next.manifest_reads,
                );
            }
        }
    })
    .await;
}

/// Lance can split a targeted payload read into additional encoded ranges
/// as the file grows. Check a fixed physical budget over all three sizes
/// and verify the engine still reads the two images of each changed row.
fn assert_targeted_diff_reads(curve: &[(u64, IoCounts)], max_reads: u64) {
    for (rows_per_load, io) in curve {
        assert_eq!(io.change_intervals_row_identity, 1);
        assert_eq!(io.change_intervals_exact_merge, 0);
        assert_eq!(
            io.candidate_transaction_reads, 0,
            "the pin ruled out adjacency"
        );
        assert_eq!(io.change_images_materialized, 20);
        assert_eq!(io.candidate_fragment_metadata_steps, 6);
        assert!(
            io.data_reads <= max_reads,
            "{rows_per_load} rows per fragment: {} reads exceeds the {max_reads} request budget",
            io.data_reads
        );
    }
}

/// A diff across compaction pairs live rows by stable identity and reads
/// only the payloads of ten updated rows.
#[tokio::test]
async fn graph_diff_across_a_compaction_reads_data_flat_in_table_extent() {
    use omnigraph::changes::{GraphDiffRequest, GraphDiffSides};

    const COMMITS: u64 = 4;
    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        for rows_per_load in [64u64, 1024, 4096] {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            let mut from_commit = None;
            for commit in 0..COMMITS {
                let rows: Vec<String> = (0..rows_per_load)
                    .map(|row| {
                        let index = commit * rows_per_load + row;
                        format!(r#"{{"type":"Person","data":{{"name":"p{index:06}","age":0}}}}"#)
                    })
                    .collect();
                let receipt = db
                    .load_with_receipt("main", &rows.join("\n"), LoadMode::Replace)
                    .await
                    .unwrap();
                from_commit = Some(receipt.commit.graph_commit_id.clone());
            }
            let from_commit = from_commit.unwrap();
            let stats = db
                .optimize_as(None, omnigraph::db::OptimizeRequest::default())
                .await
                .unwrap();
            let person = stats
                .datasets
                .iter()
                .find(|stat| stat.type_key == "node:Person")
                .expect("optimize reports the Person table");
            assert!(
                person.fragments_removed >= 2 && person.fragments_added >= 1,
                "the window must cross a rewrite: removed {} added {}",
                person.fragments_removed,
                person.fragments_added,
            );
            let updates: Vec<String> = (0..10u64)
                .map(|index| {
                    format!(r#"{{"type":"Person","data":{{"name":"p{index:06}","age":1}}}}"#)
                })
                .collect();
            db.load_with_receipt("main", &updates.join("\n"), LoadMode::Replace)
                .await
                .unwrap();

            let request = GraphDiffRequest {
                sides: GraphDiffSides::Between {
                    from: from_commit.clone(),
                    to: "main".to_string(),
                },
                scope: ChangeFeedScope::default(),
                page_token: None,
                max_changes: None,
                max_bytes: None,
            };
            let (page, io) = measure(db.diff_page(&request)).await;
            let page = page.unwrap();
            assert_eq!(page.changes.len(), 10, "ten updates across the compaction");
            assert!(page.next_page_token.is_none());
            assert_eq!(
                (
                    io.change_intervals_row_identity,
                    io.change_intervals_exact_merge
                ),
                (1, 0),
                "the one changed type took the row-identity route"
            );
            eprintln!(
                "DIFF across optimize rows_per_load={rows_per_load}: data_reads={} \
                 data_scan_reads={} manifest_reads={} candidate_fragment_metadata_steps={}",
                io.data_reads,
                io.data_scan_reads,
                io.manifest_reads,
                io.candidate_fragment_metadata_steps,
            );
            curve.push((rows_per_load, io));
        }
        assert_targeted_diff_reads(&curve, 33);
    })
    .await;
}

/// A backlog walk reads the records of the commits it examines in one scan of
/// `__history`, so its manifest reads are flat in the backlog, and pays at
/// most two data opens per effectful commit, a term that grows with it.
#[tokio::test]
async fn change_feed_backlog_walk_grows_with_commits_examined() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        for backlog in [3u64, 9] {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            let now = db
                .poll_change_feed(omnigraph::changes::ChangeFeedRequest {
                    branch: None,
                    position: ChangeFeedPosition::Start(ChangeFeedStart::Now),
                    scope: ChangeFeedScope::default(),
                    max_changes: None,
                    max_bytes: None,
                    max_commits: None,
                })
                .await
                .unwrap();
            let cursor = match now.continuation {
                omnigraph::changes::ChangeFeedContinuation::AtBlockBoundary { cursor, .. } => {
                    cursor
                }
                other => panic!("expected boundary, got {other:?}"),
            };
            for row in 0..backlog {
                db.load_with_receipt(
                    "main",
                    &format!(r#"{{"type":"Person","data":{{"name":"b-{row}","age":1}}}}"#),
                    LoadMode::Replace,
                )
                .await
                .unwrap();
            }

            let (page, io) = measure(db.poll_change_feed(omnigraph::changes::ChangeFeedRequest {
                branch: None,
                position: ChangeFeedPosition::Cursor(cursor),
                scope: ChangeFeedScope::default(),
                max_changes: None,
                max_bytes: None,
                max_commits: None,
            }))
            .await;
            let page = page.unwrap();
            assert_eq!(page.blocks.len() as u64, backlog);
            assert!(
                io.data_open_count <= 2 * backlog,
                "at most two pinned opens per effectful commit: {io:?}"
            );
            // The CPU term the IO counters cannot see: commits walked into the
            // poll's forward chain. An unbounded-ceiling poll emits the whole
            // backlog, so it walks exactly the backlog — the bounded-ceiling
            // counterpart (`change_feed_small_ceiling_poll_is_bounded_across_
            // backlog_depths`) pins that a small ceiling does NOT.
            assert_eq!(
                io.feed_commits_visited, backlog,
                "an unbounded-ceiling poll walks exactly the backlog: {io:?}"
            );
            eprintln!(
                "BACKLOG commits={backlog}: data_open_count={} data_reads={} manifest_reads={} feed_commits_visited={}",
                io.data_open_count, io.data_reads, io.manifest_reads, io.feed_commits_visited,
            );
            curve.push((backlog, io));
        }
        assert_flat(
            &curve,
            |io| io.manifest_reads,
            0,
            "one `__history` scan reads the records of every commit a poll examines",
        );
        assert_grows(
            &curve,
            |io| io.feed_commits_visited,
            1,
            "commits walked into the chain grow with the backlog (F4)",
        );
    })
    .await;
}

/// A SMALL-ceiling poll over a growing backlog is bounded by the ceiling, not
/// the backlog: `max_commits = 1` walks at most two commits into its forward
/// chain (the one emitted plus one sentinel proving more remain), performs the
/// manifest/data work of that one commit only, and stops at a boundary with
/// `caught_up: false`. Before the forward-child projection, the poll cloned
/// the ENTIRE unread backlog into a `Vec` (and walked it a second time for
/// on-chain validation) before the ceiling was consulted — this cell pins that
/// term flat so a regression to the backlog-proportional walk fails loudly.
#[tokio::test]
async fn change_feed_small_ceiling_poll_is_bounded_across_backlog_depths() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    cost_harness(async {
        let mut curve: Vec<(u64, IoCounts)> = Vec::new();
        for backlog in [3u64, 9] {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            let now = db
                .poll_change_feed(omnigraph::changes::ChangeFeedRequest {
                    branch: None,
                    position: ChangeFeedPosition::Start(ChangeFeedStart::Now),
                    scope: ChangeFeedScope::default(),
                    max_changes: None,
                    max_bytes: None,
                    max_commits: None,
                })
                .await
                .unwrap();
            let cursor = match now.continuation {
                omnigraph::changes::ChangeFeedContinuation::AtBlockBoundary { cursor, .. } => {
                    cursor
                }
                other => panic!("expected boundary, got {other:?}"),
            };
            for row in 0..backlog {
                db.load_with_receipt(
                    "main",
                    &format!(r#"{{"type":"Person","data":{{"name":"b-{row}","age":1}}}}"#),
                    LoadMode::Replace,
                )
                .await
                .unwrap();
            }

            let (page, io) = measure(db.poll_change_feed(omnigraph::changes::ChangeFeedRequest {
                branch: None,
                position: ChangeFeedPosition::Cursor(cursor),
                scope: ChangeFeedScope::default(),
                max_changes: None,
                max_bytes: None,
                max_commits: Some(1),
            }))
            .await;
            let page = page.unwrap();
            assert_eq!(page.blocks.len(), 1, "the ceiling admits exactly one commit");
            match &page.continuation {
                omnigraph::changes::ChangeFeedContinuation::AtBlockBoundary {
                    caught_up, ..
                } => assert!(!caught_up, "more commits remain behind the ceiling"),
                other => panic!("expected a boundary stop, got {other:?}"),
            }
            assert_eq!(
                io.feed_commits_visited, 2,
                "one emitted commit plus one sentinel, regardless of backlog: {io:?}"
            );
            eprintln!(
                "SMALL-CEILING backlog={backlog}: data_open_count={} manifest_reads={} feed_commits_visited={}",
                io.data_open_count, io.manifest_reads, io.feed_commits_visited,
            );
            curve.push((backlog, io));
        }
        assert_flat(
            &curve,
            |io| io.feed_commits_visited,
            0,
            "small-ceiling chain walk is bounded by the ceiling, not the backlog",
        );
        assert_flat(
            &curve,
            |io| io.manifest_reads,
            0,
            "small-ceiling poll resolves only its one commit's snapshots",
        );
        assert_flat(
            &curve,
            |io| io.data_open_count,
            0,
            "small-ceiling poll opens only its one commit's changed interval",
        );
    })
    .await;
}

/// The issue 969 shape: a two-point diff and a branch review over several
/// commits read data flat in the table's extent for a fixed change set, and
/// the route counter pins that the row-identity rule drew the flat line.
#[tokio::test]
async fn graph_diff_over_several_commits_reads_data_flat_in_table_extent() {
    use omnigraph::changes::{GraphDiffRequest, GraphDiffSides};

    const COMMITS: u64 = 4;
    cost_harness(async {
        let mut two_point: Vec<(u64, IoCounts)> = Vec::new();
        let mut review: Vec<(u64, IoCounts)> = Vec::new();
        for rows_per_load in [64u64, 1024, 4096] {
            let dir = tempfile::tempdir().unwrap();
            let db = Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Person {\n    name: String @key\n    age: I32?\n}\n",
            )
            .await
            .unwrap();
            let db = helpers::session(db);
            let mut from_commit = None;
            for commit in 0..COMMITS {
                let rows: Vec<String> = (0..rows_per_load)
                    .map(|row| {
                        let index = commit * rows_per_load + row;
                        format!(r#"{{"type":"Person","data":{{"name":"p{index:06}","age":0}}}}"#)
                    })
                    .collect();
                let receipt = db
                    .load_with_receipt("main", &rows.join("\n"), LoadMode::Replace)
                    .await
                    .unwrap();
                from_commit = Some(receipt.commit.graph_commit_id.clone());
            }
            let from_commit = from_commit.unwrap();
            db.branch_create("review").await.unwrap();
            for (branch, age, first) in [("main", 1, 0u64), ("review", 2, 10)] {
                for half in 0..2u64 {
                    let updates: Vec<String> = (first + half * 5..first + half * 5 + 5)
                        .map(|index| {
                            format!(
                                r#"{{"type":"Person","data":{{"name":"p{index:06}","age":{age}}}}}"#
                            )
                        })
                        .collect();
                    db.load_with_receipt(branch, &updates.join("\n"), LoadMode::Replace)
                        .await
                        .unwrap();
                }
            }

            let request = GraphDiffRequest {
                sides: GraphDiffSides::Between {
                    from: from_commit.clone(),
                    to: "main".to_string(),
                },
                scope: ChangeFeedScope::default(),
                page_token: None,
                max_changes: None,
                max_bytes: None,
            };
            let (page, io) = measure(db.diff_page(&request)).await;
            let page = page.unwrap();
            assert_eq!(page.changes.len(), 10, "ten updates on main");
            assert!(page.next_page_token.is_none());
            assert_eq!(
                (
                    io.change_intervals_row_identity,
                    io.change_intervals_exact_merge
                ),
                (1, 0),
                "a window of two update commits has no adjacency proof and took the \
                 row-identity route"
            );
            eprintln!(
                "DIFF two-point rows_per_load={rows_per_load}: data_reads={} \
                 manifest_reads={} total_reads={}",
                io.data_reads,
                io.manifest_reads,
                io.total_reads(),
            );
            two_point.push((rows_per_load, io));

            let request = GraphDiffRequest {
                sides: GraphDiffSides::Branch {
                    source: "review".to_string(),
                    target: "main".to_string(),
                },
                scope: ChangeFeedScope::default(),
                page_token: None,
                max_changes: None,
                max_bytes: None,
            };
            let (page, io) = measure(db.diff_page(&request)).await;
            let page = page.unwrap();
            assert_eq!(page.changes.len(), 10, "ten updates on review");
            assert!(page.next_page_token.is_none());
            assert_eq!(
                (
                    io.change_intervals_row_identity,
                    io.change_intervals_exact_merge
                ),
                (1, 0),
                "the branch review took the row-identity route"
            );
            eprintln!(
                "DIFF branch review rows_per_load={rows_per_load}: data_reads={} \
                 manifest_reads={} total_reads={}",
                io.data_reads,
                io.manifest_reads,
                io.total_reads(),
            );
            review.push((rows_per_load, io));
        }
        assert_targeted_diff_reads(&two_point, 46);
        assert_targeted_diff_reads(&review, 41);
    })
    .await;
}

/// A diff of two diverged heads takes the exact merge, as does any window
/// under `change_lineage = off`; the same window under `on` and `verify`
/// takes the row-identity route, with the same answer, until a fast forward
/// puts a merge commit in it.
#[tokio::test]
async fn graph_diff_of_diverged_heads_takes_the_exact_merge() {
    use omnigraph::changes::{ChangeOpKind, GraphDiffRequest, GraphDiffSides};

    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Person {\n    name: String @key\n    age: I32?\n}\n",
        )
        .await
        .unwrap();
        let db = helpers::session(db);
        let rows: Vec<String> = (0..64u64)
            .map(|index| format!(r#"{{"type":"Person","data":{{"name":"p{index:03}","age":0}}}}"#))
            .collect();
        let loaded = db
            .load_with_receipt("main", &rows.join("\n"), LoadMode::Replace)
            .await
            .unwrap();
        db.branch_create("side-a").await.unwrap();
        db.branch_create("side-b").await.unwrap();
        db.load_with_receipt(
            "side-a",
            r#"{"type":"Person","data":{"name":"p003","age":1}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
        let on_a = db
            .load_with_receipt(
                "side-a",
                r#"{"type":"Person","data":{"name":"p001","age":1}}"#,
                LoadMode::Replace,
            )
            .await
            .unwrap();
        let on_b = db
            .load_with_receipt(
                "side-b",
                r#"{"type":"Person","data":{"name":"p002","age":2}}"#,
                LoadMode::Replace,
            )
            .await
            .unwrap();
        let between = |from: &str, to: &str| GraphDiffRequest {
            sides: GraphDiffSides::Between {
                from: from.to_string(),
                to: to.to_string(),
            },
            scope: ChangeFeedScope::default(),
            page_token: None,
            max_changes: None,
            max_bytes: None,
        };

        let heads = between(&on_a.commit.graph_commit_id, &on_b.commit.graph_commit_id);
        let (page, io) = measure(db.diff_page(&heads)).await;
        let page = page.unwrap();
        let ids: Vec<(&str, ChangeOpKind)> = page
            .changes
            .iter()
            .map(|change| (change.id.as_str(), change.op))
            .collect();
        assert_eq!(
            ids,
            vec![
                ("p001", ChangeOpKind::Update),
                ("p002", ChangeOpKind::Update),
                ("p003", ChangeOpKind::Update),
            ]
        );
        assert_eq!(
            (
                io.change_intervals_row_identity,
                io.change_intervals_exact_merge
            ),
            (0, 1),
            "diverged heads take the exact merge"
        );

        let window = between(&loaded.commit.graph_commit_id, "side-a");
        let mut lineage_io: Vec<(&str, IoCounts)> = Vec::new();
        for (value, expected_routes) in [("off", (0, 1)), ("on", (1, 0)), ("verify", (1, 0))] {
            let session = helpers::with_setting(&db, "change_lineage", value);
            let (page, io) = measure(session.diff_page(&window)).await;
            let page = page.unwrap();
            let ids: Vec<&str> = page
                .changes
                .iter()
                .map(|change| change.id.as_str())
                .collect();
            assert_eq!(ids, vec!["p001", "p003"], "change_lineage = {value}");
            assert_eq!(
                (
                    io.change_intervals_row_identity,
                    io.change_intervals_exact_merge
                ),
                expected_routes,
                "change_lineage = {value} selects the route of a two-commit window, which \
                 no adjacency proof covers"
            );
            eprintln!(
                "DIFF change_lineage={value}: internal_open_count={} data_reads={} \
                 manifest_reads={}",
                io.internal_open_count, io.data_reads, io.manifest_reads
            );
            lineage_io.push((value, io));
        }
        let (off, on) = (&lineage_io[0].1, &lineage_io[1].1);
        assert!(
            off.internal_open_count < on.internal_open_count
                && off.manifest_reads < on.manifest_reads
                && off.data_reads > on.data_reads,
            "`off` opens no coordinator for the ancestry answer, which `on` opens right after \
             it into the cold merge-authority cache, two version-file requests through main's \
             rows; `off` reads more data for it, the exact merge's images beside row identity's: \
             off {} opens / {} manifest reads / {} data reads, on {} / {} / {}",
            off.internal_open_count,
            off.manifest_reads,
            off.data_reads,
            on.internal_open_count,
            on.manifest_reads,
            on.data_reads
        );

        // Main fast-forwards to side-a: the same window, now ending at main,
        // crosses a merge commit, whose pins came from the merged branch.
        let fast_forward = db.branch_merge("side-a", "main").await.unwrap();
        assert_eq!(
            fast_forward.outcome,
            omnigraph::db::MergeOutcome::FastForward
        );
        let across = between(&loaded.commit.graph_commit_id, "main");
        for value in ["off", "on", "verify"] {
            let session = helpers::with_setting(&db, "change_lineage", value);
            let (page, io) = measure(session.diff_page(&across)).await;
            let page = page.unwrap();
            let ids: Vec<&str> = page
                .changes
                .iter()
                .map(|change| change.id.as_str())
                .collect();
            assert_eq!(ids, vec!["p001", "p003"], "change_lineage = {value}");
            assert_eq!(
                (
                    io.change_intervals_row_identity,
                    io.change_intervals_exact_merge
                ),
                (0, 1),
                "change_lineage = {value}: a window across a merge commit takes the exact merge"
            );
        }
    })
    .await;
}

/// A two-point diff whose `to` is spelled as a commit id takes the route that
/// commit's lineage allows, exactly as the same commit spelled as its branch's
/// head: row identity when `from` is on its first-parent chain with no merge
/// commit after it, the exact merge otherwise. A published commit is walked in
/// the lineage of the branch it was written on; once that branch is deleted
/// the diff takes the exact merge, and an unpublished proposal or unattached
/// snapshot always does. Every case answers what `change_lineage = off` (the
/// exact merge alone) answers, and `verify` checks each row-identity change
/// against the exact merge, continuation pages included.
#[tokio::test]
async fn graph_diff_to_a_commit_id_takes_the_route_its_lineage_allows() {
    use omnigraph::changes::{GraphDiffPage, GraphDiffRequest, GraphDiffSides};

    async fn all_pages(
        session: &omnigraph::Session,
        from: &str,
        to: &str,
        page_size: Option<usize>,
    ) -> (Vec<omnigraph::changes::GraphEntityChange>, Vec<(u64, u64)>) {
        let mut request = GraphDiffRequest {
            sides: GraphDiffSides::Between {
                from: from.to_string(),
                to: to.to_string(),
            },
            scope: ChangeFeedScope::default(),
            page_token: None,
            max_changes: page_size,
            max_bytes: None,
        };
        let mut changes = Vec::new();
        let mut routes = Vec::new();
        loop {
            let (page, io) = measure(session.diff_page(&request)).await;
            let page: GraphDiffPage = page.unwrap_or_else(|error| {
                panic!("diff {from} -> {to} (page size {page_size:?}): {error}")
            });
            routes.push((
                io.change_intervals_row_identity,
                io.change_intervals_exact_merge,
            ));
            changes.extend(page.changes);
            match page.next_page_token {
                Some(token) => request.page_token = Some(token),
                None => return (changes, routes),
            }
        }
    }

    /// The diff under `off`, `on` and `verify`: the same changes each time,
    /// and the route `on` took for every page.
    async fn routes_of(
        db: &omnigraph::Session,
        from: &str,
        to: &str,
        page_size: Option<usize>,
    ) -> (Vec<omnigraph::changes::GraphEntityChange>, Vec<(u64, u64)>) {
        let off = helpers::with_setting(db, "change_lineage", "off");
        let (exact, exact_routes) = all_pages(&off, from, to, page_size).await;
        assert!(
            exact_routes
                .iter()
                .all(|&(row_identity, _)| row_identity == 0),
            "`off` never pairs rows: {exact_routes:?}"
        );
        let on = helpers::with_setting(db, "change_lineage", "on");
        let (paired, routes) = all_pages(&on, from, to, page_size).await;
        assert_eq!(paired, exact, "`on` answers what the exact merge answers");
        let verify = helpers::with_setting(db, "change_lineage", "verify");
        let (verified, _) = all_pages(&verify, from, to, page_size).await;
        assert_eq!(
            verified, exact,
            "`verify` answers what the exact merge answers"
        );
        (exact, routes)
    }

    fn rows(names: impl Iterator<Item = u64>, age: u64) -> String {
        names
            .map(|index| {
                format!(r#"{{"type":"Person","data":{{"name":"p{index:03}","age":{age}}}}}"#)
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Person {\n    name: String @key\n    age: I32?\n}\n",
        )
        .await
        .unwrap();
        let db = helpers::session(db);
        let commit = |receipt: omnigraph::loader::LoadReceipt| receipt.commit.graph_commit_id;
        let base = commit(
            db.load_with_receipt("main", &rows(0..64, 0), LoadMode::Replace)
                .await
                .unwrap(),
        );
        db.branch_create("feature").await.unwrap();
        let mut feature = Vec::new();
        for (name, age) in [(1u64, 1u64), (2, 1), (900, 1)] {
            feature.push(commit(
                db.load_with_receipt("feature", &rows(std::iter::once(name), age), LoadMode::Replace)
                    .await
                    .unwrap(),
            ));
        }
        let mut on_main = Vec::new();
        for name in [10u64, 11] {
            on_main.push(commit(
                db.load_with_receipt("main", &rows(std::iter::once(name), 2), LoadMode::Replace)
                    .await
                    .unwrap(),
            ));
        }
        let feature_head = feature[2].clone();
        const ROW_IDENTITY: (u64, u64) = (1, 0);
        const EXACT: (u64, u64) = (0, 1);

        // `from` on the first-parent chain of `to`, no merge commit between.
        for (case, from, to, changed) in [
            ("a branch head by commit id", &base, &feature_head, 3),
            ("an earlier commit of a branch", &base, &feature[1], 2),
            ("a commit of main", &base, &on_main[1], 2),
        ] {
            let (changes, routes) = routes_of(&db, from, to, None).await;
            assert_eq!(changes.len(), changed, "{case}");
            assert_eq!(routes, vec![ROW_IDENTITY], "{case} pairs rows by identity");
        }
        let (by_id, _) = routes_of(&db, &base, &feature_head, None).await;
        let (by_name, _) = routes_of(&db, &base, "feature", None).await;
        assert_eq!(by_id, by_name, "a head spelled as its commit id or its branch");

        // Every continuation page decides the route for the token's commits.
        let (paged, routes) = routes_of(&db, &base, &feature_head, Some(1)).await;
        assert_eq!(paged, by_id, "one change per page");
        assert_eq!(routes, vec![ROW_IDENTITY; 3], "each page pairs rows by identity");

        // `from` off the chain of `to`: diverged heads, and a reversed window.
        for (case, from, to) in [
            ("diverged commits", &on_main[1], &feature_head),
            ("a window from a descendant to its ancestor", &feature_head, &base),
        ] {
            let (_, routes) = routes_of(&db, from, to, None).await;
            assert_eq!(routes, vec![EXACT], "{case} takes the exact merge");
        }

        // A merge commit in the window: its pins can come from the merged branch.
        let merged = db.branch_merge("feature", "main").await.unwrap();
        assert_eq!(merged.outcome, omnigraph::db::MergeOutcome::Merged);
        let merge_commit = merged
            .commit
            .expect("a merge reports its commit")
            .graph_commit_id;
        let (_, routes) = routes_of(&db, &base, &merge_commit, None).await;
        assert_eq!(routes, vec![EXACT], "a window across a merge commit");

        // The branch the commit was written on is deleted; main still reaches
        // the commit through the merge, so it stays readable by its id.
        db.branch_delete("feature").await.unwrap();
        let (after_delete, routes) = routes_of(&db, &base, &feature_head, None).await;
        assert_eq!(after_delete, by_id, "the commit's changes are unchanged");
        assert_eq!(
            routes,
            vec![EXACT],
            "no live branch of that name holds the commit's lineage"
        );

        // Either route is valid after name reuse. The replacement's rows must
        // never enter a page pinned to the original commit.
        db.branch_create("feature").await.unwrap();
        db.load_with_receipt("feature", &rows(std::iter::once(2), 7), LoadMode::Replace)
            .await
            .unwrap();
        for page_size in [None, Some(1)] {
            let (after_reuse, _) = routes_of(&db, &base, &feature_head, page_size).await;
            assert_eq!(after_reuse, by_id, "a reused branch name changes nothing");
        }

        // An unpublished proposal and an unattached snapshot are on no branch.
        db.branch_create("next").await.unwrap();
        for name in [20u64, 21] {
            db.load_with_receipt("next", &rows(std::iter::once(name), 3), LoadMode::Replace)
                .await
                .unwrap();
        }
        let proposal = db
            .branch_merge_as_with_options("next", "main", None, true)
            .await
            .unwrap()
            .commit
            .expect("a merge as commit records its proposal");
        assert!(!proposal.published);
        let snapshot = db
            .mutate_with_receipt(
                "main",
                "query touch() as unattached branch {\n    update Person set { age: 9 } where name = \"p030\"\n}",
                "touch",
                &ParamMap::new(),
            )
            .await
            .unwrap()
            .commit
            .expect("an unattached write reports its snapshot");
        assert!(!snapshot.published);
        for (case, to) in [
            ("an unpublished proposal", &proposal.graph_commit_id),
            ("an unattached snapshot", &snapshot.graph_commit_id),
        ] {
            let (_, routes) = routes_of(&db, &base, to, None).await;
            assert_eq!(routes, vec![EXACT], "{case} takes the exact merge");
        }
    })
    .await;
}

/// Issue #1264: an `update` that patches a column in place leaves the
/// touched-fragment suffix empty, since no row moves, so a diff of that one
/// commit pairs the touched fragment's rows by stable row id and reads only
/// the patched ones: the row-identity route, never the exact merge. The
/// images carry the unchanged vector, and in a debug build every answer is
/// checked against the exact merge.
#[tokio::test]
async fn diff_of_a_column_patch_commit_takes_row_identity_issue_1264() {
    use omnigraph::changes::{ChangeOpKind, GraphDiffRequest, GraphDiffSides};

    cost_harness(async {
        let dir = tempfile::tempdir().unwrap();
        let db = helpers::session(
            Omnigraph::init(
                dir.path().to_str().unwrap(),
                "node Doc {\n    slug: String @key\n    age: I32\n    score: I32?\n    emb: Vector(16)?\n}\n",
            )
            .await
            .unwrap(),
        );
        let rows: Vec<String> = (0..64)
            .map(|row| {
                let emb = (0..16).map(|i| (row * 16 + i) as f32).collect::<Vec<_>>();
                serde_json::json!({"type": "Doc", "data": {
                    "slug": format!("d{row:02}"), "age": row, "emb": emb}})
                .to_string()
            })
            .collect();
        let seeded = db
            .load_with_receipt("main", &rows.join("\n"), LoadMode::Overwrite)
            .await
            .unwrap()
            .commit
            .graph_commit_id;
        db.mutate(
            "main",
            "query bump() { update Doc set { score: 3 } where age >= 32 }",
            "bump",
            &ParamMap::new(),
        )
        .await
        .unwrap();

        let request = GraphDiffRequest {
            sides: GraphDiffSides::Between {
                from: seeded,
                to: "main".to_string(),
            },
            scope: ChangeFeedScope::default(),
            page_token: None,
            max_changes: None,
            max_bytes: None,
        };
        let (page, io) = measure(db.diff_page(&request)).await;
        let page = page.unwrap();
        assert_eq!(page.changes.len(), 32, "the thirty-two patched rows");
        assert_eq!(
            (
                io.change_intervals_row_identity,
                io.change_intervals_exact_merge
            ),
            (1, 0),
            "the adjacent column patch took the row-identity route"
        );
        for change in &page.changes {
            assert_eq!(change.op, ChangeOpKind::Update);
            let before = &change.before.as_ref().unwrap().properties;
            let after = &change.after.as_ref().unwrap().properties;
            assert_eq!(before["score"], serde_json::Value::Null);
            assert_eq!(after["score"], serde_json::json!(3));
            assert_eq!(before["emb"], after["emb"], "{}: the vector is unchanged", change.id);
            assert_eq!(before["age"], after["age"]);
        }
    })
    .await;
}

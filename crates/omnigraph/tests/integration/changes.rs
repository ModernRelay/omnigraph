// This integration owner composes the full engine + cost helper futures across
// many exact-snapshot/feed scenarios. Keep compiler query depth aligned with
// the engine crate; this does not change any runtime test-thread stack.

use crate::helpers;

use omnigraph::changes::{ChangeEntityKind, ChangeFeedScope, ChangeOpKind};
use omnigraph::db::commit_graph::CommitGraph;
use omnigraph::db::{MergeOutcome, Omnigraph, ReadTarget};
use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};
use omnigraph::loader::LoadMode;

use crate::helpers::*;

/// Reclaim the Person history every commit but the newest pins: `cleanup
/// --keep 1` (the collector sweeps the pins only pruned `__manifest` versions
/// name).
async fn reclaim_person_history(db: &Session) {
    let stats = db
        .cleanup_as(
            omnigraph::db::CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            },
            None,
        )
        .await
        .unwrap();
    let person = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(person.error.is_none(), "{person:?}");
    assert!(
        person.manifests_removed > 0,
        "precondition: history reclaimed: {person:?}"
    );
}

async fn head_commit_id(uri: &str, branch: Option<&str>) -> String {
    let commit_graph = match branch {
        Some(branch) => CommitGraph::open_at_branch(uri, branch).await.unwrap(),
        None => CommitGraph::open(uri).await.unwrap(),
    };
    commit_graph.head_commit_id().await.unwrap().unwrap()
}

fn change_tuples(change_set: &NetDiff) -> Vec<(String, String, ChangeOpKind)> {
    let mut tuples: Vec<_> = change_set
        .changes
        .iter()
        .map(|change| (change.type_key().clone(), change.id.clone(), change.op))
        .collect();
    tuples.sort_by(|a, b| {
        a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| {
            let a_op = match a.2 {
                ChangeOpKind::Insert => 0,
                ChangeOpKind::Update => 1,
                ChangeOpKind::Delete => 2,
            };
            let b_op = match b.2 {
                ChangeOpKind::Insert => 0,
                ChangeOpKind::Update => 1,
                ChangeOpKind::Delete => 2,
            };
            a_op.cmp(&b_op)
        })
    });
    tuples
}

// ─── Same-branch diff tests ────────────────────────────────────────────────

#[tokio::test]
async fn write_receipts_identify_exact_commits_and_mutation_noops() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let receipt = db
        .mutate_with_receipt(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
        )
        .await
        .unwrap();
    let commit = receipt
        .commit
        .expect("a row-changing mutation publishes once");
    let stored = db.get_commit(&commit.graph_commit_id).await.unwrap();
    assert_eq!(stored.graph_commit_id, commit.graph_commit_id);
    assert_eq!(stored.graph_manifest_version, commit.graph_manifest_version);

    let changes = graph_diff(
        &db,
        commit.parent_commit_id.as_deref().unwrap(),
        &commit.graph_commit_id,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    assert_eq!(changes.to_commit_id, commit.graph_commit_id);
    assert_eq!(
        change_tuples(&changes),
        vec![("node:Person".into(), "Eve".into(), ChangeOpKind::Insert)]
    );

    let head_before_no_op = snapshot_id(&db, "main").await.unwrap();
    let no_op = db
        .mutate_with_receipt(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Missing")], &[("$age", 22)]),
        )
        .await
        .unwrap();
    assert_eq!(no_op.result.affected_nodes, 0);
    assert!(no_op.commit.is_none());
    assert_eq!(snapshot_id(&db, "main").await.unwrap(), head_before_no_op);

    // An update that assigns the value its row already holds is the same no-op,
    // whichever publication its declaration asks for.
    for mode in ["", "as commit", "as unattached branch"] {
        let unchanged = db
            .mutate_with_receipt(
                "main",
                &format!(
                    r#"query same_age() {mode} {{ update Person set {{ age: 22 }} where name = "Eve" }}"#
                ),
                "same_age",
                &params(&[]),
            )
            .await
            .unwrap();
        assert_eq!(unchanged.result.affected_nodes, 1, "{mode:?}");
        assert!(unchanged.commit.is_none(), "{mode:?}: {unchanged:?}");
        assert_eq!(snapshot_id(&db, "main").await.unwrap(), head_before_no_op);
    }

    let load_receipt = db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"LoadReceipt","age":40}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    assert_eq!(load_receipt.result.nodes_loaded.get("Person"), Some(&1));
    let stored = db
        .get_commit(&load_receipt.commit.graph_commit_id)
        .await
        .unwrap();
    assert_eq!(stored.graph_commit_id, load_receipt.commit.graph_commit_id);
    assert_eq!(
        stored.graph_manifest_version,
        load_receipt.commit.graph_manifest_version
    );

    // Empty Load has no table effect or recovery sidecar, but Load's public
    // contract still publishes one lineage commit and returns that exact
    // receipt rather than reconstructing it from a later branch-head read.
    let head_before_empty_load = snapshot_id(&db, "main").await.unwrap();
    let empty_load_receipt = db
        .load_with_receipt("main", "", LoadMode::Replace)
        .await
        .unwrap();
    assert!(empty_load_receipt.result.nodes_loaded.is_empty());
    assert!(empty_load_receipt.result.edges_loaded.is_empty());
    assert_eq!(
        empty_load_receipt.commit.parent_commit_id.as_deref(),
        Some(head_before_empty_load.as_str())
    );
    assert_eq!(
        snapshot_id(&db, "main").await.unwrap().as_str(),
        empty_load_receipt.commit.graph_commit_id.as_str()
    );
    let stored = db
        .get_commit(&empty_load_receipt.commit.graph_commit_id)
        .await
        .unwrap();
    assert_eq!(
        stored.graph_commit_id,
        empty_load_receipt.commit.graph_commit_id
    );
}

/// A chain commit `__history` no longer holds answers the ancestry question
/// `false`: a two-point diff whose walk from the head meets the missing block
/// before `from`'s generation takes the exact merge instead of refusing.
#[tokio::test]
async fn graph_diff_takes_the_exact_merge_below_a_missing_history_block() {
    use crate::helpers::cost::measure;
    use omnigraph::changes::{GraphDiffRequest, GraphDiffSides};
    use omnigraph_core::graph_commit_id::parse_history_block_id;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let db = Omnigraph::init(root, "node Person {\n    name: String @key\n}\n")
        .await
        .unwrap();
    let db = with_setting(&helpers::session(db), "history_release_bytes", "2048");
    let block_of = |id: &str| parse_history_block_id(id).unwrap().unwrap().block;
    let mut published: Vec<String> = Vec::new();
    let mut blocks = Vec::new();
    for load in 0..256 {
        let line = format!(r#"{{"type":"Person","data":{{"name":"p{load:03}"}}}}"#);
        let receipt = db
            .load_with_receipt("main", &line, LoadMode::Append)
            .await
            .unwrap();
        published.push(receipt.commit.graph_commit_id);
        blocks = published.iter().map(|id| block_of(id)).collect();
        blocks.dedup();
        if blocks.len() == 4 {
            break;
        }
    }
    assert_eq!(
        blocks.len(),
        4,
        "256 loads under 2048 bytes opened fewer than four blocks, and a block reaches \
         `__history` once the block after it has closed: {published:?}"
    );
    let released = dir
        .path()
        .join("__history")
        .join("blocks")
        .join(blocks[1].to_string());
    let extents: Vec<_> = std::fs::read_dir(&released)
        .map(|entries| entries.map(|entry| entry.unwrap().file_name()).collect())
        .unwrap_or_default();
    fn files_under(path: &std::path::Path, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
            if entry.path().is_dir() {
                files_under(&entry.path(), out);
            } else {
                out.push(entry.path().display().to_string());
            }
        }
    }
    let mut history = Vec::new();
    files_under(&dir.path().join("__history"), &mut history);
    assert!(
        !extents.is_empty(),
        "the second block was released to `__history`: {released:?}; blocks {blocks:?}; \
         history holds {history:#?}"
    );
    std::fs::remove_dir_all(&released).unwrap();

    let request = GraphDiffRequest {
        sides: GraphDiffSides::Between {
            from: published[0].clone(),
            to: "main".to_string(),
        },
        scope: ChangeFeedScope::default(),
        page_token: None,
        max_changes: None,
        max_bytes: None,
    };
    let (page, io) = measure(db.diff_page(&request)).await;
    let page = page.unwrap();
    assert_eq!(page.changes.len(), published.len() - 1);
    assert!(
        page.changes
            .iter()
            .all(|change| change.op == ChangeOpKind::Insert)
    );
    assert_eq!(
        (
            io.change_intervals_row_identity,
            io.change_intervals_exact_merge
        ),
        (0, 1),
        "the missing page answers `false` and the exact merge runs"
    );
}

#[tokio::test]
async fn diff_empty_when_nothing_changed() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let v = snapshot_id(&db, "main").await.unwrap();
    let cs = graph_diff(&db, v.as_str(), v.as_str(), &ChangeFeedScope::default())
        .await
        .unwrap();
    assert!(cs.changes.is_empty());
    assert_eq!(cs.stats.inserts, 0);
    assert_eq!(cs.stats.updates, 0);
    assert_eq!(cs.stats.deletes, 0);
}

#[tokio::test]
async fn diff_pairs_type_renames_by_identity_and_refuses_reincarnations() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            r#"
node Person { name: String @key }
node Anchor { name: String @key }
"#,
        )
        .await
        .unwrap(),
    );
    db.load(
        "main",
        r#"{"type":"Person","data":{"name":"Alice"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let before_rename = snapshot_id(&db, "main").await.unwrap();

    db.apply_schema(
        r#"
node Human @rename_from("Person") { name: String @key }
node Anchor { name: String @key }
"#,
    )
    .await
    .unwrap();
    let after_rename = snapshot_id(&db, "main").await.unwrap();

    let rename_diff = graph_diff(
        &db,
        before_rename.as_str(),
        after_rename.as_str(),
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    assert!(
        rename_diff.changes.is_empty(),
        "a pure alias change on one table identity must not become delete+insert: {:?}",
        change_tuples(&rename_diff)
    );

    // Drop the renamed type, then independently declare the same public name.
    // The replacement is a new logical lifetime even though the alias matches.
    db.apply_schema("node Anchor { name: String @key }")
        .await
        .unwrap();
    db.apply_schema(
        r#"
node Human { name: String @key }
node Anchor { name: String @key }
"#,
    )
    .await
    .unwrap();
    db.load(
        "main",
        r#"{"type":"Human","data":{"name":"Bob"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // Drop/re-add is schema evolution, not entity data (ADR 0030): the
    // old lifetime leaves with Alice still in it, so the pair is a schema
    // boundary, refused rather than reported as a delete and an insert.
    match diff_since_branch(&db, "main", after_rename, &ChangeFeedScope::default())
        .await
        .unwrap_err()
    {
        omnigraph::error::OmniError::ChangeSchemaBoundary { type_name, .. } => {
            assert_eq!(type_name, "Human")
        }
        other => panic!("a drop/re-add pair is a schema boundary, got: {other:?}"),
    }
}

#[tokio::test]
async fn diff_detects_node_insert() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let v_before = snapshot_id(&db, "main").await.unwrap();

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();

    let cs = diff_since_branch(&db, "main", v_before, &ChangeFeedScope::default())
        .await
        .unwrap();
    let inserts: Vec<_> = cs
        .changes
        .iter()
        .filter(|c| c.op == ChangeOpKind::Insert && c.type_key() == "node:Person")
        .collect();
    assert!(
        !inserts.is_empty(),
        "Should detect the Person insert. Got changes: {:?}",
        cs.changes
            .iter()
            .map(|c| (c.type_key(), c.id.clone(), c.op))
            .collect::<Vec<_>>()
    );
    assert!(
        inserts.iter().any(|c| c.id == "Eve"),
        "Insert should contain Eve. Got: {:?}",
        inserts.iter().map(|c| &c.id).collect::<Vec<_>>()
    );
    assert_eq!(inserts[0].kind, ChangeEntityKind::Node);
    assert_eq!(inserts[0].endpoints, None);
}

#[tokio::test]
async fn diff_detects_node_update() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let v_before = snapshot_id(&db, "main").await.unwrap();

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 99)]),
    )
    .await
    .unwrap();

    let cs = diff_since_branch(&db, "main", v_before, &ChangeFeedScope::default())
        .await
        .unwrap();
    let updates: Vec<_> = cs
        .changes
        .iter()
        .filter(|c| c.op == ChangeOpKind::Update && c.type_key() == "node:Person")
        .collect();
    assert!(
        !updates.is_empty(),
        "Should detect the Person update. Got changes: {:?}",
        cs.changes
            .iter()
            .map(|c| (c.type_key(), c.id.clone(), c.op))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn diff_detects_node_delete_with_cascade() {
    use omnigraph::changes::EntityKind::{Edge, Node};

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let v_before = snapshot_id(&db, "main").await.unwrap();
    let before = checked_fingerprint(&db, "main").await;

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "remove_person",
        &params(&[("$name", "Alice")]),
    )
    .await
    .unwrap();

    let after = checked_fingerprint(&db, "main").await;
    assert_eq!(before.schema_digest, after.schema_digest);
    assert_ne!(before.graph_digest, after.graph_digest);
    assert_eq!(before.types[0], after.types[0]);
    assert_eq!(
        after
            .types
            .iter()
            .map(|t| (t.kind, t.name.as_str(), t.row_count))
            .collect::<Vec<_>>(),
        [
            (Node, "Company", 2),
            (Node, "Person", 3),
            (Edge, "Knows", 1),
            (Edge, "WorksAt", 1)
        ]
    );

    let cs = diff_since_branch(&db, "main", v_before, &ChangeFeedScope::default())
        .await
        .unwrap();
    // Page tokens depend on a stable block order. Nodes precede edges,
    // and each type's changes stay together in opaque type ID order.
    let table_keys = cs
        .changes
        .iter()
        .map(|change| change.type_key())
        .collect::<Vec<_>>();
    assert!(
        cs.changes
            .windows(2)
            .all(|pair| !(pair[0].kind == ChangeEntityKind::Edge
                && pair[1].kind == ChangeEntityKind::Node)),
        "nodes precede edges: {table_keys:?}"
    );
    let mut seen_types = Vec::new();
    for key in &table_keys {
        if seen_types.last() != Some(key) {
            assert!(
                !seen_types.contains(key),
                "one type's changes are contiguous: {table_keys:?}"
            );
            seen_types.push(key.clone());
        }
    }

    // Should have node:Person delete
    let person_deletes: Vec<_> = cs
        .changes
        .iter()
        .filter(|c| c.op == ChangeOpKind::Delete && c.type_key() == "node:Person")
        .collect();
    assert!(
        !person_deletes.is_empty(),
        "Should detect Person delete. Changes: {:?}",
        cs.changes
            .iter()
            .map(|c| (c.type_key(), c.id.clone(), c.op))
            .collect::<Vec<_>>()
    );

    // Should also have edge:Knows cascade deletes
    let edge_deletes: Vec<_> = cs
        .changes
        .iter()
        .filter(|c| c.op == ChangeOpKind::Delete && c.type_key() == "edge:Knows")
        .collect();
    assert!(
        !edge_deletes.is_empty(),
        "Should detect cascaded Knows edge deletes. Changes: {:?}",
        cs.changes
            .iter()
            .map(|c| (c.type_key(), c.id.clone(), c.op))
            .collect::<Vec<_>>()
    );

    // Cascaded edge deletes should have endpoints
    for edge_del in &edge_deletes {
        assert!(
            edge_del.endpoints.is_some(),
            "Deleted edge should have endpoint context"
        );
    }
}

#[tokio::test]
async fn diff_detects_edge_insert_with_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let v_before = snapshot_id(&db, "main").await.unwrap();

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "add_friend",
        &params(&[("$from", "Bob"), ("$to", "Charlie")]),
    )
    .await
    .unwrap();

    let cs = diff_since_branch(&db, "main", v_before, &ChangeFeedScope::default())
        .await
        .unwrap();

    let edge_inserts: Vec<_> = cs
        .changes
        .iter()
        .filter(|c| c.op == ChangeOpKind::Insert && c.type_key() == "edge:Knows")
        .collect();
    assert!(
        !edge_inserts.is_empty(),
        "Should detect Knows edge insert. Changes: {:?}",
        cs.changes
            .iter()
            .map(|c| (c.type_key(), c.id.clone(), c.op))
            .collect::<Vec<_>>()
    );

    let e = &edge_inserts[0];
    assert_eq!(e.kind, ChangeEntityKind::Edge);
    let ep = e
        .endpoints
        .as_ref()
        .expect("Edge insert should have endpoints");
    assert!(!ep.src.is_empty(), "src should not be empty");
    assert!(!ep.dst.is_empty(), "dst should not be empty");
}

// ─── Filter tests ──────────────────────────────────────────────────────────

#[tokio::test]
async fn filter_by_type_name_skips_non_matching() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let v_before = snapshot_id(&db, "main").await.unwrap();

    // Insert a person (node:Person) and add a friend (edge:Knows)
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "FilterTest")], &[("$age", 30)]),
    )
    .await
    .unwrap();

    // Filter to Company only — should not see Person changes
    let filter = ChangeFeedScope {
        type_names: Some(vec!["Company".to_string()]),
        ..Default::default()
    };
    let cs = diff_since_branch(&db, "main", v_before, &filter)
        .await
        .unwrap();
    assert!(
        cs.changes.is_empty(),
        "Filter to Company should skip Person changes. Got: {:?}",
        cs.changes
            .iter()
            .map(|c| (c.type_key(), c.id.clone(), c.op))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn filter_by_op_skips_unwanted_operations() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let v_before = snapshot_id(&db, "main").await.unwrap();

    // Insert Eve, update Bob, delete Alice
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 99)]),
    )
    .await
    .unwrap();

    let filter = ChangeFeedScope {
        ops: Some(vec![ChangeOpKind::Insert]),
        ..Default::default()
    };
    let cs = diff_since_branch(&db, "main", v_before, &filter)
        .await
        .unwrap();

    // Should only have inserts, no updates or deletes
    for c in &cs.changes {
        assert_eq!(
            c.op,
            ChangeOpKind::Insert,
            "Filter for Insert-only should not include {:?} for {} ({})",
            c.op,
            c.type_key(),
            c.id
        );
    }
}

// ─── Cross-branch diff tests ──────────────────────────────────────────────

#[tokio::test]
async fn diff_after_merge_reports_actual_changes() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    main.ensure_indices_as(None).await.unwrap();
    let v_before_branch = snapshot_id(&main, "main").await.unwrap();

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());

    // Main updates Bob
    mutate_main(
        &main,
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 26)]),
    )
    .await
    .unwrap();

    // Feature inserts Eve
    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();

    let outcome = main.branch_merge("feature", "main").await.unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::Merged);

    // Diff from pre-branch to post-merge on main
    let cs = diff_since_branch(&main, "main", v_before_branch, &ChangeFeedScope::default())
        .await
        .unwrap();

    // Should have:
    // - Person insert (Eve) — from the merge
    // - Person update (Bob) — from the main write
    // Should NOT have: all original persons re-reported as inserts
    let person_changes: Vec<_> = cs
        .changes
        .iter()
        .filter(|c| c.type_key() == "node:Person")
        .collect();

    let person_inserts: Vec<_> = person_changes
        .iter()
        .filter(|c| c.op == ChangeOpKind::Insert)
        .collect();
    let person_updates: Vec<_> = person_changes
        .iter()
        .filter(|c| c.op == ChangeOpKind::Update)
        .collect();

    // There should be exactly 1 insert (Eve) not all persons
    assert!(
        person_inserts.len() <= 2,
        "After surgical merge, should not re-report all persons as inserts. \
         Got {} inserts: {:?}",
        person_inserts.len(),
        person_inserts.iter().map(|c| &c.id).collect::<Vec<_>>()
    );

    assert!(
        !person_updates.is_empty() || !person_inserts.is_empty(),
        "Should detect Bob's age update or Eve's insert"
    );
}

#[tokio::test]
async fn graph_diff_resolves_feature_commit_from_main_handle() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    main.branch_create("feature").await.unwrap();

    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();

    let main_head = CommitGraph::open(uri)
        .await
        .unwrap()
        .head_commit()
        .await
        .unwrap()
        .unwrap()
        .graph_commit_id;
    let feature_head = CommitGraph::open_at_branch(uri, "feature")
        .await
        .unwrap()
        .head_commit()
        .await
        .unwrap()
        .unwrap()
        .graph_commit_id;

    let cs = graph_diff(
        &main,
        &main_head,
        &feature_head,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    assert!(
        cs.changes
            .iter()
            .any(|change| change.op == ChangeOpKind::Insert && change.id == "Eve"),
        "expected feature-only insert to be diffable from a main handle"
    );
}

#[tokio::test]
async fn cross_branch_diff_honors_insert_only_filter() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    main.branch_create("feature").await.unwrap();

    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();

    let main_head = CommitGraph::open(uri)
        .await
        .unwrap()
        .head_commit()
        .await
        .unwrap()
        .unwrap()
        .graph_commit_id;
    let feature_head = CommitGraph::open_at_branch(uri, "feature")
        .await
        .unwrap()
        .head_commit()
        .await
        .unwrap()
        .unwrap()
        .graph_commit_id;

    let filter = ChangeFeedScope {
        ops: Some(vec![ChangeOpKind::Insert]),
        ..Default::default()
    };
    let cs = graph_diff(&main, &main_head, &feature_head, &filter)
        .await
        .unwrap();
    assert!(!cs.changes.is_empty());
    assert!(
        cs.changes
            .iter()
            .all(|change| change.op == ChangeOpKind::Insert)
    );
}

#[tokio::test]
async fn graph_diff_resolves_commits_across_branches_from_any_handle() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    let base_commit = head_commit_id(uri, None).await;

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();
    let feature_commit = head_commit_id(uri, Some("feature")).await;

    let from_main = graph_diff(
        &main,
        &base_commit,
        &feature_commit,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    let from_feature = graph_diff(
        &feature,
        &base_commit,
        &feature_commit,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();

    assert_eq!(change_tuples(&from_main), change_tuples(&from_feature));
    assert!(from_main.changes.iter().any(|change| {
        change.type_key() == "node:Person"
            && change.id == "Eve"
            && change.op == ChangeOpKind::Insert
    }));
}

#[tokio::test]
async fn cross_lineage_diff_honors_delete_only_filter() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    let before = snapshot_id(&feature, "feature").await.unwrap();

    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 99)]),
    )
    .await
    .unwrap();
    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "remove_person",
        &params(&[("$name", "Alice")]),
    )
    .await
    .unwrap();

    let filter = ChangeFeedScope {
        ops: Some(vec![ChangeOpKind::Delete]),
        ..Default::default()
    };
    let change_set = diff_since_branch(&feature, "feature", before, &filter)
        .await
        .unwrap();

    assert!(
        !change_set.changes.is_empty(),
        "expected delete changes after removing Alice"
    );
    assert!(
        change_set
            .changes
            .iter()
            .all(|change| change.op == ChangeOpKind::Delete)
    );
}

#[tokio::test]
async fn same_branch_diff_across_first_lazy_fork_detects_update() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    let before = snapshot_id(&feature, "feature").await.unwrap();

    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 77)]),
    )
    .await
    .unwrap();

    let change_set = diff_since_branch(&feature, "feature", before, &ChangeFeedScope::default())
        .await
        .unwrap();
    assert!(change_set.changes.iter().any(|change| {
        change.type_key() == "node:Person"
            && change.id == "Bob"
            && change.op == ChangeOpKind::Update
    }));
}

#[tokio::test]
async fn graph_diff_cross_branch_reports_property_only_updates() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    let base_commit = head_commit_id(uri, None).await;

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 55)]),
    )
    .await
    .unwrap();
    let feature_commit = head_commit_id(uri, Some("feature")).await;

    let change_set = graph_diff(
        &main,
        &base_commit,
        &feature_commit,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();

    assert!(change_set.changes.iter().any(|change| {
        change.type_key() == "node:Person"
            && change.id == "Bob"
            && change.op == ChangeOpKind::Update
    }));
    assert!(!change_set.changes.iter().any(|change| {
        change.type_key() == "node:Person"
            && change.id == "Bob"
            && change.op == ChangeOpKind::Insert
    }));
}

#[tokio::test]
async fn graph_diff_ignores_row_version_only_differences() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;

    main.branch_create("feature").await.unwrap();

    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 55)]),
    )
    .await
    .unwrap();
    let feature_commit = head_commit_id(uri, Some("feature")).await;

    mutate_main(
        &main,
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 55)]),
    )
    .await
    .unwrap();
    let main_commit = head_commit_id(uri, None).await;

    let change_set = graph_diff(
        &main,
        &main_commit,
        &feature_commit,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();

    assert!(
        change_set.changes.is_empty(),
        "identical user-visible state should not produce diff entries: {:?}",
        change_set.changes
    );
}

/// The cross-branch diff must distinguish an empty string from null. The legacy
/// display-string signature rendered both as `""` and missed the update; the
/// typed comparator sees the validity-bit difference. This is the same
/// conflation that silently drops a `""`↔null change on the merge path.
#[tokio::test]
async fn cross_branch_diff_detects_empty_string_to_null_update() {
    const SCHEMA: &str = "node Doc {\n    slug: String @key\n    body: String?\n}";
    const SET_BODY: &str = r#"
query set_body($slug: String, $body: String) {
    update Doc set { body: $body } where slug = $slug
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    // body omitted → null on main.
    db.load_with_receipt(
        "main",
        r#"{"type":"Doc","data":{"slug":"x"}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let main_commit = head_commit_id(uri, None).await;

    db.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    // Set body to the empty string on feature: null → "".
    mutate_branch(
        &feature,
        "feature",
        SET_BODY,
        "set_body",
        &mixed_params(&[("$slug", "x"), ("$body", "")], &[]),
    )
    .await
    .unwrap();
    let feature_commit = head_commit_id(uri, Some("feature")).await;

    let change_set = graph_diff(
        &db,
        &main_commit,
        &feature_commit,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();

    assert!(
        change_set.changes.iter().any(|change| {
            change.type_key() == "node:Doc" && change.id == "x" && change.op == ChangeOpKind::Update
        }),
        "null → empty-string must surface as an update, not be conflated: {:?}",
        change_set.changes
    );
}

/// A legal user property whose name begins with `_row_` (only the five exact
/// Lance virtual columns are reserved) must participate in change detection.
/// The legacy signature skipped every `_row_`-prefixed column and hid the
/// update; the typed comparator skips only the reserved five.
#[tokio::test]
async fn cross_branch_diff_detects_row_prefix_named_property_update() {
    const SCHEMA: &str = "node Doc {\n    slug: String @key\n    row_notes: String?\n}";
    const SET_NOTES: &str = r#"
query set_notes($slug: String, $notes: String) {
    update Doc set { row_notes: $notes } where slug = $slug
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    db.load_with_receipt(
        "main",
        r#"{"type":"Doc","data":{"slug":"x","row_notes":"before"}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let main_commit = head_commit_id(uri, None).await;

    db.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &feature,
        "feature",
        SET_NOTES,
        "set_notes",
        &mixed_params(&[("$slug", "x"), ("$notes", "after")], &[]),
    )
    .await
    .unwrap();
    let feature_commit = head_commit_id(uri, Some("feature")).await;

    let change_set = graph_diff(
        &db,
        &main_commit,
        &feature_commit,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();

    assert!(
        change_set.changes.iter().any(|change| {
            change.type_key() == "node:Doc" && change.id == "x" && change.op == ChangeOpKind::Update
        }),
        "a change to a legal _row_-prefixed property must be detected: {:?}",
        change_set.changes
    );
}

// ─── Per-commit entity change pages ────────────────────────────────────────

fn properties(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    value.as_object().expect("expected object").clone()
}

/// A Blob-only update where the before/after payloads are the same length can
/// produce byte-identical file-relative Blob descriptors in two different data
/// files. Lance resolves those descriptors relative to the owning physical row
/// (data file), so equal descriptors in different fragments reference different
/// bytes. The comparator must not treat equal descriptors as equal payloads
/// without proving the owning immutable source is also identical.
#[tokio::test]
async fn commit_changes_detects_same_length_blob_only_update_across_fragments() {
    use omnigraph::changes::{ChangeFeedScope, ChangeOpKind};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            r#"
node Document {
    title: String @key
    payload: Blob?
}
"#,
        )
        .await
        .unwrap(),
    );

    db.load_with_receipt(
        "main",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:QQ=="}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // A -> B: both payloads are one byte. A second write creates a new
    // physical row/data file, but its file-relative Blob descriptor can be
    // identical to the first descriptor.
    let updated = db
        .load_with_receipt(
            "main",
            r#"{"type":"Document","data":{"title":"doc","payload":"base64:Qg=="}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();

    // Matching keys may produce only an update. A different operation
    // filter never needs a byte comparison, even at equal lengths.
    for op in [ChangeOpKind::Insert, ChangeOpKind::Delete] {
        let probes = MergeWriteProbes::default();
        let scope = ChangeFeedScope {
            ops: Some(vec![op]),
            ..Default::default()
        };
        let filtered = with_merge_write_probes(
            probes.clone(),
            db.commit_changes_page(&updated.commit.graph_commit_id, &scope, None, None, None),
        )
        .await
        .unwrap();
        assert!(filtered.block.changes.is_empty());
        assert!(filtered.next_page_token.is_none());
        assert_eq!(
            probes.blob_payload_read_calls(),
            0,
            "compared excluded update for {op:?}"
        );
    }

    let page = db
        .commit_changes_page(
            &updated.commit.graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap();

    assert_eq!(
        page.block.changes.len(),
        1,
        "Blob-only update was suppressed"
    );
    let change = &page.block.changes[0];
    assert_eq!(change.id, "doc");
    assert_eq!(change.op, ChangeOpKind::Update);
    assert_eq!(
        change.before.as_ref().unwrap().properties["payload"],
        serde_json::json!("base64:QQ==")
    );
    assert_eq!(
        change.after.as_ref().unwrap().properties["payload"],
        serde_json::json!("base64:Qg==")
    );
}

const BLOB_DOC_SCHEMA: &str = r#"
node Document {
    title: String @key
    payload: Blob?
}
"#;

/// Acceptance #2: the durable feed shares the enumerator, so the same-length
/// Blob-only update must also be delivered through `poll_change_feed`, not only
/// the finite commit diff.
#[tokio::test]
async fn change_feed_detects_same_length_blob_only_update() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart, ChangeOpKind};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, BLOB_DOC_SCHEMA).await.unwrap());

    db.load_with_receipt(
        "main",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:QQ=="}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // Capture a caught-up cursor at the insert, then apply the A -> B update.
    let now = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    let (cursor, _) = boundary_cursor(&now);

    db.load_with_receipt(
        "main",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:Qg=="}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();

    let probes = MergeWriteProbes::default();
    let page = with_merge_write_probes(
        probes.clone(),
        db.poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(cursor))),
    )
    .await
    .unwrap();
    assert_eq!(
        page.blocks.len(),
        1,
        "the feed dropped the Blob-only update"
    );
    let changes = &page.blocks[0].changes;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].id, "doc");
    assert_eq!(changes[0].op, ChangeOpKind::Update);
    assert_eq!(
        changes[0].before.as_ref().unwrap().properties["payload"],
        serde_json::json!("base64:QQ==")
    );
    assert_eq!(
        changes[0].after.as_ref().unwrap().properties["payload"],
        serde_json::json!("base64:Qg==")
    );
    // The comparator's payload tie-break reads each side's cell, then the
    // before and after images read theirs: each through one batched read of
    // that row alone, since the page admits one change at a time.
    assert_eq!(probes.blob_managed_batch_read_calls(), 4);
    assert_eq!(probes.blob_payload_read_calls(), 4);

    // Different lengths decide equality before any payload selection. A
    // page still needs the two values to populate its before/after images.
    let (cursor, _) = boundary_cursor(&page);
    let cell = helpers::node_blob_cell("Document", "doc", "payload");
    db.put_blob_at_as("main", cell.clone(), vec![66, 67].into(), None, None)
        .await
        .unwrap();
    let probes = MergeWriteProbes::default();
    let page = with_merge_write_probes(
        probes.clone(),
        db.poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(cursor))),
    )
    .await
    .unwrap();
    let changes = &page.blocks[0].changes;
    assert_eq!(changes.len(), 1);
    assert_eq!(
        changes[0].before.as_ref().unwrap().properties["payload"],
        "base64:Qg=="
    );
    assert_eq!(
        changes[0].after.as_ref().unwrap().properties["payload"],
        "base64:QkM="
    );
    assert_eq!(probes.blob_managed_batch_read_calls(), 2);
    assert_eq!(probes.blob_payload_read_calls(), 2);

    // Empty is not null. Distinct physical placements of the empty value
    // are equal without opening either payload, even after replacement.
    db.put_blob_at_as("main", cell.clone(), Vec::new().into(), None, None)
        .await
        .unwrap();
    let page = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    let (cursor, _) = boundary_cursor(&page);
    db.put_blob_at_as("main", cell, Vec::new().into(), None, None)
        .await
        .unwrap();
    let probes = MergeWriteProbes::default();
    let page = with_merge_write_probes(
        probes.clone(),
        db.poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(cursor))),
    )
    .await
    .unwrap();
    assert_eq!(page.blocks.len(), 1);
    assert!(page.blocks[0].changes.is_empty());
    assert_eq!(probes.blob_managed_batch_read_calls(), 0);
    assert_eq!(probes.blob_payload_read_calls(), 0);
}

/// A ranged external Blob descriptor, which only a writer outside OmniGraph
/// can create, has no load-format spelling, so export refuses it. The change
/// feed must still cross the commit that introduced it: its image describes
/// the exact reference as `{uri, offset, length}` without contacting the
/// object (`s3://bucket/object` does not exist), and the cursor advances past
/// it to the next commit. The same holds for a range-only update of the same
/// URI, whose before and after images carry the two exact ranges, and for its
/// delete, whose before image carries the last range. A baseline taken while
/// the row exists describes it the same way, where export refuses it, and its
/// cursor resumes at the next commit.
#[tokio::test]
#[cfg(feature = "failpoints")]
async fn change_feed_describes_ranged_external_blob_and_advances_past_it() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedScope, ChangeFeedStart, ChangeOpKind};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = Omnigraph::init(
        uri,
        "node Document {\n    title: String @key\n    content: Blob?\n}\n",
    )
    .await
    .unwrap();
    let now = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    let (cursor, _) = boundary_cursor(&now);

    helpers::seed_ranged_external_blob_row(&db, uri).await;

    // The baseline is the exact state its consumer starts from. Refusing the
    // ranged row would leave the graph with no baseline at all, so the
    // snapshot describes it as the change images do.
    let mut snapshot = Vec::new();
    let baseline = db
        .capture_change_baseline("main", &ChangeFeedScope::default(), &mut snapshot)
        .await
        .expect("a ranged external descriptor must not refuse the baseline");
    let snapshot = String::from_utf8(snapshot)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        snapshot,
        [serde_json::json!({
            "type": "Document",
            "id": "ranged",
            "data": {
                "title": "ranged",
                "content": {"uri": "s3://bucket/object", "offset": 4, "length": 8},
            },
        })]
    );
    assert!(
        db.export_jsonl("main", &[]).await.is_err(),
        "export, whose output reloads, still refuses the ranged row"
    );

    helpers::replace_ranged_external_blob_range(&db, uri, 16, 3).await;
    let db = helpers::session(db);
    db.mutate(
        "main",
        "query drop_document($title: String) {\n    delete Document where title = $title\n}\n",
        "drop_document",
        &helpers::params(&[("$title", "ranged")]),
    )
    .await
    .unwrap();
    db.load(
        "main",
        r#"{"type":"Document","data":{"title":"later","content":"base64:QQ=="}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();

    let one_commit = |cursor: String| {
        let mut request = feed_request(None, ChangeFeedPosition::Cursor(cursor));
        request.max_commits = Some(1);
        request
    };
    let ranged_page = db
        .poll_change_feed(one_commit(cursor))
        .await
        .expect("a ranged external descriptor must not wedge the feed");
    assert_eq!(ranged_page.blocks.len(), 1);
    let changes = &ranged_page.blocks[0].changes;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].id, "ranged");
    assert_eq!(changes[0].op, ChangeOpKind::Insert);
    assert_eq!(
        changes[0].after.as_ref().unwrap().properties["content"],
        serde_json::json!({"uri": "s3://bucket/object", "offset": 4, "length": 8})
    );
    let (cursor, caught_up) = boundary_cursor(&ranged_page);
    assert!(!caught_up, "the later commit is still unread");

    let first_range = serde_json::json!({"uri": "s3://bucket/object", "offset": 4, "length": 8});
    let second_range = serde_json::json!({"uri": "s3://bucket/object", "offset": 16, "length": 3});
    let update_page = db
        .poll_change_feed(one_commit(cursor))
        .await
        .expect("a range-only update must not wedge the feed");
    assert_eq!(update_page.blocks.len(), 1);
    let changes = &update_page.blocks[0].changes;
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!(changes[0].id, "ranged");
    assert_eq!(changes[0].op, ChangeOpKind::Update);
    assert_eq!(
        changes[0].before.as_ref().unwrap().properties["content"],
        first_range
    );
    assert_eq!(
        changes[0].after.as_ref().unwrap().properties["content"],
        second_range
    );
    let (cursor, caught_up) = boundary_cursor(&update_page);
    assert!(!caught_up);

    // The baseline's cursor resumes at the first commit after its snapshot.
    let resumed = db
        .poll_change_feed(one_commit(baseline.resume_cursor))
        .await
        .unwrap();
    assert_eq!(resumed.blocks.len(), 1);
    assert_eq!(
        resumed.blocks[0].cause.graph_commit_id,
        update_page.blocks[0].cause.graph_commit_id
    );
    assert_eq!(
        resumed.blocks[0].changes[0]
            .after
            .as_ref()
            .unwrap()
            .properties["content"],
        second_range
    );

    let delete_page = db
        .poll_change_feed(one_commit(cursor))
        .await
        .expect("deleting a ranged row must not wedge the feed");
    assert_eq!(delete_page.blocks.len(), 1);
    let changes = &delete_page.blocks[0].changes;
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!(changes[0].id, "ranged");
    assert_eq!(changes[0].op, ChangeOpKind::Delete);
    assert_eq!(
        changes[0].before.as_ref().unwrap().properties["content"],
        second_range
    );
    assert!(changes[0].after.is_none());
    let (cursor, caught_up) = boundary_cursor(&delete_page);
    assert!(!caught_up);

    let later_page = db.poll_change_feed(one_commit(cursor)).await.unwrap();
    assert_eq!(later_page.blocks.len(), 1);
    let changes = &later_page.blocks[0].changes;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].id, "later");
    assert_eq!(
        changes[0].after.as_ref().unwrap().properties["content"],
        serde_json::json!("base64:QQ==")
    );
    let (_, caught_up) = boundary_cursor(&later_page);
    assert!(caught_up);
}

/// Acceptance #7: the cross-branch net diff shares the same comparator, so a
/// same-length Blob-only update on a forked branch must surface through
/// the graph diff too.
#[tokio::test]
async fn cross_branch_diff_detects_same_length_blob_only_update() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, BLOB_DOC_SCHEMA).await.unwrap());
    db.load_with_receipt(
        "main",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:QQ=="}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let main_commit = head_commit_id(uri, None).await;

    db.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .load_with_receipt(
            "feature",
            r#"{"type":"Document","data":{"title":"doc","payload":"base64:Qg=="}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let feature_commit = head_commit_id(uri, Some("feature")).await;

    let change_set = graph_diff(
        &db,
        &main_commit,
        &feature_commit,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    assert!(
        change_set.changes.iter().any(|change| {
            change.type_key() == "node:Document"
                && change.id == "doc"
                && change.op == ChangeOpKind::Update
        }),
        "cross-branch diff dropped the Blob-only update: {:?}",
        change_set.changes
    );
}

/// Two sibling branches forked from the same base each apply a same-length
/// Blob-only update to the same entity. On each branch the update relocates the
/// row to the SAME next fragment id, so the two managed descriptors are
/// byte-identical (`mgd:<frag>:0:0:<len>:0`) even though the payloads differ.
/// Fragment ids are branch-local, so a cross-branch diff must byte-compare
/// managed columns rather than trust equal descriptor identities — otherwise
/// the update is silently dropped. (`cross_branch_diff_detects_same_length_..`
/// above diffs main→feature, where the two fragment ids differ, so it does not
/// exercise this collision.)
#[tokio::test]
async fn cross_branch_diff_detects_same_length_blob_update_between_sibling_branches() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, BLOB_DOC_SCHEMA).await.unwrap());
    db.load_with_receipt(
        "main",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:QQ=="}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();

    db.branch_create("branch-a").await.unwrap();
    db.branch_create("branch-b").await.unwrap();

    // "B" on branch-a and "C" on branch-b: both one byte, both relocate `doc`
    // to the first forked fragment, so the two managed descriptors collide.
    let a = helpers::session(Omnigraph::open(uri).await.unwrap());
    a.load_with_receipt(
        "branch-a",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:Qg=="}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let a_commit = head_commit_id(uri, Some("branch-a")).await;

    let b = helpers::session(Omnigraph::open(uri).await.unwrap());
    b.load_with_receipt(
        "branch-b",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:Qw=="}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let b_commit = head_commit_id(uri, Some("branch-b")).await;

    let left = checked_fingerprint(&db, "branch-a").await;
    let right = checked_fingerprint(&db, "branch-b").await;
    assert_eq!(left.schema_digest, right.schema_digest);
    assert_ne!(left.types[0].content_digest, right.types[0].content_digest);
    assert_ne!(left.graph_digest, right.graph_digest);

    let change_set = graph_diff(&db, &a_commit, &b_commit, &ChangeFeedScope::default())
        .await
        .unwrap();
    assert!(
        change_set.changes.iter().any(|change| {
            change.type_key() == "node:Document"
                && change.id == "doc"
                && change.op == ChangeOpKind::Update
        }),
        "cross-branch diff dropped the sibling-branch Blob update (branch-local \
         fragment-id collision): {:?}",
        change_set.changes
    );
}

/// `LoadMode::Overwrite` restarts Lance fragment ids at 0, so the before image
/// (old fragment 0) and the after image (new fragment 0) collide on a
/// fragment-qualified managed identity even within one lineage — a same-length
/// Blob-only overwrite is silently dropped. The identity must be qualified by
/// the immutable data-file path (a per-file UUID that overwrite never reuses),
/// not the numeric fragment id.
#[tokio::test]
async fn commit_changes_detects_same_length_blob_update_after_overwrite() {
    use omnigraph::changes::{ChangeFeedScope, ChangeOpKind};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, BLOB_DOC_SCHEMA).await.unwrap());
    db.load_with_receipt(
        "main",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:QQ=="}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let overwritten = db
        .load_with_receipt(
            "main",
            r#"{"type":"Document","data":{"title":"doc","payload":"base64:Qg=="}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();

    let page = db
        .commit_changes_page(
            &overwritten.commit.graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        page.block.changes.len(),
        1,
        "same-length Blob update after Overwrite was dropped (fragment-id reuse)"
    );
    let change = &page.block.changes[0];
    assert_eq!(change.id, "doc");
    assert_eq!(change.op, ChangeOpKind::Update);
    assert_eq!(
        change.after.as_ref().unwrap().properties["payload"],
        serde_json::json!("base64:Qg==")
    );
}

/// The durable feed shares the enumerator, so the Overwrite same-length
/// Blob-only update must also survive `poll_change_feed`.
#[tokio::test]
async fn change_feed_detects_same_length_blob_update_after_overwrite() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart, ChangeOpKind};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, BLOB_DOC_SCHEMA).await.unwrap());
    db.load_with_receipt(
        "main",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:QQ=="}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let now = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    let (cursor, _) = boundary_cursor(&now);

    db.load_with_receipt(
        "main",
        r#"{"type":"Document","data":{"title":"doc","payload":"base64:Qg=="}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();

    let page = db
        .poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(cursor)))
        .await
        .unwrap();
    assert_eq!(
        page.blocks.len(),
        1,
        "the feed dropped the Overwrite Blob update"
    );
    let changes = &page.blocks[0].changes;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].id, "doc");
    assert_eq!(changes[0].op, ChangeOpKind::Update);
    assert_eq!(
        changes[0].after.as_ref().unwrap().properties["payload"],
        serde_json::json!("base64:Qg==")
    );
}

/// Candidate pruning must never be applied to an operation
/// that can remove or reuse a logical id. An overwrite that drops one id and
/// changes another is `Operation::Overwrite`, which the classifier rejects, so
/// the enumerator falls back to the exact ordered merge and reports BOTH the
/// delete and the update. A candidate scan of the child's new fragments alone
/// would never see the dropped id, silently losing the delete.
#[tokio::test]
async fn commit_changes_falls_back_for_overwrite_that_removes_an_id() {
    use omnigraph::changes::{ChangeFeedScope, ChangeOpKind};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            "node Doc {\n    slug: String @key\n    body: String?\n}",
        )
        .await
        .unwrap(),
    );
    db.load_with_receipt(
        "main",
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"x\",\"body\":\"a\"}}\n{\"type\":\"Doc\",\"data\":{\"slug\":\"y\",\"body\":\"b\"}}",
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    // Overwrite the whole table: y is dropped and x is changed.
    let overwritten = db
        .load_with_receipt(
            "main",
            "{\"type\":\"Doc\",\"data\":{\"slug\":\"x\",\"body\":\"c\"}}",
            LoadMode::Overwrite,
        )
        .await
        .unwrap();

    let page = db
        .commit_changes_page(
            &overwritten.commit.graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let mut ops: Vec<(String, ChangeOpKind)> = page
        .block
        .changes
        .iter()
        .map(|change| (change.id.clone(), change.op))
        .collect();
    ops.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        ops,
        vec![
            ("x".to_string(), ChangeOpKind::Update),
            ("y".to_string(), ChangeOpKind::Delete),
        ],
        "overwrite must fall back to the exact merge and report the dropped id as a delete"
    );
}

#[tokio::test]
async fn commit_changes_are_exact_ordered_and_bounded() {
    use omnigraph::changes::{ChangeEntityKind, ChangeFeedScope, ChangeOpKind};
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let scope = ChangeFeedScope::default();

    let head_before = snapshot_id(&db, "main").await.unwrap();
    let inserted = db
        .load_with_receipt(
            "main",
            "{\"type\":\"Person\",\"data\":{\"name\":\"feed-C\",\"age\":3}}\n{\"type\":\"Person\",\"data\":{\"name\":\"feed-A\",\"age\":1}}\n{\"type\":\"Person\",\"data\":{\"name\":\"feed-B\",\"age\":2}}",
            LoadMode::Replace,
        )
        .await
        .unwrap();

    // Bounded page: id-ordered inserts with after-images only, cause stated
    // once on the block, continuation carried only by the opaque token.
    let first_page = db
        .commit_changes_page(
            &inserted.commit.graph_commit_id,
            &scope,
            None,
            Some(2),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        first_page.block.cause.graph_commit_id,
        inserted.commit.graph_commit_id
    );
    assert_eq!(
        first_page.block.cause.parent_commit_id.as_deref(),
        Some(head_before.as_str())
    );
    assert_eq!(first_page.block.cause.authored_branch, None, "main");
    assert_eq!(
        first_page
            .block
            .changes
            .iter()
            .map(|change| (change.id.as_str(), change.op))
            .collect::<Vec<_>>(),
        vec![
            ("feed-A", ChangeOpKind::Insert),
            ("feed-B", ChangeOpKind::Insert)
        ]
    );
    assert!(first_page.block.changes.iter().all(|c| c.before.is_none()));
    assert_eq!(
        first_page.block.changes[0]
            .after
            .as_ref()
            .unwrap()
            .properties,
        properties(serde_json::json!({"name": "feed-A", "age": 1}))
    );
    let token = first_page
        .next_page_token
        .expect("a truncated block continues by page token");

    let second_page = db
        .commit_changes_page(
            &inserted.commit.graph_commit_id,
            &scope,
            Some(&token),
            Some(2),
            None,
        )
        .await
        .unwrap();
    assert_eq!(second_page.block.changes.len(), 1);
    assert_eq!(second_page.block.changes[0].id, "feed-C");
    assert_eq!(
        second_page.block.changes[0]
            .after
            .as_ref()
            .unwrap()
            .properties["age"],
        serde_json::json!(3)
    );
    assert!(second_page.next_page_token.is_none());

    // An update carries the exact parent before-image AND child after-image.
    let updated = db
        .mutate_with_receipt(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Bob")], &[("$age", 99)]),
        )
        .await
        .unwrap()
        .commit
        .unwrap();
    let update_page = db
        .commit_changes_page(&updated.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert_eq!(update_page.block.changes.len(), 1);
    let update = &update_page.block.changes[0];
    assert_eq!(update.op, ChangeOpKind::Update);
    assert_eq!(update.id, "Bob");
    assert_eq!(update.entity_type.name, "Person");
    assert_eq!(
        update.before.as_ref().unwrap().properties["age"],
        serde_json::json!(25),
        "an update must carry the exact parent before-image"
    );
    assert_eq!(
        update.after.as_ref().unwrap().properties["age"],
        serde_json::json!(99)
    );

    // A node delete cascades to incident edges: deletes carry before-images
    // only, nodes precede edges, and every edge image carries its endpoints.
    let deleted = db
        .mutate_with_receipt(
            "main",
            MUTATION_QUERIES,
            "remove_person",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap()
        .commit
        .unwrap();
    let delete_page = db
        .commit_changes_page(&deleted.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert!(
        delete_page
            .block
            .changes
            .iter()
            .all(|change| change.op == ChangeOpKind::Delete
                && change.before.is_some()
                && change.after.is_none())
    );
    let kinds: Vec<ChangeEntityKind> = delete_page
        .block
        .changes
        .iter()
        .map(|change| change.kind)
        .collect();
    assert!(
        kinds
            .windows(2)
            .all(|pair| !(pair[0] == ChangeEntityKind::Edge && pair[1] == ChangeEntityKind::Node)),
        "nodes precede edges in the frozen block order: {kinds:?}"
    );
    assert!(kinds.contains(&ChangeEntityKind::Edge));
    for change in &delete_page.block.changes {
        if change.kind == ChangeEntityKind::Edge {
            let endpoints = change
                .before
                .as_ref()
                .unwrap()
                .endpoints
                .as_ref()
                .expect("edge images carry endpoints");
            assert_eq!(endpoints.from, "Alice");
        } else {
            assert!(change.before.as_ref().unwrap().endpoints.is_none());
        }
    }

    // A paged walk over the same commit reproduces the single-page sequence.
    let mut token = None;
    let mut paged = Vec::new();
    loop {
        let page = db
            .commit_changes_page(
                &deleted.graph_commit_id,
                &scope,
                token.as_deref(),
                Some(1),
                None,
            )
            .await
            .unwrap();
        paged.extend(
            page.block
                .changes
                .iter()
                .map(|change| (change.entity_type.name.clone(), change.id.clone())),
        );
        match page.next_page_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    assert_eq!(
        paged,
        delete_page
            .block
            .changes
            .iter()
            .map(|change| (change.entity_type.name.clone(), change.id.clone()))
            .collect::<Vec<_>>()
    );

    // An out-of-scope operation filter yields an empty complete block.
    let insert_only = ChangeFeedScope {
        ops: Some(vec![ChangeOpKind::Insert]),
        ..ChangeFeedScope::default()
    };
    let filtered = db
        .commit_changes_page(&deleted.graph_commit_id, &insert_only, None, None, None)
        .await
        .unwrap();
    assert!(filtered.block.changes.is_empty());
    assert!(filtered.next_page_token.is_none());

    // An empty load still publishes a lineage commit; its block is empty.
    let empty = db
        .load_with_receipt("main", "", LoadMode::Replace)
        .await
        .unwrap();
    let empty_page = db
        .commit_changes_page(&empty.commit.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert!(empty_page.block.changes.is_empty());
    assert!(empty_page.next_page_token.is_none());

    // Reclaiming a pinned participant turns the commit into a typed gap.
    reclaim_person_history(&db).await;
    let gap = db
        .commit_changes_page(&inserted.commit.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap_err();
    match gap {
        OmniError::ChangeFeedGap {
            first_unreadable_commit_id,
            cursor,
        } => {
            assert_eq!(first_unreadable_commit_id, inserted.commit.graph_commit_id);
            // A finite commit diff carries no durable feed cursor; recovery is
            // the baseline handshake.
            assert_eq!(cursor, None, "finite gap must not carry a feed cursor");
        }
        other => panic!("expected a typed change feed gap, got: {other:?}"),
    }
}

#[tokio::test]
async fn commit_changes_use_the_commit_era_physical_schema() {
    use omnigraph::changes::ChangeFeedScope;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            r#"
node Document {
    title: String @key
    payload: String?
}
"#,
        )
        .await
        .unwrap(),
    );
    let scope = ChangeFeedScope::default();
    let old_commit = db
        .load_with_receipt(
            "main",
            r#"{"type":"Document","data":{"title":"old","payload":"keep"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();

    db.apply_schema(
        r#"
node Article @rename_from("Document") {
    title: String @key
    payload: String?
}
"#,
    )
    .await
    .unwrap();
    // A pure rename moves no table state: the schema commit is an empty block.
    let rename_commit = head_commit_id(uri, None).await;
    assert_ne!(rename_commit, old_commit.commit.graph_commit_id);
    let rename_page = db
        .commit_changes_page(&rename_commit, &scope, None, None, None)
        .await
        .unwrap();
    assert!(rename_page.block.changes.is_empty());

    let new_commit = db
        .load_with_receipt(
            "main",
            r#"{"type":"Article","data":{"title":"new","payload":"x"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();

    // The retained commit decodes with its commit-era schema and name…
    let old_page = db
        .commit_changes_page(&old_commit.commit.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert_eq!(old_page.block.changes.len(), 1);
    assert_eq!(old_page.block.changes[0].entity_type.name, "Document");
    assert_eq!(
        old_page.block.changes[0].after.as_ref().unwrap().properties,
        properties(serde_json::json!({"title": "old", "payload": "keep"}))
    );

    // …while the opaque type identity is rename-stable across both eras.
    let new_page = db
        .commit_changes_page(&new_commit.commit.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert_eq!(new_page.block.changes[0].entity_type.name, "Article");
    assert_eq!(
        old_page.block.changes[0].entity_type.id, new_page.block.changes[0].entity_type.id,
        "a supported rename preserves the opaque graph type identity"
    );
}

#[tokio::test]
async fn commit_changes_suppress_unchanged_blob_rows_and_physical_only_commits() {
    use omnigraph::changes::ChangeFeedScope;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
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
        .unwrap(),
    );
    let scope = ChangeFeedScope::default();
    db.load_with_receipt(
        "main",
        concat!(
            r#"{"type":"Document","data":{"title":"a","note":"one","payload":"base64:QQ=="}}"#,
            "\n",
            r#"{"type":"Document","data":{"title":"b","note":"two","payload":"base64:Qg=="}}"#,
        ),
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // A scalar-only update to one row: the sibling row's Blob descriptor is
    // untouched, so the page holds exactly one change whose after-image still
    // carries the stored payload, and the unchanged sibling never surfaces.
    let updated = db
        .load_with_receipt(
            "main",
            r#"{"type":"Document","data":{"title":"a","note":"revised","payload":"base64:QQ=="}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let page = db
        .commit_changes_page(&updated.commit.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        page.block
            .changes
            .iter()
            .map(|change| (change.id.as_str(), change.op))
            .collect::<Vec<_>>(),
        vec![("a", omnigraph::changes::ChangeOpKind::Update)],
        "an unchanged sibling row must not surface as a change"
    );
    assert_eq!(
        page.block.changes[0].after.as_ref().unwrap().properties,
        properties(serde_json::json!({
            "title": "a",
            "note": "revised",
            "payload": "base64:QQ==",
        }))
    );
    assert_eq!(
        page.block.changes[0].before.as_ref().unwrap().properties["note"],
        serde_json::json!("one")
    );

    // Compaction rewrites the Blob table and moves every descriptor without
    // touching logical rows. The moved descriptors force the payload
    // tie-break, which must classify every row as unchanged: the maintenance
    // commit is an empty block, not a phantom full-table update.
    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    assert!(
        stats
            .iter()
            .any(|table| table.fragments_removed > 0 && table.committed()),
        "the fixture must actually compact so descriptors move"
    );
    let optimize_commit = head_commit_id(uri, None).await;
    assert_ne!(optimize_commit, updated.commit.graph_commit_id);
    let physical_only = db
        .commit_changes_page(&optimize_commit, &scope, None, None, None)
        .await
        .unwrap();
    assert!(
        physical_only.block.changes.is_empty(),
        "a physical-only commit is an empty block: {:?}",
        physical_only.block.changes
    );
    assert!(physical_only.next_page_token.is_none());

    // At a full page a relocated value may be equal or a Blob-only edit.
    // Only the latter permits a continuation. Neither case should build
    // the second row's images while looking for the next change.
    for (note, payload, more) in [
        ("next", "base64:Qg==", false),
        ("last", "base64:Qw==", true),
    ] {
        let rows = [
            serde_json::json!({"type":"Document","data":{"title":"a","note":note,"payload":"base64:QQ=="}}),
            serde_json::json!({"type":"Document","data":{"title":"b","note":"two","payload":payload}}),
        ].map(|row|row.to_string()).join("
");
        let receipt = db
            .load_with_receipt("main", &rows, LoadMode::Replace)
            .await
            .unwrap();
        let id = &receipt.commit.graph_commit_id;
        let probes = MergeWriteProbes::default();
        let first = with_merge_write_probes(
            probes.clone(),
            db.commit_changes_page(id, &scope, None, Some(1), None),
        )
        .await
        .unwrap();
        assert_eq!(first.block.changes.len(), 1);
        assert_eq!(first.block.changes[0].id, "a");
        assert_eq!(first.next_page_token.is_some(), more);
        // Two images of a, two reads to compare b.
        assert_eq!(probes.blob_payload_read_calls(), 4);
        if let Some(token) = first.next_page_token {
            let last = db
                .commit_changes_page(id, &scope, Some(&token), Some(1), None)
                .await
                .unwrap();
            assert_eq!(last.block.changes.len(), 1);
            assert_eq!(last.block.changes[0].id, "b");
            assert_eq!(
                last.block.changes[0].after.as_ref().unwrap().properties["payload"],
                payload
            );
            assert!(last.next_page_token.is_none());
        }
    }
}

/// A one-row update whose before-images come from a parent fragment that also
/// holds a row wider than the ordered-scan sort cap. The candidate path walks
/// that whole fragment in id order; sorting its complete rows failed with
/// `ordered_scan_input_batch_bytes` although the wide row is untouched. The
/// diff and the feed must both read the commit, carrying one update.
#[tokio::test]
async fn commit_changes_and_feed_read_past_a_row_wider_than_the_sort_cap_issue_705() {
    use crate::helpers::wide_rows::*;
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedScope, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let main = init_wide_row_graph(&dir, WIDE_PAYLOAD_BYTES).await;
    let loaded = head_commit_id(dir.path().to_str().unwrap(), None).await;
    let updated = main
        .mutate_with_receipt(
            "main",
            WIDE_ROW_SET_PAYLOAD,
            "set_payload",
            &mixed_params(&[("$key", "small-1"), ("$payload", "edited")], &[]),
        )
        .await
        .unwrap()
        .commit
        .expect("the update publishes one commit")
        .graph_commit_id;

    let page = main
        .commit_changes_page(&updated, &ChangeFeedScope::default(), None, None, None)
        .await
        .expect("a commit beside a wide row must be readable");
    assert_eq!(
        page.block
            .changes
            .iter()
            .map(|change| (change.id.as_str(), change.op))
            .collect::<Vec<_>>(),
        vec![("small-1", omnigraph::changes::ChangeOpKind::Update)]
    );
    let change = &page.block.changes[0];
    assert_eq!(
        change.before.as_ref().unwrap().properties["payload"],
        serde_json::json!("tiny")
    );
    assert_eq!(
        change.after.as_ref().unwrap().properties["payload"],
        serde_json::json!("edited")
    );

    let feed = main
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(loaded)),
        ))
        .await
        .expect("the feed must cross a commit beside a wide row");
    assert_eq!(feed.blocks.len(), 1);
    assert_eq!(feed.blocks[0].cause.graph_commit_id, updated);
    assert_eq!(feed.blocks[0].changes.len(), 1);
    assert_eq!(feed.blocks[0].changes[0].id, "small-1");
}

/// The production shape: no row is near the sort cap, yet a full
/// ordered walk of one fragment of ordinary rows failed. Lance's
/// byte-targeted scan slices a decoded batch without copying and re-slices
/// the tail until a one-row slice reaches the sort, whose hard cap measures
/// the whole shared parent buffer. A compaction commit takes the exact full
/// walk of both versions and must read as an empty block.
#[tokio::test]
async fn physical_only_commit_over_a_large_fragment_reads_as_empty_issue_705() {
    use crate::helpers::wide_rows::*;
    use omnigraph::changes::ChangeFeedScope;

    let dir = tempfile::tempdir().unwrap();
    let main = init_sliced_parent_graph(&dir).await;
    main.load(
        "main",
        r#"{"type":"Doc","data":{"key":"row-tail","payload":"tail"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let stats = main
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    assert!(
        stats
            .iter()
            .any(|table| table.fragments_removed > 0 && table.committed()),
        "the fixture must actually compact: {stats:?}"
    );
    let optimize_commit = head_commit_id(dir.path().to_str().unwrap(), None).await;

    let page = main
        .commit_changes_page(
            &optimize_commit,
            &ChangeFeedScope::default(),
            None,
            None,
            None,
        )
        .await
        .expect("a compaction over ordinary rows must be readable");
    assert!(
        page.block.changes.is_empty(),
        "a physical-only commit is an empty block: {:?}",
        page.block.changes
    );
    assert!(page.next_page_token.is_none());
}

#[tokio::test]
async fn commit_changes_update_carries_exact_before_and_after_images_including_null_vs_empty() {
    use omnigraph::changes::{ChangeEntityKind, ChangeFeedScope, ChangeOpKind};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            r#"
node Note {
    slug: String @key
    body: String?
}

edge Refs: Note -> Note {
    label: String?
}
"#,
        )
        .await
        .unwrap(),
    );
    let scope = ChangeFeedScope::default();
    db.load_with_receipt(
        "main",
        concat!(
            r#"{"type":"Note","data":{"slug":"note-a","body":""}}"#,
            "\n",
            r#"{"type":"Note","data":{"slug":"note-b"}}"#,
            "\n",
            r#"{"type":"Note","data":{"slug":"note-c","body":"same"}}"#,
            "\n",
            r#"{"edge":"Refs","id":"ref-1","from":"note-a","to":"note-b","data":{"label":"old"}}"#,
        ),
        LoadMode::Replace,
    )
    .await
    .unwrap();

    let second = db
        .load_with_receipt(
            "main",
            concat!(
                r#"{"type":"Note","data":{"slug":"note-a"}}"#,
                "\n",
                r#"{"type":"Note","data":{"slug":"note-b","body":"x"}}"#,
                "\n",
                r#"{"type":"Note","data":{"slug":"note-c","body":"same"}}"#,
                "\n",
                r#"{"edge":"Refs","id":"ref-1","from":"note-a","to":"note-b","data":{"label":"new"}}"#,
            ),
            LoadMode::Replace,
        )
        .await
        .unwrap();

    let page = db
        .commit_changes_page(&second.commit.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    let summary: Vec<(ChangeEntityKind, &str, ChangeOpKind)> = page
        .block
        .changes
        .iter()
        .map(|change| (change.kind, change.id.as_str(), change.op))
        .collect();
    assert_eq!(
        summary
            .iter()
            .filter(|(kind, _, _)| *kind == ChangeEntityKind::Node)
            .map(|(_, id, op)| (*id, *op))
            .collect::<Vec<_>>(),
        vec![
            ("note-a", ChangeOpKind::Update),
            ("note-b", ChangeOpKind::Update)
        ],
        "the identical re-load of note-c is a physical no-op and must not surface: {summary:?}"
    );

    let note_a = &page.block.changes[0];
    assert_eq!(
        note_a.before.as_ref().unwrap().properties["body"],
        serde_json::json!(""),
        "a valid empty string is not null"
    );
    assert_eq!(
        note_a.after.as_ref().unwrap().properties["body"],
        serde_json::Value::Null,
        "a null cell keeps its key in a change image: absent means outside that commit's schema"
    );
    let note_b = &page.block.changes[1];
    assert_eq!(
        note_b.before.as_ref().unwrap().properties["body"],
        serde_json::Value::Null
    );
    assert_eq!(
        note_b.after.as_ref().unwrap().properties["body"],
        serde_json::json!("x")
    );

    let edge = page
        .block
        .changes
        .iter()
        .find(|change| change.kind == ChangeEntityKind::Edge)
        .expect("the edge label change must surface");
    assert_eq!(edge.op, ChangeOpKind::Update);
    for image in [edge.before.as_ref().unwrap(), edge.after.as_ref().unwrap()] {
        let endpoints = image
            .endpoints
            .as_ref()
            .expect("edge images carry endpoints");
        assert_eq!(endpoints.from, "note-a");
        assert_eq!(endpoints.to, "note-b");
    }
    assert_eq!(
        edge.before.as_ref().unwrap().properties["label"],
        serde_json::json!("old")
    );
    assert_eq!(
        edge.after.as_ref().unwrap().properties["label"],
        serde_json::json!("new")
    );
}

#[tokio::test]
async fn commit_changes_reject_parentless_genesis() {
    use omnigraph::changes::ChangeFeedScope;
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let genesis = db
        .list_commits(Some("main"))
        .await
        .unwrap()
        .into_iter()
        .last()
        .unwrap();
    assert!(genesis.parent_commit_id.is_none(), "fixture sanity");
    let err = db
        .commit_changes_page(
            &genesis.graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
    match err {
        OmniError::CommitHasNoParent { graph_commit_id } => {
            assert_eq!(graph_commit_id, genesis.graph_commit_id)
        }
        other => panic!("expected the typed parentless refusal, got: {other:?}"),
    }
}

#[tokio::test]
async fn commit_changes_page_token_rejections_are_typed() {
    use omnigraph::changes::{ChangeFeedScope, ChangeOpKind};
    use omnigraph::error::OmniError;

    fn assert_rejected(err: OmniError, expected_fragment: &str) {
        match err {
            OmniError::ChangeCursorRejected { reason } => assert!(
                reason.contains(expected_fragment),
                "reason '{reason}' should mention '{expected_fragment}'"
            ),
            other => panic!("expected a typed continuation rejection, got: {other:?}"),
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let scope = ChangeFeedScope::default();
    let inserted = db
        .load_with_receipt(
            "main",
            "{\"type\":\"Person\",\"data\":{\"name\":\"t-A\",\"age\":1}}\n{\"type\":\"Person\",\"data\":{\"name\":\"t-B\",\"age\":2}}",
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let commit_id = inserted.commit.graph_commit_id.clone();
    let page = db
        .commit_changes_page(&commit_id, &scope, None, Some(1), None)
        .await
        .unwrap();
    let token = page.next_page_token.expect("truncated page");

    // Garbage and tampered tokens.
    assert_rejected(
        db.commit_changes_page(&commit_id, &scope, Some("not-a-token"), None, None)
            .await
            .unwrap_err(),
        "encoding",
    );
    let mut tampered = token.clone().into_bytes();
    tampered[4] = if tampered[4] == b'A' { b'B' } else { b'A' };
    let tampered = String::from_utf8(tampered).unwrap();
    assert_rejected(
        db.commit_changes_page(&commit_id, &scope, Some(&tampered), None, None)
            .await
            .unwrap_err(),
        "commit changes page token",
    );

    // A different commit of the same graph.
    let other = db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"t-C","age":3}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    assert_rejected(
        db.commit_changes_page(
            &other.commit.graph_commit_id,
            &scope,
            Some(&token),
            None,
            None,
        )
        .await
        .unwrap_err(),
        "does not match this graph and commit",
    );

    // A different filter scope than the one the token was minted under.
    let insert_only = ChangeFeedScope {
        ops: Some(vec![ChangeOpKind::Insert]),
        ..ChangeFeedScope::default()
    };
    assert_rejected(
        db.commit_changes_page(&commit_id, &insert_only, Some(&token), None, None)
            .await
            .unwrap_err(),
        "different filter scope",
    );

    // A different graph entirely.
    let other_dir = tempfile::tempdir().unwrap();
    let other_db = init_and_load(&other_dir).await;
    let foreign = other_db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"t-A","age":1}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    assert_rejected(
        other_db
            .commit_changes_page(
                &foreign.commit.graph_commit_id,
                &scope,
                Some(&token),
                None,
                None,
            )
            .await
            .unwrap_err(),
        "does not match this graph and commit",
    );

    // Limit validation: zero is malformed, above the ceiling is a typed
    // resource limit.
    assert!(
        db.commit_changes_page(&commit_id, &scope, None, Some(0), None)
            .await
            .is_err()
    );
    match db
        .commit_changes_page(&commit_id, &scope, None, Some(8_193), None)
        .await
        .unwrap_err()
    {
        OmniError::ResourceLimitExceeded { resource, .. } => {
            assert_eq!(resource, "commit_changes_page_changes")
        }
        other => panic!("expected a typed resource limit, got: {other:?}"),
    }
}

#[tokio::test]
async fn commit_changes_refuse_unprovable_schema_boundary() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedScope, ChangeFeedStart};
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            r#"
node Person {
    name: String @key
    age: I32?
}

node Ghost {
    name: String @key
}
"#,
        )
        .await
        .unwrap(),
    );
    let scope = ChangeFeedScope::default();
    db.load_with_receipt(
        "main",
        "{\"type\":\"Person\",\"data\":{\"name\":\"Alice\",\"age\":30}}\n\
         {\"type\":\"Person\",\"data\":{\"name\":\"Carol\",\"age\":50}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // (a) A property add changes the table's user schema (metadata-only, no
    // row rewritten): the two pinned endpoints of the schema-apply commit no
    // longer share one user schema.
    db.apply_schema(
        r#"
node Person {
    name: String @key
    age: I32?
    note: String?
    attachment: Blob?
}

node Ghost {
    name: String @key
}
"#,
    )
    .await
    .unwrap();
    let add_commit = head_commit_id(uri, None).await;
    match db
        .commit_changes_page(&add_commit, &scope, None, None, None)
        .await
        .unwrap_err()
    {
        OmniError::ChangeSchemaBoundary { type_name, .. } => assert_eq!(type_name, "Person"),
        other => panic!("expected a typed schema boundary, got: {other:?}"),
    }
    // A graph diff whose endpoints straddle the apply refuses the same way:
    // the gate compares the two endpoints, whatever lies between them.
    let add_parent = db
        .get_commit(&add_commit)
        .await
        .unwrap()
        .parent_commit_id
        .unwrap();
    match db
        .diff_page(&omnigraph::changes::GraphDiffRequest {
            sides: omnigraph::changes::GraphDiffSides::Between {
                from: add_parent,
                to: "main".to_string(),
            },
            scope: scope.clone(),
            page_token: None,
            max_changes: None,
            max_bytes: None,
        })
        .await
        .unwrap_err()
    {
        OmniError::ChangeSchemaBoundary { type_name, .. } => assert_eq!(type_name, "Person"),
        other => panic!("expected the graph diff's typed schema boundary, got: {other:?}"),
    }

    // The add kept every data file: the fragment holding Alice and Carol
    // physically lacks `note` and `attachment`, and Lance reads both as null
    // there; a null Blob names no data file. Later commits name only the rows
    // they wrote, with exact images whose before side is read from that
    // fragment, and the net diff since the add is exactly those rows, never
    // every row of a fragment that lacks the added columns.
    let after_add = snapshot_id(&db, "main").await.unwrap();
    db.load_with_receipt(
        "main",
        r#"{"type":"Person","data":{"name":"Bob","age":40,"attachment":"base64:Ym9i"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let writes = r#"
query set_note($name: String, $note: String) {
    update Person set { note: $note } where name = $name
}

query set_attachment($name: String, $attachment: Blob) {
    update Person set { attachment: $attachment } where name = $name
}
"#;
    let set_note = db
        .mutate_with_receipt(
            "main",
            writes,
            "set_note",
            &params(&[("$name", "Alice"), ("$note", "hello")]),
        )
        .await
        .unwrap()
        .commit
        .expect("the update publishes");
    db.mutate_with_receipt(
        "main",
        writes,
        "set_attachment",
        &params(&[("$name", "Carol"), ("$attachment", "base64:Y2Fyb2w=")]),
    )
    .await
    .unwrap();
    type Images = Option<(serde_json::Value, serde_json::Value)>;
    let images = |change: &omnigraph::changes::GraphEntityChange| -> (String, _, Images, Images) {
        let note_and_attachment = |image: Option<&omnigraph::changes::EntityImage>| {
            image.map(|image| {
                (
                    image.properties["note"].clone(),
                    image.properties["attachment"].clone(),
                )
            })
        };
        (
            change.id.clone(),
            change.op,
            note_and_attachment(change.before.as_ref()),
            note_and_attachment(change.after.as_ref()),
        )
    };
    let null = serde_json::Value::Null;
    let alice = (
        "Alice".to_string(),
        omnigraph::changes::ChangeOpKind::Update,
        Some((null.clone(), null.clone())),
        Some((serde_json::json!("hello"), null.clone())),
    );
    let page = db
        .commit_changes_page(&set_note.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        page.block.changes.iter().map(images).collect::<Vec<_>>(),
        std::slice::from_ref(&alice)
    );
    let feed = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(add_commit.clone())),
        ))
        .await
        .unwrap();
    assert_eq!(
        feed.blocks
            .iter()
            .flat_map(|block| &block.changes)
            .map(images)
            .collect::<Vec<_>>(),
        [
            (
                "Bob".to_string(),
                omnigraph::changes::ChangeOpKind::Insert,
                None,
                Some((null.clone(), serde_json::json!("base64:Ym9i"))),
            ),
            alice,
            (
                "Carol".to_string(),
                omnigraph::changes::ChangeOpKind::Update,
                Some((null.clone(), null.clone())),
                Some((null.clone(), serde_json::json!("base64:Y2Fyb2w="))),
            ),
        ]
    );
    let since_add = diff_since_branch(&db, "main", after_add, &ChangeFeedScope::default())
        .await
        .unwrap();
    assert_eq!(
        change_tuples(&since_add),
        [
            (
                "node:Person".to_string(),
                "Alice".to_string(),
                ChangeOpKind::Update
            ),
            (
                "node:Person".to_string(),
                "Bob".to_string(),
                ChangeOpKind::Insert
            ),
            (
                "node:Person".to_string(),
                "Carol".to_string(),
                ChangeOpKind::Update
            ),
        ]
    );

    // (b) Dropping a type that still holds data is schema evolution with data
    // present — refused, never synthesized into entity deletes.
    db.apply_schema(
        r#"
node Ghost {
    name: String @key
}
"#,
    )
    .await
    .unwrap();
    let drop_commit = head_commit_id(uri, None).await;
    match db
        .commit_changes_page(&drop_commit, &scope, None, None, None)
        .await
        .unwrap_err()
    {
        OmniError::ChangeSchemaBoundary { type_name, .. } => assert_eq!(type_name, "Person"),
        other => panic!("expected a typed schema boundary, got: {other:?}"),
    }

    // (c) Dropping an EMPTY type emits nothing and is not a boundary.
    db.apply_schema(
        r#"
node Anchor {
    name: String @key
}
"#,
    )
    .await
    .unwrap();
    let empty_drop_commit = head_commit_id(uri, None).await;
    let page = db
        .commit_changes_page(&empty_drop_commit, &scope, None, None, None)
        .await
        .unwrap();
    assert!(page.block.changes.is_empty());
}

// ─── Durable change feed ───────────────────────────────────────────────────

fn feed_request(
    branch: Option<&str>,
    position: omnigraph::changes::ChangeFeedPosition,
) -> omnigraph::changes::ChangeFeedRequest {
    omnigraph::changes::ChangeFeedRequest {
        branch: branch.map(str::to_string),
        position,
        scope: omnigraph::changes::ChangeFeedScope::default(),
        max_changes: None,
        max_bytes: None,
        max_commits: None,
    }
}

fn boundary_cursor(page: &omnigraph::changes::ChangeFeedPage) -> (String, bool) {
    match &page.continuation {
        omnigraph::changes::ChangeFeedContinuation::AtBlockBoundary { cursor, caught_up } => {
            (cursor.clone(), *caught_up)
        }
        other => panic!("expected a block-boundary continuation, got {other:?}"),
    }
}

/// A handle that already polled must FOLLOW commits made through a DIFFERENT
/// handle. The warm live-read refresh sees the new durable head; a state-only
/// refresh (taken whenever the head row merely exists) would pair that new
/// head with a stale lineage projection, and every later poll on this handle
/// would fail with a missing-commit error and never self-heal. The refresh
/// must re-read lineage whenever the durable head is a commit the projection
/// does not contain.
#[tokio::test]
async fn change_feed_poll_follows_commits_from_another_handle() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db_a = Omnigraph::init(uri, "node Person {\n    name: String @key\n}\n")
        .await
        .unwrap();
    let now = db_a
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    let (cursor, _) = boundary_cursor(&now);

    let db_b = helpers::session(Omnigraph::open(uri).await.unwrap());
    db_b.load(
        "main",
        r#"{"type":"Person","data":{"name":"from-b"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();

    let page = db_a
        .poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(cursor)))
        .await
        .expect("a warm handle must follow another handle's commit");
    assert_eq!(page.blocks.len(), 1, "the foreign commit is one block");
    assert_eq!(page.blocks[0].changes.len(), 1);
    assert_eq!(page.blocks[0].changes[0].id, "from-b");
    let (cursor, caught_up) = boundary_cursor(&page);
    assert!(caught_up);
    // The projection now contains the foreign head, so the next poll stays
    // healthy rather than repeating a missing-commit failure.
    let again = db_a
        .poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(cursor)))
        .await
        .unwrap();
    assert!(again.blocks.is_empty());
}

/// Once the poll-wide BYTE budget is exhausted, the page ends at the block
/// boundary: the solo-oversized forward-progress rule admits ONE over-budget
/// change per PAGE, not one per commit. Each of the three commits here carries
/// a change larger than the 1-byte budget, so each poll delivers exactly one
/// solo block and the backlog drains across three polls.
#[tokio::test]
async fn change_feed_byte_budget_admits_one_solo_oversized_change_per_page() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(uri, "node Person {\n    name: String @key\n}\n")
            .await
            .unwrap(),
    );
    let now = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    let (mut cursor, _) = boundary_cursor(&now);
    for row in 0..3 {
        db.load(
            "main",
            &format!(r#"{{"type":"Person","data":{{"name":"solo-{row}"}}}}"#),
            LoadMode::Replace,
        )
        .await
        .unwrap();
    }

    for expected in ["solo-0", "solo-1", "solo-2"] {
        let mut request = feed_request(None, ChangeFeedPosition::Cursor(cursor.clone()));
        request.max_bytes = Some(1);
        let page = db.poll_change_feed(request).await.unwrap();
        assert_eq!(
            page.blocks.len(),
            1,
            "an exhausted byte budget must stop at the block boundary instead \
             of force-emitting one oversized change per remaining commit"
        );
        assert_eq!(page.blocks[0].changes.len(), 1);
        assert_eq!(page.blocks[0].changes[0].id, expected);
        let (next, caught_up) = boundary_cursor(&page);
        assert_eq!(caught_up, expected == "solo-2");
        cursor = next;
    }
}

/// A positive byte remainder is still page-wide state. After the first commit
/// consumes almost all of the budget, the next commit may not treat itself as
/// the page's first change and claim another solo-oversized exception.
#[tokio::test]
async fn change_feed_byte_budget_does_not_reset_solo_exception_per_commit() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedScope, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(uri, "node Person {\n    name: String @key\n}")
            .await
            .unwrap(),
    );
    let now = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    let (cursor, _) = boundary_cursor(&now);

    let first = db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"budget-first"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let second = db
        .load_with_receipt(
            "main",
            &format!(
                r#"{{"type":"Person","data":{{"name":"budget-second-{}"}}}}"#,
                "x".repeat(512)
            ),
            LoadMode::Replace,
        )
        .await
        .unwrap();

    let first_change = db
        .commit_changes_page(
            &first.commit.graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap()
        .block
        .changes
        .remove(0);
    let first_bytes = u64::try_from(serde_json::to_vec(&first_change).unwrap().len()).unwrap();

    let mut request = feed_request(None, ChangeFeedPosition::Cursor(cursor));
    request.max_bytes = Some(first_bytes + 1);
    let page = db.poll_change_feed(request).await.unwrap();
    assert_eq!(
        page.blocks
            .iter()
            .map(|block| block.cause.graph_commit_id.as_str())
            .collect::<Vec<_>>(),
        vec![first.commit.graph_commit_id.as_str()],
        "the second commit must wait for a fresh page even though one byte remains"
    );
    let (cursor, caught_up) = boundary_cursor(&page);
    assert!(!caught_up);

    let resumed = db
        .poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(cursor)))
        .await
        .unwrap();
    assert_eq!(resumed.blocks.len(), 1);
    assert_eq!(
        resumed.blocks[0].cause.graph_commit_id,
        second.commit.graph_commit_id
    );
}

#[tokio::test]
async fn change_feed_advances_only_at_block_boundaries_and_pins_the_cut() {
    use omnigraph::changes::{ChangeFeedContinuation, ChangeFeedPosition, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    // `Now` captures the head and returns a caught-up cursor with no replay.
    let now_page = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    assert!(now_page.blocks.is_empty());
    let (c0, caught_up) = boundary_cursor(&now_page);
    assert!(caught_up);

    let commit_a = db
        .load_with_receipt(
            "main",
            "{\"type\":\"Person\",\"data\":{\"name\":\"fa-1\",\"age\":1}}\n{\"type\":\"Person\",\"data\":{\"name\":\"fa-2\",\"age\":2}}\n{\"type\":\"Person\",\"data\":{\"name\":\"fa-3\",\"age\":3}}",
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let commit_b = db
        .load_with_receipt(
            "main",
            "{\"type\":\"Person\",\"data\":{\"name\":\"fb-1\",\"age\":4}}\n{\"type\":\"Person\",\"data\":{\"name\":\"fb-2\",\"age\":5}}",
            LoadMode::Replace,
        )
        .await
        .unwrap();

    // A row budget smaller than the first block ends the page MID-BLOCK: the
    // partial block rides with its cause and only a page token continues it —
    // no durable cursor exists, so a partial block cannot be checkpointed.
    let mut small = feed_request(None, ChangeFeedPosition::Cursor(c0.clone()));
    small.max_changes = Some(2);
    let first = db.poll_change_feed(small).await.unwrap();
    assert_eq!(first.blocks.len(), 1);
    assert_eq!(
        first.blocks[0].cause.graph_commit_id,
        commit_a.commit.graph_commit_id
    );
    assert_eq!(
        first.blocks[0]
            .changes
            .iter()
            .map(|change| change.id.as_str())
            .collect::<Vec<_>>(),
        vec!["fa-1", "fa-2"]
    );
    let page_token = match &first.continuation {
        ChangeFeedContinuation::MidBlock { page_token } => page_token.clone(),
        other => panic!("expected a mid-block continuation, got {other:?}"),
    };

    // A commit landing after the poll began stays outside its captured cut.
    let commit_c = db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"fc-1","age":6}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();

    let resumed = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::PageToken(page_token),
        ))
        .await
        .unwrap();
    assert_eq!(
        resumed
            .blocks
            .iter()
            .map(|block| block.cause.graph_commit_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            commit_a.commit.graph_commit_id.as_str(),
            commit_b.commit.graph_commit_id.as_str(),
        ],
        "the resumed page repeats the split block's cause and excludes the post-cut commit"
    );
    assert_eq!(
        resumed.blocks[0]
            .changes
            .iter()
            .map(|change| change.id.as_str())
            .collect::<Vec<_>>(),
        vec!["fa-3"]
    );
    let (c1, caught_up) = boundary_cursor(&resumed);
    assert!(
        !caught_up,
        "the token's cut was reached, but the live head has already moved past it"
    );

    // The next poll captures a fresh head and yields exactly the new commit.
    let next = db
        .poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(c1)))
        .await
        .unwrap();
    assert_eq!(next.blocks.len(), 1);
    assert_eq!(
        next.blocks[0].cause.graph_commit_id,
        commit_c.commit.graph_commit_id
    );
    let (_, caught_up) = boundary_cursor(&next);
    assert!(caught_up);
}

#[tokio::test]
async fn change_feed_start_modes_now_aftercommit_beginning() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    let extra = db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"Late","age":9}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();

    // Beginning replays the whole first-parent history in order.
    let beginning = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Beginning),
        ))
        .await
        .unwrap();
    let (_, caught_up) = boundary_cursor(&beginning);
    assert!(caught_up);
    assert!(
        beginning
            .blocks
            .iter()
            .any(|block| block.changes.iter().any(|change| change.id == "Alice")),
        "the fixture load block replays from the beginning"
    );
    let late_position = beginning
        .blocks
        .iter()
        .position(|block| block.cause.graph_commit_id == extra.commit.graph_commit_id)
        .expect("the late commit is on the chain");
    assert_eq!(late_position, beginning.blocks.len() - 1, "oldest first");

    // AfterCommit begins exactly after a chain commit; an off-chain id is a
    // typed rejection.
    let fixture_load_commit = beginning
        .blocks
        .iter()
        .find(|block| block.changes.iter().any(|change| change.id == "Alice"))
        .unwrap()
        .cause
        .graph_commit_id
        .clone();
    let after = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(fixture_load_commit.clone())),
        ))
        .await
        .unwrap();
    assert!(
        after
            .blocks
            .iter()
            .all(|block| block.cause.graph_commit_id != fixture_load_commit)
    );
    assert!(
        after
            .blocks
            .iter()
            .any(|block| block.cause.graph_commit_id == extra.commit.graph_commit_id)
    );
    let err = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit("no-such-commit".into())),
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, OmniError::ChangeCursorRejected { .. }));

    // A named branch inherits main history: Beginning includes the inherited
    // block with its ORIGINAL cause, and the branch-owned block names the
    // branch.
    db.branch_create("feature").await.unwrap();
    let feature_handle = Omnigraph::open(uri).await.unwrap();
    drop(feature_handle);
    let feature_db = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &feature_db,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "FeatureOnly")], &[("$age", 1)]),
    )
    .await
    .unwrap();
    let feature_feed = feature_db
        .poll_change_feed(feed_request(
            Some("feature"),
            ChangeFeedPosition::Start(ChangeFeedStart::Beginning),
        ))
        .await
        .unwrap();
    let inherited = feature_feed
        .blocks
        .iter()
        .find(|block| block.cause.graph_commit_id == fixture_load_commit)
        .expect("inherited main history rides the feature chain");
    assert_eq!(
        inherited.cause.authored_branch, None,
        "an inherited commit keeps its original cause"
    );
    let owned = feature_feed
        .blocks
        .iter()
        .find(|block| {
            block
                .changes
                .iter()
                .any(|change| change.id == "FeatureOnly")
        })
        .expect("the branch-owned commit is on the chain");
    assert_eq!(owned.cause.authored_branch.as_deref(), Some("feature"));
}

#[tokio::test]
async fn change_feed_merge_commit_is_first_parent_relative_with_merged_parent_on_cause() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    main.ensure_indices_as(None).await.unwrap();
    let pre_merge_head = snapshot_id(&main, "main").await.unwrap();

    main.branch_create("side").await.unwrap();
    let side = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &side,
        "side",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Merged")], &[("$age", 7)]),
    )
    .await
    .unwrap();
    // Diverge main so the merge is a true three-way merge commit rather than
    // a fast-forward adoption.
    mutate_main(
        &main,
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Bob")], &[("$age", 41)]),
    )
    .await
    .unwrap();
    let outcome = main.branch_merge("side", "main").await.unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::Merged);

    let feed = main
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(
                pre_merge_head.as_str().to_string(),
            )),
        ))
        .await
        .unwrap();
    let merge_block = feed
        .blocks
        .iter()
        .find(|block| block.cause.merged_parent_commit_id.is_some())
        .expect("the merge commit carries its merged parent for DAG-aware callers");
    let divergence_block = feed
        .blocks
        .iter()
        .find(|block| block.cause.merged_parent_commit_id.is_none())
        .expect("main's own divergence commit rides the chain");
    assert_eq!(
        merge_block.cause.parent_commit_id.as_deref(),
        Some(divergence_block.cause.graph_commit_id.as_str()),
        "the merge block is first-parent relative to main's own head"
    );
    assert!(
        merge_block
            .changes
            .iter()
            .any(|change| change.id == "Merged"),
        "the merge's first-parent delta carries the branch's row"
    );
    assert!(
        merge_block.changes.iter().all(|change| change.id != "Bob"),
        "main's own divergence is not re-attributed to the merge commit"
    );

    // Main merged side in, so the merge base of main into side is the side
    // head that merge imported, which main's first-parent chain does not
    // hold: main's feed refuses it as a start, and the branch diff still
    // reports main's net change since it.
    let base = main.merge_base("main", "side").await.unwrap();
    assert_eq!(
        merge_block.cause.merged_parent_commit_id.as_deref(),
        Some(base.merge_base.graph_commit_id.as_str()),
        "the base is the merged parent"
    );
    let refused = main
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(
                base.merge_base.graph_commit_id.clone(),
            )),
        ))
        .await
        .unwrap_err();
    assert!(
        matches!(
            &refused,
            omnigraph::error::OmniError::ChangeCursorRejected { reason }
                if reason.contains("first-parent chain")
        ),
        "{refused:?}"
    );
    let review = graph_diff_all(
        &main,
        omnigraph::changes::GraphDiffSides::Branch {
            source: "main".to_string(),
            target: "side".to_string(),
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        review.base_commit_id.as_deref(),
        Some(base.merge_base.graph_commit_id.as_str())
    );
    assert_eq!(
        diff_ops(&review.changes),
        vec![(
            "Person".to_string(),
            "Bob".to_string(),
            omnigraph::changes::ChangeOpKind::Update
        )],
        "only main's own divergence is main's change since the base"
    );
}

/// A fast-forward merge commit takes the source's table pins, whose history
/// never read the target's. Main and feature each insert one person in their
/// first commit after the fork, which Lance gives one row id and one version
/// stamp; feature merges main in, re-inserting main's person under a new row
/// id, and main fast-forwards to feature. The fast forward's commit page, the
/// feed across it and the two-point diff from its parent report feature's
/// person alone, under every `change_lineage`.
#[tokio::test]
async fn commit_changes_feed_and_diff_across_a_fast_forward_report_the_source_rows() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    let main_after_eve = write_on(&db, "main", "insert_person", &person("Eve", 22)).await;
    write_on(&db, "feature", "insert_person", &person("Frank", 60)).await;
    let eve = checked_fingerprint(&db, "main").await;
    let frank = checked_fingerprint(&db, "feature").await;
    assert_ne!(eve.graph_digest, frank.graph_digest);
    let caught_up = db.branch_merge("main", "feature").await.unwrap();
    assert_eq!(caught_up.outcome, MergeOutcome::Merged);
    let merged = checked_fingerprint(&db, "feature").await;
    assert_ne!(merged.graph_digest, eve.graph_digest);
    assert_ne!(merged.graph_digest, frank.graph_digest);
    assert_eq!(
        merged
            .types
            .iter()
            .find(|t| t.name == "Person")
            .unwrap()
            .row_count,
        6
    );
    let fast_forward = db.branch_merge("feature", "main").await.unwrap();
    assert_eq!(fast_forward.outcome, MergeOutcome::FastForward);
    let forwarded = checked_fingerprint(&db, "main").await;
    assert_ne!(merged.commit_id, forwarded.commit_id);
    assert_eq!(merged.graph_digest, forwarded.graph_digest);
    assert_eq!(merged.types, forwarded.types);
    let fast_forward = fast_forward
        .commit
        .expect("a fast forward publishes one commit");
    assert_eq!(
        fast_forward.parent_commit_id.as_deref(),
        Some(main_after_eve.graph_commit_id.as_str()),
        "the fast forward's first parent is main's head"
    );

    let expected = vec![(
        "Person".to_string(),
        "Frank".to_string(),
        ChangeOpKind::Insert,
    )];
    for value in ["off", "on", "verify"] {
        let session = with_setting(&db, "change_lineage", value);
        let page = session
            .commit_changes_page(
                &fast_forward.graph_commit_id,
                &ChangeFeedScope::default(),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            diff_ops(&page.block.changes),
            expected,
            "commit page, change_lineage = {value}"
        );

        let feed = session
            .poll_change_feed(feed_request(
                None,
                ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(
                    main_after_eve.graph_commit_id.clone(),
                )),
            ))
            .await
            .unwrap();
        let blocks: Vec<(&str, _)> = feed
            .blocks
            .iter()
            .map(|block| {
                (
                    block.cause.graph_commit_id.as_str(),
                    diff_ops(&block.changes),
                )
            })
            .collect();
        assert_eq!(
            blocks,
            vec![(fast_forward.graph_commit_id.as_str(), expected.clone())],
            "feed, change_lineage = {value}"
        );

        let diff = session
            .diff_page(&diff_request(
                between(&main_after_eve.graph_commit_id, "main"),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(
            diff_ops(&diff.changes),
            expected,
            "two-point diff, change_lineage = {value}"
        );
    }
}

/// A branch review's later page decides row pairing from the commits its
/// token names, not from the merge base now. Feature and main each insert one
/// person in their first commit after the fork, which Lance gives one row id
/// and one version stamp, feature inserts another and merges main in. The
/// review's first page takes the exact merge, since the source merged its
/// target. Main then fast-forwards to feature, which makes the source head
/// the merge base now, while the token's window still crosses feature's merge
/// commit. The next page must report feature's first person under every
/// `change_lineage`, not main's.
#[tokio::test]
async fn branch_diff_continuation_after_a_fast_forward_reports_the_source_rows() {
    use omnigraph::changes::GraphDiffSides;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    write_on(&db, "feature", "insert_person", &person("Yara", 30)).await;
    let main_after_xena = write_on(&db, "main", "insert_person", &person("Xena", 40)).await;
    write_on(&db, "feature", "insert_person", &person("Abe", 50)).await;
    assert_eq!(
        db.branch_merge("main", "feature").await.unwrap().outcome,
        MergeOutcome::Merged
    );

    let request = diff_request(
        GraphDiffSides::Branch {
            source: "feature".to_string(),
            target: "main".to_string(),
        },
        Some(1),
    );
    let mut first_pages = Vec::new();
    for value in ["off", "on", "verify"] {
        let session = with_setting(&db, "change_lineage", value);
        let first = session.diff_page(&request).await.unwrap();
        assert_eq!(
            first.from_commit_id, main_after_xena.graph_commit_id,
            "feature merged main in, so the base is main's head"
        );
        first_pages.push((value, session, first));
    }

    assert_eq!(
        db.branch_merge("feature", "main").await.unwrap().outcome,
        MergeOutcome::FastForward
    );
    let base = db.merge_base("feature", "main").await.unwrap();
    assert_eq!(
        base.merge_base.graph_commit_id, base.source_commit_id,
        "after the fast forward the source head is the merge base"
    );

    for (value, session, first) in first_pages {
        let mut changes = diff_ops(&first.changes);
        let mut token = first.next_page_token.clone();
        let mut request = request.clone();
        while let Some(next) = token {
            request.page_token = Some(next);
            let page = session.diff_page(&request).await.unwrap();
            assert_eq!(page.from_commit_id, first.from_commit_id);
            assert_eq!(page.to_commit_id, first.to_commit_id);
            changes.extend(diff_ops(&page.changes));
            token = page.next_page_token;
        }
        assert_eq!(
            changes,
            vec![
                (
                    "Person".to_string(),
                    "Abe".to_string(),
                    ChangeOpKind::Insert
                ),
                (
                    "Person".to_string(),
                    "Yara".to_string(),
                    ChangeOpKind::Insert
                ),
            ],
            "branch review across a later fast forward, change_lineage = {value}"
        );
    }
}

#[tokio::test]
async fn change_feed_cursor_scope_mismatches_are_typed() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedScope, ChangeFeedStart, ChangeOpKind};
    use omnigraph::error::OmniError;

    fn assert_rejected(err: OmniError, fragment: &str) {
        match err {
            OmniError::ChangeCursorRejected { reason } => assert!(
                reason.contains(fragment),
                "reason '{reason}' should mention '{fragment}'"
            ),
            other => panic!("expected a typed continuation rejection, got: {other:?}"),
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();

    let (c_main, _) = boundary_cursor(
        &db.poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap(),
    );

    // Wrong branch.
    assert_rejected(
        db.poll_change_feed(feed_request(
            Some("feature"),
            ChangeFeedPosition::Cursor(c_main.clone()),
        ))
        .await
        .unwrap_err(),
        "different branch",
    );

    // Wrong filter scope.
    let mut scoped = feed_request(None, ChangeFeedPosition::Cursor(c_main.clone()));
    scoped.scope = ChangeFeedScope {
        ops: Some(vec![ChangeOpKind::Insert]),
        ..ChangeFeedScope::default()
    };
    assert_rejected(
        db.poll_change_feed(scoped).await.unwrap_err(),
        "different filter scope",
    );

    // Kind cross-use in both directions.
    let inserted = db
        .load_with_receipt(
            "main",
            "{\"type\":\"Person\",\"data\":{\"name\":\"x-1\",\"age\":1}}\n{\"type\":\"Person\",\"data\":{\"name\":\"x-2\",\"age\":2}}",
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let page = db
        .commit_changes_page(
            &inserted.commit.graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            Some(1),
            None,
        )
        .await
        .unwrap();
    let commit_page_token = page.next_page_token.unwrap();
    assert_rejected(
        db.poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Cursor(commit_page_token.clone()),
        ))
        .await
        .unwrap_err(),
        "change feed cursor",
    );
    assert_rejected(
        db.commit_changes_page(
            &inserted.commit.graph_commit_id,
            &ChangeFeedScope::default(),
            Some(&c_main),
            None,
            None,
        )
        .await
        .unwrap_err(),
        "commit changes page token",
    );

    // Branch delete/recreate: the incarnation witness fences cursor ABA.
    db.branch_create("aba").await.unwrap();
    let (c_aba, _) = boundary_cursor(
        &db.poll_change_feed(feed_request(
            Some("aba"),
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap(),
    );
    db.branch_delete("aba").await.unwrap();
    db.branch_create("aba").await.unwrap();
    assert_rejected(
        db.poll_change_feed(feed_request(Some("aba"), ChangeFeedPosition::Cursor(c_aba)))
            .await
            .unwrap_err(),
        "different branch incarnation",
    );

    // The warm same-branch path must make the same check before reusing its
    // cached cut. Both lifetimes fork the exact same main source, so their
    // manifest version, e_tag, timestamp, head, and rows can all coincide;
    // only Lance's BranchIdentifier distinguishes the replacement.
    db.branch_create("warm-aba").await.unwrap();
    let warm_reader = Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap();
    warm_reader.sync_branch("warm-aba").await.unwrap();
    let (warm_cursor, _) = boundary_cursor(
        &warm_reader
            .poll_change_feed(feed_request(
                Some("warm-aba"),
                ChangeFeedPosition::Start(ChangeFeedStart::Now),
            ))
            .await
            .unwrap(),
    );
    db.branch_delete("warm-aba").await.unwrap();
    db.branch_create("warm-aba").await.unwrap();
    assert_rejected(
        warm_reader
            .poll_change_feed(feed_request(
                Some("warm-aba"),
                ChangeFeedPosition::Cursor(warm_cursor),
            ))
            .await
            .unwrap_err(),
        "different branch incarnation",
    );

    // Another graph entirely (fresh identity domain and genesis).
    let other_dir = tempfile::tempdir().unwrap();
    let other_db = init_and_load(&other_dir).await;
    let err = other_db
        .poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(c_main)))
        .await
        .unwrap_err();
    assert!(matches!(err, OmniError::ChangeCursorRejected { .. }));
}

#[tokio::test]
async fn change_feed_commits_examined_ceiling_bounds_sparse_polls() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    for row in 0..3 {
        db.load_with_receipt(
            "main",
            &format!(r#"{{"type":"Person","data":{{"name":"s-{row}","age":{row}}}}}"#),
            LoadMode::Replace,
        )
        .await
        .unwrap();
    }

    let full = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Beginning),
        ))
        .await
        .unwrap();
    let (_, caught_up) = boundary_cursor(&full);
    assert!(caught_up);
    let total_blocks = full.blocks.len();
    assert!(total_blocks >= 4, "fixture history plus three loads");

    // Bounded polls drain the same chain deterministically, two commits at a
    // time, without a durable cursor ever landing inside a block.
    let mut bounded = feed_request(None, ChangeFeedPosition::Start(ChangeFeedStart::Beginning));
    bounded.max_commits = Some(2);
    let mut collected = Vec::new();
    // The lookahead commit establishes that more history exists. Its
    // permission belongs to the next poll's caller and policy.
    let mut checked = 0;
    let mut page = db
        .poll_change_feed_readable_under(
            bounded,
            &mut |branch| {
                assert_eq!(branch, "main");
                checked += 1;
                true
            },
            db.settings().change_lineage(),
        )
        .await
        .unwrap();
    assert_eq!(checked, 2);
    assert_eq!(page.blocks.len(), checked);
    loop {
        assert!(
            page.blocks.len() <= 2,
            "the commit ceiling bounds each poll"
        );
        collected.extend(
            page.blocks
                .iter()
                .map(|block| block.cause.graph_commit_id.clone()),
        );
        let (cursor, caught_up) = boundary_cursor(&page);
        if caught_up {
            break;
        }
        let mut next = feed_request(None, ChangeFeedPosition::Cursor(cursor));
        next.max_commits = Some(2);
        page = db.poll_change_feed(next).await.unwrap();
    }
    assert_eq!(
        collected,
        full.blocks
            .iter()
            .map(|block| block.cause.graph_commit_id.clone())
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn change_feed_resume_is_stateless_across_handles() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    let (cursor, _) = boundary_cursor(
        &db.poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap(),
    );
    let commit = db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"Stateless","age":1}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();

    // A second handle resumes the first handle's cursor with no server state.
    let other = Omnigraph::open(uri).await.unwrap();
    let page = other
        .poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(cursor)))
        .await
        .unwrap();
    assert_eq!(page.blocks.len(), 1);
    assert_eq!(
        page.blocks[0].cause.graph_commit_id,
        commit.commit.graph_commit_id
    );
    let (_, caught_up) = boundary_cursor(&page);
    assert!(caught_up);
}

#[tokio::test]
async fn change_feed_gap_then_baseline_reset() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedScope, ChangeFeedStart};
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let (c0, _) = boundary_cursor(
        &db.poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap(),
    );
    let commit_a = db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"gap-a","age":1}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    db.load_with_receipt(
        "main",
        r#"{"type":"Person","data":{"name":"gap-b","age":2}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // Reclaim the Person history commit A pins: the feed cannot continue
    // contiguously and surfaces the typed gap with the caller's cursor.
    reclaim_person_history(&db).await;

    let gap = db
        .poll_change_feed(feed_request(None, ChangeFeedPosition::Cursor(c0.clone())))
        .await
        .unwrap_err();
    match gap {
        OmniError::ChangeFeedGap {
            cursor,
            first_unreadable_commit_id,
        } => {
            assert_eq!(cursor.as_deref(), Some(c0.as_str()));
            assert_eq!(first_unreadable_commit_id, commit_a.commit.graph_commit_id);
        }
        other => panic!("expected a typed change feed gap, got: {other:?}"),
    }

    // Recovery is the exact baseline handshake: one snapshot pinned AT the
    // captured head plus the cursor that resumes right after it.
    let scope = ChangeFeedScope::default();
    let mut snapshot_bytes = Vec::new();
    let baseline = db
        .capture_change_baseline("main", &scope, &mut snapshot_bytes)
        .await
        .unwrap();
    assert_eq!(
        baseline.snapshot_commit_id,
        snapshot_id(&db, "main").await.unwrap().as_str(),
        "the snapshot is pinned at the captured head"
    );
    let exported = String::from_utf8(snapshot_bytes).unwrap();
    assert!(exported.contains("gap-a") && exported.contains("gap-b"));
    let direct = db.export_jsonl("main", &[]).await.unwrap();
    assert_eq!(exported, direct, "the baseline is the exact entity export");

    // A commit landing AFTER the handshake is outside the snapshot and is the
    // first block the resumed feed yields.
    let post = db
        .load_with_receipt(
            "main",
            r#"{"type":"Person","data":{"name":"post-baseline","age":3}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    assert!(!exported.contains("post-baseline"));
    let resumed = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Cursor(baseline.resume_cursor),
        ))
        .await
        .unwrap();
    assert_eq!(resumed.blocks.len(), 1);
    assert_eq!(
        resumed.blocks[0].cause.graph_commit_id,
        post.commit.graph_commit_id
    );

    // A failing writer fails the handshake: no cursor can outlive a broken
    // snapshot.
    struct FailingWriter;
    impl std::io::Write for FailingWriter {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("sink failed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    assert!(
        db.capture_change_baseline("main", &scope, &mut FailingWriter)
            .await
            .is_err()
    );
}

/// The frozen block order is keyed by the PUBLISHED opaque type identity, not
/// by any internal numeric identity: within one kind, types emit in
/// lexicographic order of the `entity_type.id` the caller actually sees, and a
/// paged walk resumes across those type boundaries on the same key.
///
/// The opaque ids are hash projections of a per-graph identity domain, so
/// which permutation the internal numeric order would produce varies per run —
/// with six types, an implementation sorting by internal identity matches this
/// assertion only with probability 1/720 per run.
#[tokio::test]
async fn commit_changes_blocks_order_by_published_type_id() {
    use omnigraph::changes::ChangeFeedScope;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            r#"
node Alpha { name: String @key }
node Bravo { name: String @key }
node Charlie { name: String @key }
node Delta { name: String @key }
node Echo { name: String @key }
node Foxtrot { name: String @key }
"#,
        )
        .await
        .unwrap(),
    );
    let scope = ChangeFeedScope::default();
    let commit = db
        .load_with_receipt(
            "main",
            concat!(
                r#"{"type":"Alpha","data":{"name":"a"}}"#,
                "\n",
                r#"{"type":"Bravo","data":{"name":"b"}}"#,
                "\n",
                r#"{"type":"Charlie","data":{"name":"c"}}"#,
                "\n",
                r#"{"type":"Delta","data":{"name":"d"}}"#,
                "\n",
                r#"{"type":"Echo","data":{"name":"e"}}"#,
                "\n",
                r#"{"type":"Foxtrot","data":{"name":"f"}}"#,
            ),
            LoadMode::Replace,
        )
        .await
        .unwrap();

    let page = db
        .commit_changes_page(&commit.commit.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert_eq!(page.block.changes.len(), 6);
    let emitted: Vec<(String, String)> = page
        .block
        .changes
        .iter()
        .map(|change| (change.entity_type.id.clone(), change.id.clone()))
        .collect();
    let mut expected = emitted.clone();
    expected.sort();
    assert_eq!(
        emitted, expected,
        "changes must emit in lexicographic order of the published type id"
    );

    // A bounded walk (two changes per page) crosses type boundaries and must
    // reproduce exactly the same published order.
    let mut token = None;
    let mut paged = Vec::new();
    loop {
        let page = db
            .commit_changes_page(
                &commit.commit.graph_commit_id,
                &scope,
                token.as_deref(),
                Some(2),
                None,
            )
            .await
            .unwrap();
        paged.extend(
            page.block
                .changes
                .iter()
                .map(|change| (change.entity_type.id.clone(), change.id.clone())),
        );
        match page.next_page_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    assert_eq!(paged, expected, "a paged walk resumes on the published key");
}

/// IDs above the exact continuation cap use a bounded prefix+digest position.
/// Both finite commit paging and a split feed block must resolve that position
/// within the shared-prefix range and resume after the exact row — no duplicate
/// and no skipped successor even though the token never carries the long tail.
#[tokio::test]
async fn long_ids_resume_exactly_with_bounded_commit_and_feed_tokens() {
    use omnigraph::changes::{
        ChangeFeedContinuation, ChangeFeedPosition, ChangeFeedScope, ChangeFeedStart,
    };

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(uri, "node Person {\n    name: String @key\n}")
            .await
            .unwrap(),
    );
    let now = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap();
    let (cursor, _) = boundary_cursor(&now);

    let common = "long-prefix-".repeat(32);
    let first_id = format!("{common}a");
    let second_id = format!("{common}b");
    assert!(first_id.len() > 256, "fixture must take the digest path");
    let commit = db
        .load_with_receipt(
            "main",
            &format!(
                "{}\n{}",
                serde_json::json!({"type": "Person", "data": {"name": &first_id}}),
                serde_json::json!({"type": "Person", "data": {"name": &second_id}}),
            ),
            LoadMode::Replace,
        )
        .await
        .unwrap();

    let scope = ChangeFeedScope::default();
    let first = db
        .commit_changes_page(&commit.commit.graph_commit_id, &scope, None, Some(1), None)
        .await
        .unwrap();
    assert_eq!(first.block.changes[0].id, first_id);
    let token = first.next_page_token.expect("long-id page must continue");
    assert!(
        token.len() <= 4096,
        "continuation must have a fixed ceiling"
    );
    let second = db
        .commit_changes_page(
            &commit.commit.graph_commit_id,
            &scope,
            Some(&token),
            Some(1),
            None,
        )
        .await
        .unwrap();
    assert_eq!(second.block.changes.len(), 1);
    assert_eq!(second.block.changes[0].id, second_id);
    assert!(second.next_page_token.is_none());

    let mut request = feed_request(None, ChangeFeedPosition::Cursor(cursor));
    request.max_changes = Some(1);
    let first = db.poll_change_feed(request).await.unwrap();
    assert_eq!(first.blocks[0].changes[0].id, first_id);
    let token = match first.continuation {
        ChangeFeedContinuation::MidBlock { page_token } => page_token,
        other => panic!("expected a split long-id block, got {other:?}"),
    };
    assert!(token.len() <= 4096, "feed token must have a fixed ceiling");
    let second = db
        .poll_change_feed(feed_request(None, ChangeFeedPosition::PageToken(token)))
        .await
        .unwrap();
    assert_eq!(second.blocks.len(), 1);
    assert_eq!(second.blocks[0].changes.len(), 1);
    assert_eq!(second.blocks[0].changes[0].id, second_id);
    let (_, caught_up) = boundary_cursor(&second);
    assert!(caught_up);
}

/// A page-token resume whose FIRST change exceeds the poll's own byte budget
/// must still DELIVER that change — a legal committed change is always
/// crossable, emitted on its own page rather than wedging the feed with a typed
/// limit. The byte budget is a packing target (how many small changes share a
/// page), never a wall a single legal two-image change cannot pass.
#[tokio::test]
async fn change_feed_resumed_oversized_change_is_delivered_solo() {
    use omnigraph::changes::{ChangeFeedContinuation, ChangeFeedPosition, ChangeFeedStart};

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let (c0, _) = boundary_cursor(
        &db.poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Now),
        ))
        .await
        .unwrap(),
    );

    // One commit, two changes: a small row first, then one whose image alone
    // exceeds the resumed poll's byte budget.
    let large_name = format!("z-large-{}", "x".repeat(512));
    db.load_with_receipt(
        "main",
        &format!(
            "{}\n{}",
            r#"{"type":"Person","data":{"name":"a-small","age":1}}"#,
            format_args!(r#"{{"type":"Person","data":{{"name":"{large_name}","age":2}}}}"#),
        ),
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // Split the block after the small change.
    let mut first = feed_request(None, ChangeFeedPosition::Cursor(c0));
    first.max_changes = Some(1);
    let first = db.poll_change_feed(first).await.unwrap();
    let token = match &first.continuation {
        ChangeFeedContinuation::MidBlock { page_token } => page_token.clone(),
        other => panic!("expected a mid-block continuation, got {other:?}"),
    };
    assert_eq!(first.blocks[0].changes[0].id, "a-small");

    // Resume with a byte budget smaller than the remaining change: it is
    // delivered on its own page, and the feed advances past it.
    let mut resumed = feed_request(None, ChangeFeedPosition::PageToken(token));
    resumed.max_bytes = Some(64);
    let page = db.poll_change_feed(resumed).await.unwrap();
    let delivered: Vec<&str> = page
        .blocks
        .iter()
        .flat_map(|block| block.changes.iter())
        .map(|change| change.id.as_str())
        .collect();
    assert_eq!(
        delivered,
        vec![large_name.as_str()],
        "the oversized change must be delivered solo, not refused"
    );
    match &page.continuation {
        ChangeFeedContinuation::AtBlockBoundary { caught_up, .. } => {
            assert!(
                *caught_up,
                "the feed must advance past the solo oversized change"
            )
        }
        other => panic!("expected a caught-up block boundary after the solo change, got {other:?}"),
    }
}

/// The graph as of one commit: every table pin as `(table key, version, rows)`
/// and the Person names a query at that commit returns.
#[derive(Debug, PartialEq)]
struct StateAtCommit {
    graph_commit_id: String,
    pins: Vec<(String, u64, u64)>,
    people: Vec<String>,
}

/// What the history operations return for main: its commits, the graph as of
/// each of them, the diff of its oldest and newest commit, and its change feed
/// from the beginning.
#[derive(Debug, PartialEq)]
struct MainHistory {
    commits: Vec<omnigraph::db::GraphCommit>,
    states: Vec<StateAtCommit>,
    diff: Vec<(String, String, ChangeOpKind)>,
    feed: Vec<omnigraph::changes::GraphChangeBlock>,
}

const ALL_PEOPLE: &str =
    "query all_people() {\n    match { $p: Person }\n    return { $p.name }\n}\n";

async fn main_history(db: &Session) -> MainHistory {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};

    let commits = db.list_commits(Some("main")).await.unwrap();
    let mut states = Vec::new();
    for commit in &commits {
        let target = ReadTarget::snapshot(omnigraph::db::SnapshotId::new(
            commit.graph_commit_id.clone(),
        ));
        let snapshot = db.snapshot_of(target.clone()).await.unwrap();
        assert!(
            snapshot.graph_manifest_version() >= commit.graph_manifest_version,
            "the head commit is served from main's current version, which the branch rows \
             advance past the commit's: {} < {}",
            snapshot.graph_manifest_version(),
            commit.graph_manifest_version
        );
        let mut pins: Vec<_> = snapshot
            .datasets()
            .map(|entry| {
                (
                    entry.type_key.clone(),
                    entry.published_dataset_version,
                    entry.entity_count,
                )
            })
            .collect();
        pins.sort();
        let people = db
            .query(target, ALL_PEOPLE, "all_people", &params(&[]))
            .await
            .unwrap();
        states.push(StateAtCommit {
            graph_commit_id: commit.graph_commit_id.clone(),
            pins,
            people: first_column_sorted(&people),
        });
    }
    let (newest, oldest) = (commits.first().unwrap(), commits.last().unwrap());
    let diff = graph_diff(
        db,
        &oldest.graph_commit_id,
        &newest.graph_commit_id,
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    let feed = db
        .poll_change_feed(feed_request(
            None,
            ChangeFeedPosition::Start(ChangeFeedStart::Beginning),
        ))
        .await
        .unwrap();
    assert!(boundary_cursor(&feed).1, "the poll reaches the head");
    MainHistory {
        commits,
        states,
        diff: change_tuples(&diff),
        feed: feed.blocks,
    }
}

/// A history operation on main returns the same after a merged branch is
/// deleted and after it is created again. The head a deleted branch wrote
/// stays resolvable by id, and the graph as of it opens while main retains it.
#[tokio::test]
async fn history_reads_are_the_same_after_a_merged_branch_is_deleted_and_recreated() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    Box::pin(check_recreated_branch_history(db, uri)).await;
}

async fn check_recreated_branch_history(db: Session, uri: &str) {
    let insert = |name: &'static str| mixed_params(&[("$name", name)], &[("$age", 30)]);
    mutate_main(&db, MUTATION_QUERIES, "insert_person", &insert("Linear"))
        .await
        .unwrap();
    let fork_point = snapshot_id(&db, "main").await.unwrap();

    db.branch_create("feature").await.unwrap();
    for name in ["OnFeature", "FeatureHead"] {
        mutate_branch(
            &db,
            "feature",
            MUTATION_QUERIES,
            "insert_person",
            &insert(name),
        )
        .await
        .unwrap();
    }
    let feature_head = snapshot_id(&db, "feature").await.unwrap();
    mutate_main(&db, MUTATION_QUERIES, "insert_person", &insert("Diverged"))
        .await
        .unwrap();
    assert_eq!(
        db.branch_merge("feature", "main").await.unwrap().outcome,
        MergeOutcome::Merged
    );
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &insert("AfterMerge"),
    )
    .await
    .unwrap();

    let before = main_history(&db).await;
    assert_eq!(before.commits.len(), before.feed.len() + 1);
    let feature_commits = db.list_commits(Some("feature")).await.unwrap();
    assert_eq!(feature_commits[0].graph_commit_id, feature_head.as_str());
    let feature_head_commit = db.get_commit(feature_head.as_str()).await.unwrap();
    assert_eq!(feature_head_commit, feature_commits[0]);
    let feature_diff = graph_diff(
        &db,
        fork_point.as_str(),
        feature_head.as_str(),
        &ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        change_tuples(&feature_diff),
        vec![
            (
                "node:Person".to_string(),
                "FeatureHead".to_string(),
                ChangeOpKind::Insert
            ),
            (
                "node:Person".to_string(),
                "OnFeature".to_string(),
                ChangeOpKind::Insert
            ),
        ]
    );

    db.branch_create("unmerged").await.unwrap();
    mutate_branch(
        &db,
        "unmerged",
        MUTATION_QUERIES,
        "insert_person",
        &insert("Unmerged"),
    )
    .await
    .unwrap();
    let unmerged_head = snapshot_id(&db, "unmerged").await.unwrap();
    let unmerged_head_commit = db.get_commit(unmerged_head.as_str()).await.unwrap();

    let mut retained = checked_fingerprint(&db, "feature").await;
    let original = retained.branch.take().unwrap();
    assert!(original.lifetime_id.is_some());
    // A merge can settle the source commits while the fork point
    // stays in main's buffer. The interval ends before the merge.
    let reader = Omnigraph::open(uri).await.unwrap();
    reader
        .fingerprint(ReadTarget::snapshot(fork_point.clone()))
        .await
        .unwrap();
    let (settled, reuse) = reader
        .fingerprint_for_bench(
            ReadTarget::snapshot(feature_head.clone()),
            omnigraph::db::FingerprintMode::Reuse,
        )
        .await
        .unwrap();
    assert_eq!(settled, retained);
    assert_eq!(reuse.incremental_types, 1);
    checked_fingerprint(&db, "unmerged").await;
    db.branch_delete("feature").await.unwrap();
    db.branch_delete("unmerged").await.unwrap();
    let reopened = helpers::session(Omnigraph::open(uri).await.unwrap());
    for handle in [&db, &reopened] {
        assert_eq!(main_history(handle).await, before);
        assert_eq!(
            handle.get_commit(feature_head.as_str()).await.unwrap(),
            feature_head_commit,
            "the head a deleted branch wrote stays resolvable by id"
        );
        assert_eq!(
            handle.get_commit(unmerged_head.as_str()).await.unwrap(),
            unmerged_head_commit,
            "a head no branch merged is settled by the delete of its branch"
        );
        // Main merged the head, so it retains it: the retired incarnation
        // opens by its exact commit (issue 1236).
        assert_eq!(
            handle
                .fingerprint(ReadTarget::snapshot(feature_head.clone()))
                .await
                .unwrap(),
            retained
        );
        assert!(matches!(
            handle
                .fingerprint(ReadTarget::snapshot(unmerged_head.clone()))
                .await,
            Err(omnigraph::error::OmniError::ReadTargetNotFound { .. })
        ));
        handle
            .snapshot_of(ReadTarget::snapshot(feature_head.clone()))
            .await
            .unwrap();
        let refused = handle
            .snapshot_of(ReadTarget::snapshot(unmerged_head.clone()))
            .await
            .unwrap_err();
        assert!(
            matches!(
                refused,
                omnigraph::error::OmniError::ReadTargetNotFound { .. }
            ),
            "no live branch retains the unmerged head: {refused}"
        );
    }

    db.branch_create("feature").await.unwrap();
    let replacement = checked_fingerprint(&db, "feature").await;
    let new_binding = replacement.branch.unwrap();
    assert!(new_binding.lifetime_id.is_some());
    assert_ne!(original.lifetime_id, new_binding.lifetime_id);
    assert_eq!(
        replacement.graph_digest,
        checked_fingerprint(&db, "main").await.graph_digest
    );
    assert_eq!(
        db.fingerprint(ReadTarget::snapshot(feature_head.clone()))
            .await
            .unwrap(),
        retained
    );
    mutate_branch(
        &db,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &insert("Recreated"),
    )
    .await
    .unwrap();
    let recreated = db.list_commits(Some("feature")).await.unwrap();
    assert_eq!(
        recreated[1..],
        before.commits[..],
        "a branch created again holds the commits of its source below its own"
    );
    for handle in [&db, &reopened] {
        assert_eq!(main_history(handle).await, before);
        assert_eq!(
            handle.get_commit(feature_head.as_str()).await.unwrap(),
            feature_head_commit
        );
        // The recreated name cannot stand in for the retired incarnation,
        // and cannot hide it: the exact commit still opens.
        handle
            .snapshot_of(ReadTarget::snapshot(feature_head.clone()))
            .await
            .unwrap();
    }
}

// ─── Graph diff (ADR 0030) ──────────────────────────────────────────────

fn between(from: &str, to: &str) -> omnigraph::changes::GraphDiffSides {
    omnigraph::changes::GraphDiffSides::Between {
        from: from.to_string(),
        to: to.to_string(),
    }
}

fn diff_request(
    sides: omnigraph::changes::GraphDiffSides,
    page_size: Option<usize>,
) -> omnigraph::changes::GraphDiffRequest {
    omnigraph::changes::GraphDiffRequest {
        sides,
        scope: omnigraph::changes::ChangeFeedScope::default(),
        page_token: None,
        max_changes: page_size,
        max_bytes: None,
    }
}

/// Every page of one graph diff, `page_size` changes at a time. Every page
/// must name the endpoints the first one resolved.
async fn graph_diff_all(
    db: &Omnigraph,
    sides: omnigraph::changes::GraphDiffSides,
    page_size: Option<usize>,
) -> omnigraph::error::Result<omnigraph::changes::GraphDiffPage> {
    let mut request = diff_request(sides, page_size);
    let mut all: Option<omnigraph::changes::GraphDiffPage> = None;
    loop {
        let page = db.diff_page(&request).await?;
        let next = page.next_page_token.clone();
        match all.as_mut() {
            None => all = Some(page),
            Some(all) => {
                assert_eq!(
                    (&all.from_commit_id, &all.to_commit_id, &all.base_commit_id),
                    (
                        &page.from_commit_id,
                        &page.to_commit_id,
                        &page.base_commit_id
                    ),
                    "every page answers for the first page's endpoints"
                );
                all.changes.extend(page.changes);
            }
        }
        match next {
            Some(token) => request.page_token = Some(token),
            None => break,
        }
    }
    let mut all = all.expect("a diff has at least one page");
    all.next_page_token = None;
    Ok(all)
}

/// Every change of one commit's own diff, `page_size` at a time.
async fn commit_changes_all(
    db: &Omnigraph,
    commit_id: &str,
    page_size: Option<usize>,
) -> Vec<omnigraph::changes::GraphEntityChange> {
    let scope = omnigraph::changes::ChangeFeedScope::default();
    let mut changes = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let page = db
            .commit_changes_page(commit_id, &scope, token.as_deref(), page_size, None)
            .await
            .unwrap();
        changes.extend(page.block.changes);
        match page.next_page_token {
            Some(next) => token = Some(next),
            None => return changes,
        }
    }
}

fn diff_ops(
    changes: &[omnigraph::changes::GraphEntityChange],
) -> Vec<(String, String, omnigraph::changes::ChangeOpKind)> {
    changes
        .iter()
        .map(|change| {
            (
                change.entity_type.name.clone(),
                change.id.clone(),
                change.op,
            )
        })
        .collect()
}

fn person(name: &str, age: i64) -> omnigraph_compiler::ir::ParamMap {
    mixed_params(&[("$name", name)], &[("$age", age)])
}

async fn write_on(
    db: &Session,
    branch: &str,
    query: &str,
    params: &omnigraph_compiler::ir::ParamMap,
) -> omnigraph::db::commit_graph::GraphCommit {
    db.mutate_with_receipt(branch, MUTATION_QUERIES, query, params)
        .await
        .unwrap()
        .commit
        .expect("an effectful write publishes one commit")
}

/// The graph diff and the commit diff share one definition of a change: from
/// a commit's first parent to the commit, the graph diff is exactly that
/// commit's changes without the cause, for node and edge inserts, updates and
/// deletes and for a merge commit.
#[tokio::test]
async fn graph_diff_from_a_commit_parent_is_that_commits_changes() {
    use omnigraph::changes::ChangeOpKind::*;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    write_on(&db, "feature", "insert_person", &person("Frank", 60)).await;
    let mut commits = vec![
        write_on(&db, "main", "insert_person", &person("Eve", 22)).await,
        write_on(&db, "main", "set_age", &person("Alice", 31)).await,
        write_on(
            &db,
            "main",
            "add_friend",
            &params(&[("$from", "Eve"), ("$to", "Alice")]),
        )
        .await,
        write_on(
            &db,
            "main",
            "remove_friendship",
            &params(&[("$from", "Bob")]),
        )
        .await,
    ];
    let merge = db.branch_merge("feature", "main").await.unwrap();
    assert_eq!(merge.outcome, MergeOutcome::Merged);
    commits.push(merge.commit.expect("a merge publishes one commit"));

    let mut seen_ops = Vec::new();
    for commit in &commits {
        let parent = commit.parent_commit_id.clone().unwrap();
        let diff = graph_diff_all(&db, between(&parent, &commit.graph_commit_id), Some(1))
            .await
            .unwrap();
        assert_eq!(diff.from_commit_id, parent);
        assert_eq!(diff.to_commit_id, commit.graph_commit_id);
        assert_eq!(diff.base_commit_id, None);
        let own = commit_changes_all(&db, &commit.graph_commit_id, Some(1)).await;
        assert_eq!(diff.changes, own, "commit {}", commit.graph_commit_id);
        seen_ops.extend(diff_ops(&diff.changes).into_iter().map(|(_, _, op)| op));
    }
    for op in [Insert, Update, Delete] {
        assert!(seen_ops.contains(&op), "the fixture exercises {op:?}");
    }
}

/// A graph diff compares its endpoints and never folds history: a reverted
/// update, an insert later deleted and a delete followed by an equal reinsert
/// produce nothing, a reinsert with another image is one update, and an
/// insert later updated is one insert with the final image.
#[tokio::test]
async fn graph_diff_reports_the_net_change_over_its_range() {
    use omnigraph::changes::ChangeOpKind::*;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    write_on(&db, "main", "insert_person", &person("Hank", 40)).await;
    write_on(&db, "main", "insert_person", &person("Ivan", 20)).await;
    let start = snapshot_id(&db, "main").await.unwrap().as_str().to_string();

    write_on(&db, "main", "set_age", &person("Alice", 31)).await;
    write_on(&db, "main", "set_age", &person("Alice", 30)).await;
    write_on(&db, "main", "insert_person", &person("Gina", 50)).await;
    write_on(&db, "main", "remove_person", &params(&[("$name", "Gina")])).await;
    write_on(&db, "main", "remove_person", &params(&[("$name", "Hank")])).await;
    write_on(&db, "main", "insert_person", &person("Hank", 40)).await;
    write_on(&db, "main", "remove_person", &params(&[("$name", "Ivan")])).await;
    write_on(&db, "main", "insert_person", &person("Ivan", 21)).await;
    write_on(&db, "main", "insert_person", &person("Jill", 18)).await;
    write_on(&db, "main", "set_age", &person("Jill", 19)).await;

    let diff = graph_diff_all(&db, between(&start, "main"), None)
        .await
        .unwrap();
    assert_eq!(
        diff_ops(&diff.changes),
        vec![
            ("Person".to_string(), "Ivan".to_string(), Update),
            ("Person".to_string(), "Jill".to_string(), Insert),
        ]
    );
    let ivan = &diff.changes[0];
    assert_eq!(ivan.before.as_ref().unwrap().properties["age"], 20);
    assert_eq!(ivan.after.as_ref().unwrap().properties["age"], 21);
    let jill = &diff.changes[1];
    assert!(jill.before.is_none());
    assert_eq!(jill.after.as_ref().unwrap().properties["age"], 19);
}

/// The branch form reports what the source changed since its merge base with
/// the target, the base `branch_merge` classifies against: commits the target
/// made after the base never appear, and once the target is merged into the
/// source, only the source's own net changes since that newer base remain.
#[tokio::test]
async fn branch_diff_reports_what_the_source_changed_since_its_merge_base() {
    use omnigraph::changes::ChangeOpKind::*;
    use omnigraph::changes::GraphDiffSides;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let fork = write_on(&db, "main", "insert_person", &person("Fork", 1)).await;
    db.branch_create("feature").await.unwrap();
    write_on(&db, "feature", "set_age", &person("Alice", 31)).await;
    let feature_head = write_on(&db, "feature", "insert_person", &person("Eve", 22)).await;
    let main_head = write_on(&db, "main", "insert_person", &person("Zed", 70)).await;

    let base = db.merge_base("feature", "main").await.unwrap();
    assert_eq!(base.merge_base.graph_commit_id, fork.graph_commit_id);
    assert_eq!(base.source_commit_id, feature_head.graph_commit_id);
    assert_eq!(base.target_commit_id, main_head.graph_commit_id);

    let branch = || GraphDiffSides::Branch {
        source: "feature".to_string(),
        target: "main".to_string(),
    };
    let review = graph_diff_all(&db, branch(), Some(1)).await.unwrap();
    assert_eq!(
        review.base_commit_id.as_deref(),
        Some(fork.graph_commit_id.as_str())
    );
    assert_eq!(review.from_commit_id, fork.graph_commit_id);
    assert_eq!(review.to_commit_id, feature_head.graph_commit_id);
    let own_changes = vec![
        ("Person".to_string(), "Alice".to_string(), Update),
        ("Person".to_string(), "Eve".to_string(), Insert),
    ];
    assert_eq!(diff_ops(&review.changes), own_changes);

    // The two-point diff of the heads carries the target's later change
    // reversed, which is why review has its own form.
    let heads = graph_diff_all(&db, between("main", "feature"), None)
        .await
        .unwrap();
    assert!(
        diff_ops(&heads.changes).contains(&("Person".to_string(), "Zed".to_string(), Delete)),
        "{:?}",
        diff_ops(&heads.changes)
    );

    // Merge the target into the source: the base advances to the target head.
    assert_eq!(
        db.branch_merge("main", "feature").await.unwrap().outcome,
        MergeOutcome::Merged
    );
    let base = db.merge_base("feature", "main").await.unwrap();
    assert_eq!(base.merge_base.graph_commit_id, main_head.graph_commit_id);
    let review = graph_diff_all(&db, branch(), None).await.unwrap();
    assert_eq!(
        review.base_commit_id.as_deref(),
        Some(main_head.graph_commit_id.as_str())
    );
    assert_eq!(diff_ops(&review.changes), own_changes);
}

/// Every read target kind resolves: a branch, a published commit, an
/// unpublished merge proposal and an unattached snapshot. A proposal's own
/// commit diff is the change its merge would publish, and once the target
/// head moves the proposal expires: its commit diff and graph diff refuse.
#[tokio::test]
async fn graph_diff_resolves_every_read_target_kind() {
    use omnigraph::changes::ChangeOpKind::*;
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let main_head = snapshot_id(&db, "main").await.unwrap().as_str().to_string();
    db.branch_create("feature").await.unwrap();
    let eve = write_on(&db, "feature", "insert_person", &person("Eve", 22)).await;
    let eve_insert = vec![("Person".to_string(), "Eve".to_string(), Insert)];

    let by_commit = graph_diff_all(&db, between(&main_head, &eve.graph_commit_id), None)
        .await
        .unwrap();
    assert_eq!(diff_ops(&by_commit.changes), eve_insert);
    let by_branch = graph_diff_all(&db, between("main", "feature"), None)
        .await
        .unwrap();
    assert_eq!(by_branch.changes, by_commit.changes);

    let proposal = db
        .branch_merge_as_with_options("feature", "main", None, true)
        .await
        .unwrap()
        .commit
        .expect("a merge as commit records its proposal");
    assert!(!proposal.published);
    let proposed = commit_changes_all(&db, &proposal.graph_commit_id, None).await;
    assert_eq!(diff_ops(&proposed), eve_insert);
    let to_proposal = graph_diff_all(&db, between("main", &proposal.graph_commit_id), None)
        .await
        .unwrap();
    assert_eq!(to_proposal.changes, proposed);

    let snapshot = db
        .mutate_with_receipt(
            "main",
            r#"
query insert_root($name: String, $age: I32) as unattached branch {
    insert Person { name: $name, age: $age }
}
"#,
            "insert_root",
            &person("Una", 9),
        )
        .await
        .unwrap()
        .commit
        .expect("an unattached write reports its snapshot");
    assert!(!snapshot.published);
    let to_snapshot = graph_diff_all(&db, between("main", &snapshot.graph_commit_id), None)
        .await
        .unwrap();
    assert_eq!(
        diff_ops(&to_snapshot.changes),
        vec![("Person".to_string(), "Una".to_string(), Insert)]
    );

    // The proposal expires when the target head moves.
    write_on(&db, "main", "insert_person", &person("Moe", 5)).await;
    let scope = omnigraph::changes::ChangeFeedScope::default();
    let error = db
        .commit_changes_page(&proposal.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("expired"), "{error}");
    match graph_diff_all(&db, between("main", &proposal.graph_commit_id), None)
        .await
        .unwrap_err()
    {
        OmniError::ReadTargetNotFound { target } => {
            assert_eq!(target, proposal.graph_commit_id)
        }
        other => panic!("expected ReadTargetNotFound, got {other:?}"),
    }
}

/// A side that names both a live branch and a commit is refused rather than
/// resolved by precedence, and a side that names neither is a typed
/// not-found. The genesis commit id is a bare ULID, which is a legal branch
/// name.
#[tokio::test]
async fn graph_diff_refuses_an_ambiguous_or_unknown_side() {
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let genesis = db
        .list_commits(Some("main"))
        .await
        .unwrap()
        .into_iter()
        .find(|commit| commit.parent_commit_id.is_none())
        .unwrap()
        .graph_commit_id;
    // Before the branch exists, the id names only the commit.
    graph_diff_all(&db, between(&genesis, "main"), None)
        .await
        .unwrap();

    db.branch_create(&genesis).await.unwrap();
    match graph_diff_all(&db, between(&genesis, "main"), None)
        .await
        .unwrap_err()
    {
        OmniError::AmbiguousReadTarget { target } => assert_eq!(target, genesis),
        other => panic!("expected AmbiguousReadTarget, got {other:?}"),
    }

    // A spelling no commit id has skips the commit lookup: an unknown name,
    // and a malformed `hb1` address, are the same typed not-found.
    for side in ["no-such-side", "hb1.not.a.commit"] {
        match graph_diff_all(&db, between("main", side), None)
            .await
            .unwrap_err()
        {
            OmniError::ReadTargetNotFound { target } => assert_eq!(target, side),
            other => panic!("expected ReadTargetNotFound for {side}, got {other:?}"),
        }
    }

    // A caller that may read only some branches is asked, side by side, for
    // the branch each side reads (a branch itself, or a commit's authored
    // branch) as soon as the side is classified. A refused side is the
    // not-found of a side that names nothing, and the next side is never
    // looked at, so an unknown `to` cannot reveal that `from` exists.
    db.branch_create("feature").await.unwrap();
    let on_feature = write_on(&db, "feature", "insert_person", &person("Fay", 30)).await;
    for from in ["feature", on_feature.graph_commit_id.as_str()] {
        let mut asked = Vec::new();
        let refused = db
            .diff_page_readable(
                &diff_request(between(from, "no-such-side"), None),
                &mut |branch: &str| {
                    asked.push(branch.to_string());
                    branch == "main"
                },
            )
            .await
            .unwrap_err();
        match refused {
            OmniError::ReadTargetNotFound { target } => assert_eq!(target, from),
            other => panic!("expected ReadTargetNotFound for {from}, got {other:?}"),
        }
        assert_eq!(asked, ["feature"], "a refused side ends the resolution");
    }
    let mut asked = Vec::new();
    db.diff_page_readable(
        &diff_request(between("main", &on_feature.graph_commit_id), None),
        &mut |branch: &str| {
            asked.push(branch.to_string());
            true
        },
    )
    .await
    .unwrap();
    assert_eq!(asked, ["main", "feature"]);

    // A commit whose branch was deleted is no longer readable: it is that
    // side's not-found, never the branch its record names.
    db.branch_create("gone").await.unwrap();
    let on_gone = write_on(&db, "gone", "insert_person", &person("Gil", 31)).await;
    db.branch_delete("gone").await.unwrap();
    match graph_diff_all(&db, between(&on_gone.graph_commit_id, "main"), None)
        .await
        .unwrap_err()
    {
        OmniError::ReadTargetNotFound { target } => assert_eq!(target, on_gone.graph_commit_id),
        other => panic!("expected ReadTargetNotFound, got {other:?}"),
    }
}

/// Continuations answer for the commits the first page resolved, even after
/// the named branch moves, and a token works only for the sides and filter it
/// was minted for and never as another continuation kind.
#[tokio::test]
async fn graph_diff_pages_answer_for_the_first_pages_endpoints() {
    use omnigraph::changes::{ChangeFeedScope, ChangeOpKind};
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let start = snapshot_id(&db, "main").await.unwrap().as_str().to_string();
    for i in 0..5 {
        write_on(&db, "main", "insert_person", &person(&format!("P{i}"), i)).await;
    }
    let mut request = diff_request(between(&start, "main"), Some(2));
    let first = db.diff_page(&request).await.unwrap();
    assert_eq!(first.changes.len(), 2);
    let token = first
        .next_page_token
        .clone()
        .expect("five changes, pages of two");

    write_on(&db, "main", "insert_person", &person("Late", 9)).await;
    let mut ids: Vec<String> = first.changes.iter().map(|c| c.id.clone()).collect();
    request.page_token = Some(token.clone());
    loop {
        let page = db.diff_page(&request).await.unwrap();
        assert_eq!(page.to_commit_id, first.to_commit_id);
        ids.extend(page.changes.iter().map(|c| c.id.clone()));
        match page.next_page_token {
            Some(next) => request.page_token = Some(next),
            None => break,
        }
    }
    assert_eq!(ids, ["P0", "P1", "P2", "P3", "P4"]);

    let mut other_sides = diff_request(between(&start, "feature"), Some(2));
    other_sides.page_token = Some(token.clone());
    assert!(matches!(
        db.diff_page(&other_sides).await.unwrap_err(),
        OmniError::ChangeCursorRejected { .. }
    ));
    // A token is checksummed, not signed: one re-signed to name a commit its
    // sides do not reach is refused on the embedded door too, where every
    // branch is readable. The `from` side is spelled as a commit, which never
    // moves.
    let forged = resign_change_token(&token, |payload| {
        payload["from_commit_id"] = serde_json::json!(first.to_commit_id);
    });
    let mut forged_request = diff_request(between(&start, "main"), Some(2));
    forged_request.page_token = Some(forged);
    match db.diff_page(&forged_request).await.unwrap_err() {
        OmniError::ChangeCursorRejected { reason } => assert_eq!(
            reason,
            "diff page token names a commit its sides do not reach"
        ),
        other => panic!("expected ChangeCursorRejected, got {other:?}"),
    }
    // `main` moved, so its `to` is checked on the commit's own branch: one the
    // caller may not read is refused, after `can_read` is asked for it.
    db.branch_create("side").await.unwrap();
    let on_side = write_on(&db, "side", "insert_person", &person("Sid", 4)).await;
    let forged = resign_change_token(&token, |payload| {
        payload["to_commit_id"] = serde_json::json!(on_side.graph_commit_id);
    });
    forged_request.page_token = Some(forged);
    let mut asked = Vec::new();
    match db
        .diff_page_readable(&forged_request, &mut |branch: &str| {
            asked.push(branch.to_string());
            branch != "side"
        })
        .await
        .unwrap_err()
    {
        OmniError::ChangeCursorRejected { reason } => assert_eq!(
            reason,
            "diff page token names a commit its sides do not reach"
        ),
        other => panic!("expected ChangeCursorRejected, got {other:?}"),
    }
    assert_eq!(asked.last().map(String::as_str), Some("side"), "{asked:?}");
    let mut other_scope = diff_request(between(&start, "main"), Some(2));
    other_scope.page_token = Some(token.clone());
    other_scope.scope = ChangeFeedScope {
        ops: Some(vec![ChangeOpKind::Delete]),
        ..ChangeFeedScope::default()
    };
    assert!(matches!(
        db.diff_page(&other_scope).await.unwrap_err(),
        OmniError::ChangeCursorRejected { .. }
    ));

    // A commit changes page token is not a diff page token, nor the reverse.
    let pair = db
        .mutate_with_receipt(
            "main",
            MUTATION_QUERIES,
            "insert_person_and_friend",
            &mixed_params(&[("$name", "Pat"), ("$friend", "Alice")], &[("$age", 3)]),
        )
        .await
        .unwrap()
        .commit
        .unwrap();
    let commit_token = db
        .commit_changes_page(
            &pair.graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            Some(1),
            None,
        )
        .await
        .unwrap()
        .next_page_token
        .expect("two changes, pages of one");
    let mut cross = diff_request(between(&start, "main"), Some(2));
    cross.page_token = Some(commit_token);
    assert!(matches!(
        db.diff_page(&cross).await.unwrap_err(),
        OmniError::ChangeCursorRejected { .. }
    ));
    assert!(matches!(
        db.commit_changes_page(
            &pair.graph_commit_id,
            &ChangeFeedScope::default(),
            Some(&token),
            Some(1),
            None,
        )
        .await
        .unwrap_err(),
        OmniError::ChangeCursorRejected { .. }
    ));
}

/// Issue 1236: a stacked branch's parent is fast-forward merged into main and
/// deleted. The parent's commits stay readable through main, which retains
/// them: `commit changes`, the change feed from the start and after the
/// parent's commit, and a read at the commit open the retired incarnation by
/// exact commit, as merge does. A commit no live branch retains stays unread.
#[tokio::test]
async fn stacked_branch_reads_survive_its_parents_delete_issue_1236() {
    use omnigraph::changes::ChangeOpKind::Insert;
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedScope, ChangeFeedStart};
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("a").await.unwrap();
    let a1 = write_on(&db, "a", "insert_person", &person("Una", 5)).await;
    db.branch_create_from("a", "b").await.unwrap();
    let b1 = write_on(&db, "b", "insert_person", &person("Bea", 7)).await;
    // A child with no commit of its own: its head row still names `a`.
    db.branch_create_from("a", "kid").await.unwrap();
    // A handle bound to `a` before the delete captured a1 as its head.
    let uri = dir.path().to_str().unwrap();
    let stale = helpers::session(Omnigraph::open(uri).await.unwrap());
    stale.sync_branch("a").await.unwrap();
    let merged = db.branch_merge("a", "main").await.unwrap();
    assert_eq!(
        merged.outcome,
        omnigraph::db::MergeOutcome::FastForward,
        "main adopts a's commit"
    );
    db.branch_delete("a").await.unwrap();

    let scope = ChangeFeedScope::default();
    for (commit, name) in [(&a1, "Una"), (&b1, "Bea")] {
        let page = db
            .commit_changes_page(&commit.graph_commit_id, &scope, None, None, None)
            .await
            .unwrap();
        assert_eq!(
            diff_ops(&page.block.changes),
            vec![("Person".to_string(), name.to_string(), Insert)]
        );
    }

    for position in [
        ChangeFeedPosition::Start(ChangeFeedStart::Beginning),
        ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(a1.graph_commit_id.clone())),
    ] {
        let page = db
            .poll_change_feed(feed_request(Some("b"), position))
            .await
            .unwrap();
        assert!(
            page.blocks
                .iter()
                .any(|block| diff_ops(&block.changes).contains(&(
                    "Person".to_string(),
                    "Bea".to_string(),
                    Insert
                ))),
            "the feed of b reports b's own commit"
        );
    }

    db.snapshot_of(ReadTarget::snapshot(omnigraph::db::SnapshotId::new(
        a1.graph_commit_id.clone(),
    )))
    .await
    .unwrap();

    // The feed of the live child that wrote nothing: its head is a1.
    let page = db
        .poll_change_feed(feed_request(
            Some("kid"),
            ChangeFeedPosition::Start(ChangeFeedStart::Beginning),
        ))
        .await
        .unwrap();
    assert!(
        page.blocks
            .iter()
            .any(|block| diff_ops(&block.changes).contains(&(
                "Person".to_string(),
                "Una".to_string(),
                Insert
            ))),
        "the feed of a child with no commit of its own reports the parent's commit"
    );

    // The handle that captured a1 as its head before the delete.
    stale
        .snapshot_of(ReadTarget::snapshot(omnigraph::db::SnapshotId::new(
            a1.graph_commit_id.clone(),
        )))
        .await
        .unwrap();
    let page = stale
        .commit_changes_page(&a1.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        diff_ops(&page.block.changes),
        vec![("Person".to_string(), "Una".to_string(), Insert)]
    );

    // A reclaimed name cannot stand in for the retired incarnation: the exact
    // commit still opens after `a` is recreated.
    db.branch_create("a").await.unwrap();
    db.commit_changes_page(&a1.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap();

    // A commit that no live branch retains stays not found, naming the
    // caller's spelling and never the deleted branch.
    db.branch_create("gone").await.unwrap();
    let on_gone = write_on(&db, "gone", "insert_person", &person("Gil", 31)).await;
    db.branch_delete("gone").await.unwrap();
    let error = db
        .commit_changes_page(&on_gone.graph_commit_id, &scope, None, None, None)
        .await
        .unwrap_err();
    match error {
        OmniError::ReadTargetNotFound { target } => {
            assert_eq!(target, on_gone.graph_commit_id, "the caller's spelling")
        }
        other => panic!("expected ReadTargetNotFound of the commit id, got {other:?}"),
    }
}

/// A different physical value needs a byte comparison, then a changed row
/// needs both images. Only the comparison may stop at the first difference.
#[tokio::test]
async fn change_images_compare_large_blobs_through_the_first_differing_range() {
    use base64::Engine as _;
    use lance_io::utils::tracking_store::IOTracker;
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, BLOB_DOC_SCHEMA).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Document","data":{"title":"doc"}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let width = omnigraph::BLOB_READ_RANGE_MAX_BYTES;
    let size = 2 * width + 1;
    let cell = helpers::node_blob_cell("Document", "doc", "payload");
    let mut original = vec![1; size as usize];
    db.put_blob_at_as("main", cell.clone(), original.clone().into(), None, None)
        .await
        .unwrap();
    // Two inputs share one range window. Include both sides of the
    // boundary so a one-byte difference cannot be missed or read ahead.
    let pair = width / 2;
    for (at, compared) in [
        (0, pair),
        (pair - 1, pair),
        (pair, 2 * pair),
        (size - 1, size),
    ] {
        let mut changed = original.clone();
        changed[at as usize] ^= 1;
        let omnigraph::BlobWriteOutcome::Managed { commit, .. } = db
            .put_blob_at_as("main", cell.clone(), changed.clone().into(), None, None)
            .await
            .unwrap()
        else {
            panic!("expected a Blob receipt")
        };
        let fresh = helpers::session(Omnigraph::open(uri).await.unwrap());
        let probes = QueryIoProbes {
            table_wrapper: Some(Arc::new(IOTracker::default())),
            ..Default::default()
        };
        let stores = probes.table_stores.clone();
        let page = with_query_io_probes(
            probes,
            fresh.commit_changes_page(
                &commit.graph_commit_id,
                &Default::default(),
                None,
                None,
                None,
            ),
        )
        .await
        .unwrap();
        assert_eq!(page.block.changes.len(), 1);
        let update = &page.block.changes[0];
        for (image, expected) in [(&update.before, &original), (&update.after, &changed)] {
            let data = image.as_ref().unwrap().properties["payload"]
                .as_str()
                .unwrap()
                .strip_prefix("base64:")
                .unwrap();
            assert!(
                base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .unwrap()
                    == *expected
            );
        }
        let ranges = stores
            .stores()
            .into_iter()
            .flat_map(|s| s.io_stats_incremental().requests)
            .filter(|request| request.path.as_ref().ends_with(".blob"))
            .filter_map(|request| request.range)
            .collect::<Vec<_>>();
        let bytes = ranges.iter().map(|r| r.end - r.start).sum::<u64>();
        eprintln!("first difference={at} payload bytes read={bytes}");
        assert!(
            ranges.iter().all(|r| r.end - r.start <= width),
            "{ranges:?}"
        );
        assert_eq!(bytes, 2 * (size + compared), "{ranges:?}");
        original = changed;
    }
}

/// The byte cutoff is defined by the SDK serialization, including escaped
/// strings and the padded base64 length. A non-admitted value stays lazy.
#[tokio::test]
async fn change_page_packs_the_exact_wire_length_before_reading_the_next_large_value() {
    use base64::Engine as _;
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), BLOB_DOC_SCHEMA)
            .await
            .unwrap(),
    );
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedStart};
    let lineage = db.settings().change_lineage();
    let start = db
        .prepare_change_feed(
            feed_request(None, ChangeFeedPosition::Start(ChangeFeedStart::Now)),
            &mut |_| true,
            lineage,
        )
        .await
        .unwrap()
        .collect_with_limit(0)
        .await
        .unwrap();
    assert!(start.blocks.is_empty());
    let (cursor, true) = boundary_cursor(&start) else {
        panic!("unexpected feed backlog")
    };
    let raw = vec![11; 2 * omnigraph::BLOB_READ_RANGE_MAX_BYTES as usize + 2];
    let encoded = format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(&raw)
    );
    let input = format!(
        "{}\n{}",
        serde_json::json!({"type":"Document","data":{"title":"a\"λ\\"}}),
        serde_json::json!({"type":"Document","data":{"title":"b","payload":encoded}})
    );
    let receipt = db
        .load_with_receipt("main", &input, LoadMode::Append)
        .await
        .unwrap();
    let id = &receipt.commit.graph_commit_id;
    let scope = ChangeFeedScope::default();
    let full = db
        .commit_changes_page(id, &scope, None, None, Some(32 << 20))
        .await
        .unwrap();
    let rows = &full.block.changes;
    assert_eq!(rows.len(), 2);
    assert!(rows[1].after.as_ref().unwrap().properties["payload"].as_str() == Some(&encoded));
    let exact = rows
        .iter()
        .map(|r| serde_json::to_vec(r).unwrap().len() as u64)
        .sum::<u64>();
    let probes = MergeWriteProbes::default();
    let short = with_merge_write_probes(
        probes.clone(),
        db.commit_changes_page(id, &scope, None, None, Some(exact - 1)),
    )
    .await
    .unwrap();
    assert_eq!(short.block.changes.len(), 1);
    assert_eq!(short.block.changes[0].id, rows[0].id);
    assert_eq!(
        probes.blob_payload_read_calls(),
        0,
        "payload fetched for a row that does not fit"
    );
    let token = short.next_page_token.as_deref().unwrap();
    let next = db
        .commit_changes_page(id, &scope, Some(token), None, Some(1))
        .await
        .unwrap();
    assert!(next.block.changes == rows[1..]);
    assert!(next.next_page_token.is_none());
    let fits = db
        .commit_changes_page(id, &scope, None, None, Some(exact))
        .await
        .unwrap();
    assert!(fits.block.changes == *rows);
    assert!(fits.next_page_token.is_none());

    // A packing target admits one large change. Collection is a separate
    // decision. Refusal must not fetch the image or consume the page token.

    use lance_io::utils::tracking_store::IOTracker;
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    use std::sync::Arc;

    async fn collect<T>(
        probes: &QueryIoProbes,
        need: u64,
        limit: u64,
        bytes: u64,
        attempt: impl Future<Output = Result<T, omnigraph::error::OmniError>>,
    ) -> Option<T> {
        // Exclude selection, which can legitimately compare existing values.
        let observed = || {
            probes
                .table_stores
                .stores()
                .into_iter()
                .flat_map(|store| store.io_stats_incremental().requests)
                .filter(|req| req.path.as_ref().ends_with(".blob"))
                .filter_map(|req| req.range)
                .map(|r| r.end - r.start)
                .sum::<u64>()
        };
        let _ = observed();
        let answer = attempt.await;
        let read = observed();
        eprintln!("collection need={need} limit={limit} payload={read}");
        if limit == need {
            assert_eq!(read, bytes);
            return Some(answer.unwrap());
        }
        assert_eq!(read, 0);
        let Err(omnigraph::error::OmniError::ResourceLimitExceeded {
            resource,
            limit: cap,
            actual,
        }) = answer
        else {
            panic!("expected a typed collection refusal for {need} bytes")
        };
        assert_eq!(resource, "collected_change_bytes");
        assert_eq!((cap, actual), (limit, need));
        None
    }
    let probes = QueryIoProbes {
        table_wrapper: Some(Arc::new(IOTracker::default())),
        ..Default::default()
    };
    let bytes = raw.len() as u64;
    let solo = serde_json::to_vec(&rows[1]).unwrap().len() as u64;
    for limit in [solo - 1, solo] {
        let plan = with_query_io_probes(
            probes.clone(),
            db.prepare_commit_changes(id, &scope, Some(token), None, Some(1), lineage),
        )
        .await
        .unwrap();
        if let Some(page) =
            collect(&probes, solo, limit, bytes, plan.collect_with_limit(limit)).await
        {
            assert!(page.block.changes == rows[1..]);
            assert!(page.next_page_token.is_none());
        }
    }
    let parent = full.block.cause.parent_commit_id.as_deref().unwrap();
    let mut request = diff_request(between(parent, id), None);
    request.max_bytes = Some(exact);
    for limit in [exact - 1, exact] {
        let plan = with_query_io_probes(
            probes.clone(),
            db.prepare_diff_page(&request, None, lineage),
        )
        .await
        .unwrap();
        if let Some(page) =
            collect(&probes, exact, limit, bytes, plan.collect_with_limit(limit)).await
        {
            assert!(page.changes == *rows);
            assert!(page.next_page_token.is_none());
        }
    }
    // The second block uses the same payload as its before-image.
    // Check the whole poll before reading either block.
    db.clear_blob_at_as(
        "main",
        helpers::node_blob_cell("Document", "b", "payload"),
        None,
        None,
    )
    .await
    .unwrap();
    let mut poll = feed_request(None, ChangeFeedPosition::Cursor(cursor));
    poll.max_bytes = Some(32 << 20);
    let complete = db.poll_change_feed(poll.clone()).await.unwrap();
    assert_eq!(complete.blocks.len(), 2);
    let total = complete
        .blocks
        .iter()
        .flat_map(|b| &b.changes)
        .map(|r| serde_json::to_vec(r).unwrap().len() as u64)
        .sum::<u64>();
    for limit in [total - 1, total] {
        let plan = with_query_io_probes(
            probes.clone(),
            db.prepare_change_feed(poll.clone(), &mut |_| true, lineage),
        )
        .await
        .unwrap();
        if let Some(page) = collect(
            &probes,
            total,
            limit,
            2 * bytes,
            plan.collect_with_limit(limit),
        )
        .await
        {
            assert!(page.blocks == complete.blocks);
            assert_eq!(boundary_cursor(&page), boundary_cursor(&complete));
        }
    }
}

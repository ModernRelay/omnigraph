//! Tests for the direct-publish write path. Mutations and loads capture one
//! branch-wide authority token, prepare exact per-table transactions, then
//! acquire the root-shared schema → branch → sorted-table gates, revalidate,
//! arm identity-bearing recovery-v9, commit the table effects, and publish once
//! under the same exact-head/table precondition.
//!
//! What this file covers:
//! - No `__run__*` branches are created by load or mutate.
//! - Cancellation of a mutation future leaves no graph-level state.
//! - A pre-effect branch-authority change makes a mutation or load of any kind
//!   discard and fully reprepare with a bounded retry; strict insert conflicts
//!   return `KeyConflict`. Post-effect failures require recovery.
//! - Failed mutations and loads leave the target unchanged.
//! - Multi-statement mutations are atomic (one commit per query).
//! - actor_id propagates through to the commit graph.
#![recursion_limit = "512"]

mod helpers;

use arrow_array::Array;
use lance::Dataset;
use omnigraph::db::commit_graph::CommitGraph;
use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::error::OmniError;
use omnigraph::instrumentation::{StageWriteProbes, with_stage_write_probes};
use omnigraph::loader::LoadMode;
use omnigraph::{BlobCell, ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy};

use helpers::*;

#[tokio::test]
async fn actor_named_types_remain_customer_owned_and_writable() {
    for type_name in ["Actor", "OmniActor"] {
        let dir = tempfile::tempdir().unwrap();
        let schema = format!("node {type_name} {{\n  actorId: String @key\n}}\n");
        let db = helpers::session(
            Omnigraph::init(dir.path().to_str().unwrap(), &schema)
                .await
                .unwrap(),
        );
        let data = serde_json::json!({"type": type_name, "data": {"actorId": "customer"}});
        db.load_jsonl(&data.to_string(), LoadMode::Overwrite)
            .await
            .unwrap();
        let mutation =
            format!("query insert_actor() {{ insert {type_name} {{ actorId: \"inserted\" }} }}");
        let result = db
            .mutate(
                "main",
                &mutation,
                "insert_actor",
                &std::collections::HashMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(result.affected_nodes, 1);
        let query =
            format!("query actors() {{ match {{ $a: {type_name} }} return {{ $a.actorId }} }}");
        let rows = db
            .query(
                ReadTarget::branch("main"),
                &query,
                "actors",
                &std::collections::HashMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(rows.num_rows(), 2);
        assert_eq!(db.catalog().node_types.len(), 1);
        assert_eq!(db.schema_source().as_str(), schema);
    }
}

/// `omnigraph load` (no `--branch`) writes directly to the target — no
/// `__run__*` staging branch is created on success.
#[tokio::test]
async fn load_does_not_create_run_branch() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap());

    db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();

    assert_eq!(db.branch_list().await.unwrap(), vec!["main".to_string()]);
    assert!(
        !std::path::Path::new(&format!("{}/_graph_runs.lance", uri)).exists(),
        "run state machine should not write _graph_runs.lance",
    );

    let qr = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap();
    assert_eq!(qr.num_rows(), 1);
}

/// `omnigraph mutate` writes directly to the target. After the call,
/// `branch_list()` shows only `main`; no run record exists.
#[tokio::test]
async fn mutation_does_not_create_run_branch() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;

    let result = db
        .mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_nodes, 1);

    assert_eq!(db.branch_list().await.unwrap(), vec!["main".to_string()]);
    assert!(
        !std::path::Path::new(&format!("{}/_graph_runs.lance", uri)).exists(),
        "run state machine should not write _graph_runs.lance",
    );
}

/// A write group whose selection is a traversal runs it against the write's
/// snapshot: when it selects no row the write stages nothing and publishes no
/// commit, and when it selects rows it publishes exactly one.
#[tokio::test]
async fn traversal_selection_publishes_once_or_not_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    let query = "query age_friends($name: String) { \
                 match { $p: Person, $p knows $f, $p.name = $name } \
                 update $f set { age: 1 } }";
    let head = head_commit_id(uri).await;

    let none = db
        .mutate_with_receipt(
            "main",
            query,
            "age_friends",
            &params(&[("$name", "Nobody")]),
        )
        .await
        .unwrap();
    assert_eq!(
        (none.result.affected_nodes, none.result.affected_edges),
        (0, 0)
    );
    assert!(
        none.commit.is_none(),
        "an empty selection publishes nothing"
    );
    assert_eq!(head_commit_id(uri).await, head);

    let some = db
        .mutate_with_receipt("main", query, "age_friends", &params(&[("$name", "Alice")]))
        .await
        .unwrap();
    assert_eq!(some.result.affected_nodes, 2, "Alice knows Bob and Charlie");
    let commit = some.commit.expect("an effectful selection publishes once");
    assert_eq!(commit.parent_commit_id.as_deref(), Some(head.as_str()));
    assert_eq!(head_commit_id(uri).await, commit.graph_commit_id);
}

/// An update that changes no stored value stages nothing, so a write of
/// only such updates publishes no commit, while it still reports the entities
/// it selected. Equality is the fixed value order: a null equals a null and
/// `-0.0` differs from `0.0`. Covered: the sole update's column patch, an
/// update whose value reads the row, two updates of one selection (the
/// pending-union path), an edge update, and a selection where only some rows
/// change, which stages and publishes just those.
#[tokio::test]
async fn an_update_that_changes_no_stored_value_publishes_nothing() {
    use base64::Engine as _;
    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    n: I64?
    x: F64?
    tags: [String]?
    emb: Vector(3)?
    note: String?
    file: Blob?
}
edge Cites: Doc -> Doc { w: I64? }
"#;
    const WRITES: &str = r#"
query same_scalars() {
    match { $d: Doc, $d.slug = "d1" }
    update $d set { n: 1, x: 0.0, tags: ["a"], emb: [1.0, 2.0, 3.0], note: null }
}
query copy_n() {
    match { $d: Doc, $d.slug = "d1" }
    update $d set { n: $d.n }
}
query two_statements() {
    match { $d: Doc, $d.slug = "d1" }
    update $d set { n: 1 }
    update $d set { note: null }
}
query same_weight() {
    match { $a: Doc, $a $k:cites $b }
    update $k set { w: 5 }
}
query negative_zero() {
    match { $d: Doc, $d.slug = "d1" }
    update $d set { x: -0.0 }
}
query every_n_one() {
    match { $d: Doc }
    update $d set { n: 1 }
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    let file = format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(vec![7_u8; 64])
    );
    let data = [
        serde_json::json!({"type": "Doc", "data": {"slug": "d1", "n": 1, "x": 0.0,
            "tags": ["a"], "emb": [1.0, 2.0, 3.0], "file": file}}),
        serde_json::json!({"type": "Doc", "data": {"slug": "d2", "n": 2}}),
        serde_json::json!({"edge": "Cites", "from": "d1", "to": "d2", "data": {"w": 5}}),
    ]
    .iter()
    .map(ToString::to_string)
    .collect::<Vec<_>>()
    .join("\n");
    db.load_jsonl(&data, LoadMode::Overwrite).await.unwrap();

    for (name, nodes, edges) in [
        ("same_scalars", 1, 0),
        ("copy_n", 1, 0),
        ("two_statements", 2, 0),
        ("same_weight", 0, 1),
    ] {
        let head = head_commit_id(uri).await;
        let receipt = db
            .mutate_with_receipt("main", WRITES, name, &params(&[]))
            .await
            .unwrap();
        assert_eq!(
            (receipt.result.affected_nodes, receipt.result.affected_edges),
            (nodes, edges),
            "{name} reports the entities it selected"
        );
        assert!(
            receipt.commit.is_none(),
            "{name} changes no stored value and publishes nothing"
        );
        assert_eq!(head_commit_id(uri).await, head, "{name} moved the head");
    }

    // `-0.0` is a different stored value from `0.0`.
    let head = head_commit_id(uri).await;
    let receipt = db
        .mutate_with_receipt("main", WRITES, "negative_zero", &params(&[]))
        .await
        .unwrap();
    let commit = receipt.commit.expect("-0.0 over 0.0 changes the value");
    assert_eq!(commit.parent_commit_id.as_deref(), Some(head.as_str()));

    // Only d2 changes: the write publishes once and reports both selected.
    let head = head_commit_id(uri).await;
    let receipt = db
        .mutate_with_receipt("main", WRITES, "every_n_one", &params(&[]))
        .await
        .unwrap();
    assert_eq!(receipt.result.affected_nodes, 2);
    let commit = receipt.commit.expect("d2's n changes");
    assert_eq!(commit.parent_commit_id.as_deref(), Some(head.as_str()));
    let again = db
        .mutate_with_receipt("main", WRITES, "every_n_one", &params(&[]))
        .await
        .unwrap();
    assert!(again.commit.is_none(), "a repeat of it changes nothing");
}

/// A failed mutation (validation error mid-query) leaves the target branch's
/// observable state unchanged. There is nothing for cleanup to delete.
#[tokio::test]
async fn failed_mutation_leaves_target_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let err = db
        .mutate(
            "main",
            MUTATION_QUERIES,
            "add_friend",
            &params(&[("$from", "Alice"), ("$to", "Missing")]),
        )
        .await
        .unwrap_err();
    match err {
        OmniError::Manifest(message) => assert!(message.message.contains("not found")),
        other => panic!("unexpected error: {}", other),
    }

    let qr = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "friends_of",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap();
    assert_eq!(qr.num_rows(), 2);

    assert_eq!(db.branch_list().await.unwrap(), vec!["main".to_string()]);
}

/// A storage failure while a mutation stages its files is a definite
/// failure: the error keeps its storage cause and carries `Unpublished`, the
/// graph is unchanged, and the next write on the same handle publishes. The
/// fault is real backend I/O, a file planted where the table's `data/`
/// directory goes.
#[tokio::test]
async fn storage_failure_while_staging_is_definite_issue_1067() {
    use omnigraph::error::CompletionEvidence;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = session(Omnigraph::init(&uri, TEST_SCHEMA).await.unwrap());
    let person = snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .dataset_path
        .clone();
    let data_blocker = dir.path().join(person.trim_start_matches('/')).join("data");
    if data_blocker.is_dir() {
        std::fs::remove_dir(&data_blocker).expect("an empty table has no data files yet");
    }
    std::fs::write(&data_blocker, b"not a directory").unwrap();

    let error = mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "stranded")], &[("$age", 30)]),
    )
    .await
    .unwrap_err();
    assert!(
        error.storage_failure().is_some(),
        "the staged data-file write fails in storage: {error:?}"
    );
    assert_eq!(
        error.completion_evidence(),
        Some(CompletionEvidence::Unpublished),
        "a storage failure before publication is definite: {error:?}"
    );
    assert_eq!(count_rows(&db, "node:Person").await, 0);

    std::fs::remove_file(&data_blocker).unwrap();
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "after")], &[("$age", 31)]),
    )
    .await
    .expect("the next write on the same handle publishes");
    assert_eq!(count_rows(&db, "node:Person").await, 1);
}

/// A storage failure while the publisher writes the `__manifest`
/// transaction file, before Lance sends the manifest, is definite: the error
/// carries `Unpublished` and is not a publication in doubt, the graph is
/// unchanged, and the next write on the same handle publishes. This is the
/// shape of the 2026-10-19 containment, where one throttled transaction-file
/// PUT was answered in doubt. The fault is real backend I/O: a file planted
/// where `__manifest/_transactions/` goes.
#[tokio::test]
async fn publisher_failure_before_the_manifest_put_is_definite_issue_1067() {
    use omnigraph::error::CompletionEvidence;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = session(Omnigraph::init(&uri, TEST_SCHEMA).await.unwrap());
    let transactions = dir.path().join("__manifest/_transactions");
    let parked = dir.path().join("__manifest/_transactions.parked");
    assert!(transactions.is_dir(), "init wrote the genesis transaction");
    std::fs::rename(&transactions, &parked).unwrap();
    std::fs::write(&transactions, b"not a directory").unwrap();

    let error = mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "stranded")], &[("$age", 30)]),
    )
    .await
    .unwrap_err();
    assert!(
        !error.is_manifest_publish_in_doubt(),
        "no manifest request was sent: {error:?}"
    );
    assert_eq!(
        error.completion_evidence(),
        Some(CompletionEvidence::Unpublished),
        "a publisher failure before the manifest put is definite: {error:?}"
    );

    std::fs::remove_file(&transactions).unwrap();
    std::fs::rename(&parked, &transactions).unwrap();
    assert_eq!(count_rows(&db, "node:Person").await, 0);
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "after")], &[("$age", 31)]),
    )
    .await
    .expect("the next write on the same handle publishes");
    assert_eq!(count_rows(&db, "node:Person").await, 1);
}

/// `check` runs every validation and resolution a load would and writes nothing: it reports what it
/// would load, leaves the manifest and every table where they were, never forks a missing branch,
/// and refuses exactly what the real load refuses (a fault of the set as a whole, here an edge with
/// no endpoint).
// contract: write:8, write:5, E2, E3
#[tokio::test]
async fn load_check_reports_what_would_load_and_writes_nothing() {
    use omnigraph::loader::{LoadOptions, LoadOutcome};
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let head = head_commit_id(uri).await;
    let people_before = count_rows(&db, "node:Person").await;
    let check = LoadOptions {
        check: true,
        ..LoadOptions::default()
    };

    let valid = r#"{"type":"Person","data":{"name":"Zed","age":30}}
{"type":"Person","data":{"name":"Yan","age":31}}"#;
    for strict in [true, false] {
        let outcome = if strict {
            db.load_graph_batch_with_options_as("main", None, valid, LoadMode::Replace, None, check)
                .await
        } else {
            db.load_with_options_as("main", None, valid, LoadMode::Replace, None, check)
                .await
        }
        .unwrap();
        let LoadOutcome::Checked(report) = outcome else {
            panic!("a check does not publish")
        };
        assert_eq!(report.result.nodes_loaded["Person"], 2, "strict={strict}");
        assert!(
            !report.validated.is_empty(),
            "the judge ran: strict={strict}"
        );
        assert_eq!(report.diagnostics.rejected_total, 0);
        assert_eq!(
            report.diagnostics.timings.commit_ms, 0,
            "nothing was staged or published"
        );
    }
    assert_eq!(head_commit_id(uri).await, head, "a check publishes nothing");
    assert_eq!(count_rows(&db, "node:Person").await, people_before);

    // The same refusal as the load: an edge whose endpoint exists nowhere.
    let orphan = r#"{"edge":"Knows","from":"Nobody","to":"Alice","data":{}}"#;
    let refused_check = db
        .load_graph_batch_with_options_as("main", None, orphan, LoadMode::Replace, None, check)
        .await
        .unwrap_err();
    let refused_load = db
        .load_graph_batch_as("main", None, orphan, LoadMode::Replace, None)
        .await
        .unwrap_err();
    assert_eq!(refused_check.to_string(), refused_load.to_string());
    assert_eq!(head_commit_id(uri).await, head);

    // A check never forks the branch a load would create: it reads the base.
    let outcome = db
        .load_graph_batch_with_options_as(
            "main",
            Some("main"),
            valid,
            LoadMode::Replace,
            None,
            check,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, LoadOutcome::Checked(_)));
    let outcome = db
        .load_graph_batch_with_options_as(
            "scratch",
            Some("main"),
            valid,
            LoadMode::Replace,
            None,
            check,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, LoadOutcome::Checked(_)));
    assert!(
        !db.branch_list()
            .await
            .unwrap()
            .contains(&"scratch".to_string()),
        "a check created no branch"
    );
}

/// `skip` rejects record-level faults (an unparseable line, an unknown type, a value of the wrong
/// type), loads the rest as one atomic commit, and reports each rejected record by its line, up to
/// a bound past which the whole load refuses and publishes nothing. A fault of the set as a whole
/// is never skipped, and `skip` is refused with `overwrite`.
// contract: write:8, write:5, E2, E3
#[tokio::test]
async fn load_skip_rejects_record_faults_and_commits_the_rest_atomically() {
    use omnigraph::loader::{LoadOptions, LoadOutcome, OnError};
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let head = head_commit_id(uri).await;
    let people_before = count_rows(&db, "node:Person").await;
    let skip = |max_rejected| LoadOptions {
        check: false,
        on_error: OnError::Skip { max_rejected },
    };
    let source = [
        r#"{"type":"Person","data":{"name":"Ann2","age":1}}"#,
        "this is not json",
        r#"{"type":"Nope","data":{"name":"x"}}"#,
        r#"{"type":"Person","data":{"name":"Bob2","age":"old"}}"#,
        r#"{"type":"Person","data":{"name":"Cy2","age":3}}"#,
    ]
    .join("\n");

    let outcome = db
        .load_graph_batch_with_options_as("main", None, &source, LoadMode::Replace, None, skip(10))
        .await
        .unwrap();
    let LoadOutcome::Published(receipt) = outcome else {
        panic!("a skip load publishes")
    };
    assert_eq!(
        receipt.result.nodes_loaded["Person"], 2,
        "only the accepted records loaded"
    );
    assert_eq!(receipt.diagnostics.rejected_total, 3);
    let lines: Vec<usize> = receipt
        .diagnostics
        .rejected
        .iter()
        .map(|record| record.line)
        .collect();
    assert_eq!(
        lines,
        [2, 3, 4],
        "each rejected record is named by its source line"
    );
    assert!(
        receipt.diagnostics.rejected[0]
            .reason
            .contains("invalid strict JSON")
    );
    assert!(
        receipt.diagnostics.rejected[1]
            .reason
            .contains("unknown node type")
    );
    assert_eq!(count_rows(&db, "node:Person").await, people_before + 2);
    assert_ne!(
        head_commit_id(uri).await,
        head,
        "one commit published the accepted records"
    );

    // Past the bound the whole load refuses and publishes nothing.
    let head = head_commit_id(uri).await;
    let people = count_rows(&db, "node:Person").await;
    let error = db
        .load_graph_batch_with_options_as("main", None, &source, LoadMode::Replace, None, skip(2))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("more than 2 records were rejected"),
        "{error}"
    );
    assert_eq!(head_commit_id(uri).await, head);
    assert_eq!(count_rows(&db, "node:Person").await, people);

    // A fault of the set as a whole (an edge with no endpoint) is not a record fault: it is
    // never skipped, and nothing is published.
    let orphan = r#"{"edge":"Knows","from":"Nobody","to":"Alice","data":{}}"#;
    let error = db
        .load_graph_batch_with_options_as("main", None, orphan, LoadMode::Replace, None, skip(10))
        .await
        .unwrap_err();
    assert!(!error.to_string().contains("rejected"), "{error}");
    assert_eq!(head_commit_id(uri).await, head);

    // Overwrite would delete the entity a rejected record meant to replace.
    let error = db
        .load_graph_batch_with_options_as(
            "main",
            None,
            &source,
            LoadMode::Overwrite,
            None,
            skip(10),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("refused with mode overwrite"),
        "{error}"
    );
    // The ordinary JSON loader cannot resynchronize after a fault in its stream.
    let error = db
        .load_with_options_as("main", None, &source, LoadMode::Replace, None, skip(10))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("strict NDJSON door"), "{error}");
    assert_eq!(head_commit_id(uri).await, head);
}

/// A `skip` load classifies a fault by whose it is, not by the stage that notices it: every
/// per-record constraint (`@range`, an enum, `@check`, a missing required property, an unknown
/// property, a missing key, a value of the wrong type) is rejected by line with its reason, and an
/// edge whose endpoint was rejected is rejected with it (`endpoint rejected at line N`) and counted
/// against the bound, where it used to refuse the whole load for an unrelated reason. One commit
/// publishes the rest; a bound one short of the rejects refuses and publishes nothing.
// contract: write:8, E2, E3
#[tokio::test]
async fn load_skip_rejects_each_per_record_fault_and_cascades_to_edges_of_rejected_nodes() {
    use omnigraph::loader::{LoadOptions, LoadOutcome, OnError};
    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    title: String
    score: I32?
    kind: enum(a, b)?
    code: String?
    @range(score, 0..100)
    @check(code, "^[A-Z]+$")
}
node Tag { name: String @key }
edge Has: Doc -> Tag
"#;
    // Cases as data: a record that carries one fault of its own, and what the reason says.
    let cases: &[(&str, &str, &str)] = &[
        (
            "range",
            r#"{"type":"Doc","data":{"slug":"d-range","title":"t","score":999}}"#,
            "@range violation",
        ),
        (
            "enum",
            r#"{"type":"Doc","data":{"slug":"d-enum","title":"t","kind":"z"}}"#,
            "invalid enum value",
        ),
        (
            "check",
            r#"{"type":"Doc","data":{"slug":"d-check","title":"t","code":"abc"}}"#,
            "@check violation",
        ),
        (
            "missing required property",
            r#"{"type":"Doc","data":{"slug":"d-title"}}"#,
            "title",
        ),
        (
            "unknown property",
            r#"{"type":"Doc","data":{"slug":"d-unknown","title":"t","nickname":"x"}}"#,
            "unknown input field 'nickname'",
        ),
        (
            "missing key",
            r#"{"type":"Doc","data":{"title":"t"}}"#,
            "slug",
        ),
        (
            "value of the wrong type",
            r#"{"type":"Doc","data":{"slug":"d-type","title":"t","score":"high"}}"#,
            "score",
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    let uri = dir.path().to_str().unwrap();
    let head = head_commit_id(uri).await;
    let skip = |max_rejected| LoadOptions {
        check: false,
        on_error: OnError::Skip { max_rejected },
    };

    let mut lines = vec![
        r#"{"type":"Tag","data":{"name":"t1"}}"#.to_string(),
        r#"{"type":"Doc","data":{"slug":"ok","title":"fine","score":5}}"#.to_string(),
    ];
    let mut expected: Vec<(usize, String)> = Vec::new();
    for (label, record, reason) in cases {
        lines.push((*record).to_string());
        expected.push((lines.len(), format!("{label}: {reason}")));
    }
    let range_line = 3; // the first case, after the tag and the good doc
    // An edge to the node rejected for `@range`, and an edge between accepted records.
    lines.push(r#"{"edge":"Has","from":"d-range","to":"t1","data":{}}"#.to_string());
    let cascaded_line = lines.len();
    lines.push(r#"{"edge":"Has","from":"ok","to":"t1","data":{}}"#.to_string());
    let source = lines.join("\n");

    let outcome = db
        .load_graph_batch_with_options_as(
            "main",
            None,
            &source,
            LoadMode::Replace,
            None,
            skip(cases.len() + 1),
        )
        .await
        .unwrap();
    let LoadOutcome::Published(receipt) = outcome else {
        panic!("the accepted records publish")
    };
    assert_eq!(receipt.result.nodes_loaded["Doc"], 1);
    assert_eq!(receipt.result.nodes_loaded["Tag"], 1);
    assert_eq!(receipt.result.edges_loaded["Has"], 1);
    assert_eq!(receipt.diagnostics.rejected_total, cases.len() + 1);
    let rejected = &receipt.diagnostics.rejected;
    assert!(
        rejected.windows(2).all(|pair| pair[0].line < pair[1].line),
        "listed by line, whichever stage found them: {rejected:?}"
    );
    for ((line, label_reason), record) in expected.iter().zip(rejected) {
        let (label, reason) = label_reason.split_once(": ").unwrap();
        assert_eq!(record.line, *line, "{label}");
        assert!(
            record.reason.contains(reason),
            "{label}: the reason names the fault: {}",
            record.reason
        );
        assert!(
            !record.reason.starts_with("line "),
            "{label}: the line is its own field: {}",
            record.reason
        );
    }
    let cascade = rejected.last().unwrap();
    assert_eq!(cascade.line, cascaded_line);
    assert_eq!(
        cascade.reason,
        format!("endpoint rejected at line {range_line}")
    );
    assert_ne!(
        head_commit_id(uri).await,
        head,
        "one commit published the rest"
    );
    assert_eq!(count_rows(&db, "node:Doc").await, 1);

    // The cascaded edge counts against the bound: one short refuses, and publishes nothing.
    let head = head_commit_id(uri).await;
    let error = db
        .load_graph_batch_with_options_as(
            "main",
            None,
            &source,
            LoadMode::Replace,
            None,
            skip(cases.len()),
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(&format!("more than {} records were rejected", cases.len())),
        "{error}"
    );
    assert_eq!(head_commit_id(uri).await, head);

    // A rejected replacement can name an existing node by id or by key.
    // When they disagree, edges to either one must be rejected, in either order.
    let stale = r#"{"edge":"Has","id":"stale","from":"ok","to":"t1"}"#;
    let other = r#"{"edge":"Has","id":"second","from":"other","to":"t1"}"#;
    let conflict = r#"{"type":"Doc","id":"ok","data":{"slug":"other","title":"replacement"}}"#;
    let extra = r#"{"type":"Doc","extra":true,"data":{"slug":"ok","title":"replacement"}}"#;
    let mistyped = r#"{"type":"Doc","id":"ok","data":{"slug":42,"title":"replacement"}}"#;
    for records in [
        &[stale, extra][..],
        &[stale, mistyped],
        &[stale, conflict, other],
        &[other, conflict, stale],
    ] {
        let source = records.join("\n");
        let total = records.len();
        for check in [false, true] {
            let load = |max_rejected| {
                db.load_graph_batch_with_options_as(
                    "main",
                    None,
                    &source,
                    LoadMode::Replace,
                    None,
                    LoadOptions {
                        check,
                        ..skip(max_rejected)
                    },
                )
            };
            let report = match load(total).await.unwrap() {
                LoadOutcome::Checked(report) if check => report,
                LoadOutcome::NothingAccepted(report) if !check => report,
                _ => panic!("expected all records rejected for {source}"),
            };
            assert_eq!(report.diagnostics.rejected_total, total);
            assert_eq!(report.diagnostics.rejected.len(), total);
            for (index, record) in report.diagnostics.rejected.iter().enumerate() {
                assert_eq!(record.line, index + 1);
                if record.line != 2 {
                    assert_eq!(record.reason, "endpoint rejected at line 2");
                }
            }
            let error = load(total - 1).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("more than {} records were rejected", total - 1)),
                "{error}"
            );
            assert_eq!(head_commit_id(uri).await, head);
        }
    }
    assert_eq!(count_rows(&db, "edge:Has").await, 1);
}

/// Rust: both JSON load doors and the check/skip receipts, including the
/// original line numbers after errors discovered by the snapshot lookup.
// contract: write:8, write:5, E2, E3
#[tokio::test]
async fn load_upsert_fills_only_omissions_before_check_and_skip_issue_1278() {
    use omnigraph::loader::{LoadOptions, LoadOutcome, OnError};
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = r#"
node Doc { slug: String @key title: String note: String? }
edge Cites: Doc -> Doc { weight: I64 note: String? @key(@src, @dst) }
node Unkeyed { title: String }
"#;
    let db = helpers::session(Omnigraph::init(uri, schema).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"one","title":"first","note":"old"}}
{"type":"Doc","data":{"slug":"two","title":"second","note":"keep"}}
{"edge":"Cites","from":"one","to":"two","data":{"weight":3,"note":"old"}}"#,
        LoadMode::Insert,
    )
    .await
    .unwrap();
    let head = head_commit_id(uri).await;
    let incomplete = r#"{"type":"Doc","data":{"slug":"new"}}"#;
    let explicit_null = r#"{"type":"Doc","data":{"slug":"one","title":null}}"#;
    let unkeyed = r#"{"type":"Unkeyed","id":"id1","data":{"title":"first"}}"#;
    let invalid = r#"{"type":"Doc","data":{"slug":"one","note":42}}"#;
    let duplicate = r#"{"type":"Doc","data":{"slug":"one","note":null,"note":"second"}}"#;
    let wrong_id = r#"{"edge":"Cites","from":"one","to":"two","id":"wrong","data":{"weight":4}}"#;
    for (fault, field) in [
        (incomplete, "title"),
        (explicit_null, "title"),
        (unkeyed, "@key"),
        (invalid, "note"),
        (duplicate, "duplicate JSON member"),
        (wrong_id, "explicit id"),
    ] {
        let source = format!(
            "{}\n{fault}",
            r#"{"type":"Doc","id":"two","data":{"slug":"two","title":"must not publish"}}"#
        );
        for strict in [false, true] {
            let error = if strict {
                db.load_graph_batch("main", &source, LoadMode::Upsert).await
            } else {
                db.load_jsonl(&source, LoadMode::Upsert).await
            }
            .unwrap_err();
            assert!(error.to_string().contains(field), "{error}");
        }
    }
    assert_eq!(head_commit_id(uri).await, head);
    let source = [
        r#"{"type":"Doc","data":{"slug":"bad","title":1}}"#,
        r#"{"type":"Doc","data":{"slug":"one","note":null}}"#,
        incomplete,
        r#"{"edge":"Cites","from":"new","to":"one","data":{"weight":2}}"#,
        r#"{"type":"Doc","data":{"slug":"two","title":"retitled"}}"#,
        r#"{"type":"Doc","data":{"slug":"fresh","title":"added"}}"#,
        r#"{"edge":"Cites","from":"one","to":"two","data":{"note":"changed"}}"#,
    ]
    .join("\n");
    for check in [true, false] {
        let options = LoadOptions {
            check,
            on_error: OnError::Skip { max_rejected: 3 },
        };
        let outcome = db
            .load_graph_batch_with_options_as(
                "main",
                None,
                &source,
                LoadMode::Upsert,
                None,
                options,
            )
            .await
            .unwrap();
        let diagnostics = match outcome {
            LoadOutcome::Checked(report) if check => {
                assert_eq!(head_commit_id(uri).await, head);
                report.diagnostics
            }
            LoadOutcome::Published(report) if !check => {
                assert_eq!(report.result.nodes_loaded["Doc"], 3);
                assert_eq!(report.result.edges_loaded["Cites"], 1);
                report.diagnostics
            }
            other => panic!("unexpected outcome: {other:?}"),
        };
        let rejected = diagnostics.rejected;
        assert_eq!(
            rejected.iter().map(|r| r.line).collect::<Vec<_>>(),
            [1, 3, 4]
        );
        assert!(rejected[1].reason.contains("title"));
        assert_eq!(rejected[2].reason, "endpoint rejected at line 3");
    }
    // Streamed JSON and NDJSON use the same omission mask.
    db.load_jsonl(
        r#"{"type":"Doc","id":"two",
            "data":{"slug":"two","title":"final"}}
{"edge":"Cites","from":"one","to":"two","id":"[\"one\",\"two\"]","data":{"weight":4}}"#,
        LoadMode::Upsert,
    )
    .await
    .unwrap();
    let result = query_main(
        &db,
        r#"query verify() { match {
            $a: Doc, $a.title = "first",
            $a.note is null,
            $a $e:cites $b,
            $e.note = "changed",
            $e.weight = 4,
            $b.note = "keep"
        } return { $b.title } }"#,
        "verify",
        &Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(first_column_sorted(&result), ["final"]);
}

/// A `skip` load that rejects every record publishes no commit and says so: the outcome is
/// `NothingAccepted`, the head does not move, and the rejects are reported. A load of no records at
/// all still publishes its empty commit (`G6`).
// contract: write:8, E2
#[tokio::test]
async fn load_skip_with_every_record_rejected_publishes_no_commit() {
    use omnigraph::loader::{LoadOptions, LoadOutcome, OnError};
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let head = head_commit_id(uri).await;
    let people = count_rows(&db, "node:Person").await;
    let source = [
        "this is not json",
        r#"{"type":"Person","data":{"name":"Bob2","age":"old"}}"#,
    ]
    .join("\n");
    let outcome = db
        .load_graph_batch_with_options_as(
            "main",
            None,
            &source,
            LoadMode::Replace,
            None,
            LoadOptions {
                check: false,
                on_error: OnError::Skip { max_rejected: 5 },
            },
        )
        .await
        .unwrap();
    let LoadOutcome::NothingAccepted(unpublished) = outcome else {
        panic!("every record rejected is not a published load")
    };
    assert_eq!(unpublished.diagnostics.rejected_total, 2);
    assert!(unpublished.result.nodes_loaded.is_empty());
    assert_eq!(head_commit_id(uri).await, head, "no commit was made");
    assert_eq!(count_rows(&db, "node:Person").await, people);
}

/// A memory refusal of a `load csv` names the setting that holds the limit, its environment variable,
/// its `--set` spelling and a value that would pass, read from the settings table: 100,000 nodes of
/// 27 MB track about 222 MB, more than the 150 MiB `query_memory_bytes` default admits. The value the
/// message names admits the load, within a refusal or two (a refusal after a raise names the next
/// value). The out-of-the-box limits are unchanged here.
// contract: E5
#[tokio::test]
async fn a_load_refusal_names_its_setting_env_var_and_a_value_that_passes() {
    use omnigraph::settings::{SettingId, SettingValue, Source};
    use omnigraph_compiler::query::file::LoadTarget;
    const SCHEMA: &str =
        "node Person { id: I64 @key name: String email: String? bio: String? age: I32? }";
    let dir = tempfile::tempdir().unwrap();
    let mut csv = String::from("id,name,email,bio,age\n");
    let bio = "lorem ipsum dolor sit amet ".repeat(8);
    for id in 0..100_000 {
        csv.push_str(&format!(
            "{id},Person {id},person{id}@example.com,\"{bio}\",{}\n",
            18 + id % 70
        ));
    }
    let csv_path = dir.path().join("people.csv");
    std::fs::write(&csv_path, &csv).unwrap();
    let source = format!("file://{}", csv_path.display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let graph_path = graph_dir.path().join("graph");
    let mut db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    // `load csv "<source>" into node:Person mode <mode> header`.
    let statement = |mode: &str| -> omnigraph::loader::CsvLoadRequest {
        omnigraph::loader::CsvLoadRequest {
            source: source.clone(),
            target: LoadTarget::Node("Person".into()),
            mode: match mode {
                "overwrite" => LoadMode::Overwrite,
                other => panic!("the test loads with overwrite, not {other}"),
            },
            delimiter: b',',
            header: true,
            columns: None,
        }
    };

    // The refusal a first load used to hit, with the setting explicit (an operator's choice stands):
    // it says which setting and what value would pass.
    db.set(
        SettingId::QueryMemoryBytes,
        &SettingValue::Integer(150 * 1024 * 1024),
        Source::Env,
    )
    .unwrap();
    let error = db
        .load_csv_as_with_receipt("main", &statement("overwrite"), None)
        .await
        .unwrap_err();
    let text = error.to_string();
    assert!(
        matches!(&error, OmniError::ResourceLimitExceeded { resource, limit, actual }
            if resource == "query_memory_bytes" && *limit == 150 * 1024 * 1024 && *actual > *limit),
        "{text}"
    );
    for named in [
        "`query_memory_bytes`",
        "OMNIGRAPH_QUERY_MEMORY_BYTES",
        "--set query_memory_bytes=",
    ] {
        assert!(text.contains(named), "the refusal names {named}: {text}");
    }
    // The value it names passes, within a refusal or two: a run that held the whole share in
    // one partition reported the floor, and a refusal after a raise names the next value.
    let mut named = text.clone();
    let mut receipt = None;
    for _ in 0..3 {
        let value: i64 = named
            .split("--set query_memory_bytes=")
            .nth(1)
            .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|digits| digits.parse().ok())
            .expect("the message states the value");
        db.set(
            SettingId::QueryMemoryBytes,
            &SettingValue::Integer(value),
            Source::Env,
        )
        .unwrap();
        match db
            .load_csv_as_with_receipt("main", &statement("overwrite"), None)
            .await
        {
            Ok(loaded) => {
                receipt = Some(loaded);
                break;
            }
            Err(error) => named = error.to_string(),
        }
    }
    let receipt = receipt.expect("the value the refusal names admits the load");
    assert_eq!(receipt.result.nodes_loaded["Person"], 100_000);
}

/// A JSONL load source over `load_source_max_bytes` is refused from its length alone, before the
/// parser sees a byte, at the file read the CLI uses and `check_load_source_len` (the server and CLI tests own
/// their doors; the embedded loaders are deliberately unbounded here), with the same `load_source_bytes` refusal, which names the setting and the
/// CSV bulk path, and publishes nothing. The payloads are not valid JSON (and the file not valid
/// UTF-8), so a refusal that came after parsing or reading would be a different error.
/// Rust: the property is "refused before work", which only a payload that cannot parse can show.
#[tokio::test]
async fn load_jsonl_source_over_load_source_max_bytes_is_refused_before_parse_issue_1612() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let head = head_commit_id(uri).await;
    let limited = with_setting(&db, "load_source_max_bytes", "64");

    let oversized = "{ not json ".repeat(10);
    assert!(oversized.len() > 64);
    let check = |error: OmniError| {
        assert!(
            matches!(
                &error,
                OmniError::ResourceLimitExceeded { resource, limit: 64, actual }
                    if resource == "load_source_bytes" && *actual > 64
            ),
            "expected the source-length refusal, got {error}"
        );
        let text = error.to_string();
        for named in [
            "load_source_max_bytes",
            "OMNIGRAPH_LOAD_SOURCE_MAX_BYTES",
            "load csv",
        ] {
            assert!(text.contains(named), "the refusal names {named}: {text}");
        }
    };

    // Source-length limits apply at the file and transport boundaries.
    let stream = limited
        .load("main", &oversized, LoadMode::Overwrite)
        .await
        .unwrap_err();
    assert!(
        !matches!(stream, OmniError::ResourceLimitExceeded { .. }),
        "the stream embedded loader is not source-bounded: {stream}"
    );

    // The file read the CLI door uses: a 128-byte file of invalid UTF-8 would fail the read as `Io`.
    let file = dir.path().join("big.jsonl");
    std::fs::write(&file, [0xffu8; 128]).unwrap();
    check(
        limited
            .read_load_source_file(file.to_str().unwrap())
            .unwrap_err(),
    );

    // A file of exactly the limit is read; one byte more is refused.
    std::fs::write(&file, "x".repeat(64)).unwrap();
    assert_eq!(
        limited
            .read_load_source_file(file.to_str().unwrap())
            .unwrap()
            .len(),
        64
    );
    std::fs::write(&file, "x".repeat(65)).unwrap();
    check(
        limited
            .read_load_source_file(file.to_str().unwrap())
            .unwrap_err(),
    );

    assert_eq!(head_commit_id(uri).await, head, "nothing was published");
}

/// Mutation text the parser refuses keeps its diagnostic through the engine
/// door, as read text does: the code and the position survive, and nothing
/// is published.
#[tokio::test]
async fn refused_mutation_text_keeps_its_parse_diagnostic() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let head = head_commit_id(uri).await;

    let err = db
        .mutate(
            "main",
            "query add() { insert Person { name \"Zed\" } }",
            "add",
            &params(&[]),
        )
        .await
        .unwrap_err();
    let diagnostic = err
        .diagnostic()
        .unwrap_or_else(|| panic!("a parse refusal carries its diagnostic: {err}"));
    assert_eq!(diagnostic.code.as_str(), "Q001");
    // The refused assignment starts at `name`, where the parser reports it.
    let position = diagnostic.position.expect("a parse refusal has a position");
    assert_eq!((position.line, position.column), (1, 31));

    assert_eq!(head_commit_id(uri).await, head);
}

/// Multi-statement mutations are atomic at the query boundary. The
/// `insert_person_and_friend` query inserts a person and an edge that
/// references it; both must land together (read-your-writes within the
/// query, single publish at the end).
#[tokio::test]
async fn multi_statement_mutation_is_atomic_with_read_your_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let result = db
        .mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person_and_friend",
            &mixed_params(&[("$name", "Eve"), ("$friend", "Alice")], &[("$age", 22)]),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_nodes, 1);
    assert_eq!(result.affected_edges, 1);

    // Both writes are visible after one publish.
    let person = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Eve")]),
        )
        .await
        .unwrap();
    assert_eq!(person.num_rows(), 1);

    let friends = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "friends_of",
            &params(&[("$name", "Eve")]),
        )
        .await
        .unwrap();
    assert_eq!(friends.num_rows(), 1);
}

/// Mid-query partial failure: op-1 stages a Person insert, op-2 fails
/// on referential integrity (validate_edge_insert_endpoints). Under
/// the staged-write writer, op-1's batch lives in the in-memory
/// accumulator and never reaches Lance — Lance HEAD on `node:Person`
/// stays at the pre-mutation version. The publisher never publishes,
/// the manifest never advances, and the next mutation against the same
/// table proceeds normally (no `PublishedDatasetVersionMismatch`).
///
/// Pins the staged-write contract:
/// - Failed multi-statement mutation surfaces a clear error, no
///   manifest commit, no observable state change.
/// - The touched tables stay queryable and writable from the next
///   query — Lance HEAD has not drifted.
#[tokio::test]
async fn partial_failure_leaves_target_queryable_and_unblocks_next_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    // Op-1 stages a Person 'Eve' insert. Op-2 attempts an edge to
    // 'Missing' — fails at validate_edge_insert_endpoints because
    // 'Missing' doesn't exist (and isn't pending).
    let err = db
        .mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person_and_friend",
            &mixed_params(&[("$name", "Eve"), ("$friend", "Missing")], &[("$age", 22)]),
        )
        .await
        .expect_err("op-2 must fail");
    let OmniError::Manifest(manifest_err) = err else {
        panic!("expected Manifest error, got {err:?}");
    };
    assert!(
        manifest_err.message.contains("not found"),
        "unexpected error: {}",
        manifest_err.message,
    );

    // Atomicity at the manifest level: Eve is *not* observable. The
    // staged batch never reached Lance, so neither the Lance HEAD nor
    // the manifest moved.
    let eve = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Eve")]),
        )
        .await
        .unwrap();
    assert_eq!(eve.num_rows(), 0, "partial mutation must not be visible");

    // The next mutation against the same table SUCCEEDS — staged writes
    // never advance Lance HEAD on a failed query, so there is no drift
    // to trip the publisher's CAS.
    let result = db
        .mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Frank")], &[("$age", 33)]),
        )
        .await
        .expect("next mutation on the touched table must succeed under the staged-write writer");
    assert_eq!(
        result.affected_nodes, 1,
        "follow-up insert should report 1 affected node"
    );

    // And Frank is observable.
    let frank = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Frank")]),
        )
        .await
        .unwrap();
    assert_eq!(frank.num_rows(), 1, "Frank must be visible after publish");
}

/// Stale non-strict writers discard and reprepare their whole logical attempt
/// from the live branch authority instead of rebasing an already-validated
/// staged transaction or returning a false 409. Strict update/delete semantics
/// are covered by the consistency/server tests.
#[tokio::test]
async fn stale_non_strict_insert_reprepares_from_live_branch_state() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_string_lossy().into_owned();

    {
        let db = helpers::session(Omnigraph::init(&uri, TEST_SCHEMA).await.unwrap());
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
    }

    // Open handle B first — it captures the pre-write snapshot. We don't
    // actually mutate yet; we just want B's coordinator to be at the
    // pre-A-commit state when we eventually call mutate.
    let db_b = helpers::session(Omnigraph::open(&uri).await.unwrap());

    // Writer A advances the manifest by inserting a new Person.
    {
        let db_a = helpers::session(Omnigraph::open(&uri).await.unwrap());
        db_a.mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "WriterA")], &[("$age", 41)]),
        )
        .await
        .unwrap();
    }

    // Writer B's coordinator is still at the pre-A snapshot, but Insert is
    // retryable: the RFC-022 adapter notices the authority change under the
    // branch gate, discards B's prepared/staged attempt, and reruns the full
    // operation from A's committed state. Lance never rebases a plan whose
    // validation inputs are stale.
    db_b.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "WriterB")], &[("$age", 42)]),
    )
    .await
    .unwrap();

    for name in ["WriterA", "WriterB"] {
        let person = query_main(
            &db_b,
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", name)]),
        )
        .await
        .unwrap();
        assert_eq!(person.num_rows(), 1, "{name} should be visible");
    }
}

/// The cancellation hole that motivated removing the Run state machine: dropping a mutation future
/// mid-flight must not leave any graph-level state behind. With the run
/// state machine gone, only orphaned Lance fragments can remain — and those
/// are reclaimed by `omnigraph cleanup`.
///
/// The test deliberately does NOT assert that the manifest version is
/// unchanged: `handle.abort()` is racing the spawned task, and on a fast
/// machine the mutation may complete before cancellation. That is acceptable
/// — what matters for cancel safety is that no `__run__*` staging branches
/// are ever created, that `_graph_runs.lance` is never written, and that
/// any partial state on disk is reachable through the regular manifest /
/// commit graph pipes (so `omnigraph cleanup` can reclaim it). Asserting
/// version equality would just be a flake on hosts where the abort lands
/// late.
#[tokio::test]
async fn cancelled_mutation_future_leaves_no_state() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_string_lossy().into_owned();

    {
        let db = helpers::session(Omnigraph::init(&uri, TEST_SCHEMA).await.unwrap());
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
    }

    let branches_before = {
        let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
        db.branch_list().await.unwrap()
    };

    let uri_handle = uri.clone();
    let handle = tokio::spawn(async move {
        let db = helpers::session(Omnigraph::open(&uri_handle).await.unwrap());
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
        )
        .await
    });

    // Cancel the future. Whether the in-flight write managed to land a
    // fragment (or even fully publish) is timing-dependent and irrelevant —
    // see the doc comment on this test for why.
    handle.abort();
    let _ = handle.await;

    let db = Omnigraph::open(&uri).await.unwrap();
    let branches_after = db.branch_list().await.unwrap();

    // Cancel-safety property: no graph-level run/staging state remains.
    //
    // No `__run__` branch can be created, because the Run state machine is gone.
    //
    // (1) The branch list is unchanged: cancellation/completion cannot
    //     synthesize new public branches.
    assert_eq!(
        branches_after, branches_before,
        "cancelled mutation must not synthesize new public branches",
    );
    // (2) The legacy run-state machine table never reappears on disk.
    assert!(
        !std::path::Path::new(&format!("{}/_graph_runs.lance", uri)).exists(),
        "no _graph_runs.lance after cancel — state machine is gone",
    );
}

/// `actor_id` provided to `mutate_as` reaches the commit graph so audit can
/// reconstruct who published which commit. This used to be plumbed via the
/// run record; now it goes directly through the publisher and
/// `record_graph_commit`.
#[tokio::test]
async fn mutation_actor_id_lands_in_commit_graph() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;

    db.mutate_as(
        "main",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Alice")], &[("$age", 31)]),
        Some("act-andrew"),
    )
    .await
    .unwrap();

    let head = CommitGraph::open(uri)
        .await
        .unwrap()
        .head_commit()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.actor_id.as_deref(), Some("act-andrew"));
}

/// Repeated loads must not accumulate `__run__*` branches across calls. In
/// the post-demotion world there are no run branches at all — verify that
/// 10 sequential loads end with `branch_list() == ["main"]`.
#[tokio::test]
async fn repeated_loads_do_not_accumulate_branches() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap());

    for i in 0..10 {
        let payload = format!(
            r#"{{"type":"Person","data":{{"name":"p{}","age":{}}}}}"#,
            i, i
        );
        db.load_jsonl(&payload, LoadMode::Insert).await.unwrap();
    }

    assert_eq!(db.branch_list().await.unwrap(), vec!["main".to_string()]);
}

#[tokio::test]
async fn public_branch_apis_accept_former_system_names() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    for name in ["__run__formerly_reserved", "__schema_apply_lock__"] {
        db.branch_create(name).await.unwrap();
        db.branch_merge(name, "main").await.unwrap();
        db.branch_delete(name).await.unwrap();
    }
}

// ─── Staged-write rewire — additional contract tests ───────────────────────

/// Mutation queries used only by the staged-write tests below. Kept in
/// the test file (not in helpers' shared `MUTATION_QUERIES`) to keep
/// their scope local to the staged-write coverage.
const STAGED_QUERIES: &str = r#"
query insert_two_persons($a_name: String, $a_age: I32, $b_name: String, $b_age: I32) {
    replace Person { name: $a_name, age: $a_age }
    replace Person { name: $b_name, age: $b_age }
}

query insert_then_update_same_person(
    $name: String, $insert_age: I32, $update_age: I32
) {
    replace Person { name: $name, age: $insert_age }
    replace Person { name: $name, age: $update_age }
}

query insert_two_friends($from: String, $a: String, $b: String) {
    insert Knows { @src: $from, @dst: $a }
    insert Knows { @src: $from, @dst: $b }
}

query person_with_two_friends($name: String, $age: I32, $a: String, $b: String) {
    replace Person { name: $name, age: $age }
    insert Knows { @src: $name, @dst: $a }
    insert Knows { @src: $name, @dst: $b }
}

query mixed_insert_and_delete($name: String, $age: I32, $victim: String) {
    match { $x: Person, $x.name = $victim }
    replace Person { name: $name, age: $age }
    delete $x
}

query update_then_filter_by_old_value(
    $first_name: String, $first_new_age: I32,
    $second_threshold: I32, $second_new_age: I32, $third_new_age: I32
) {
    match { $x: Person, $x.name = $first_name }
    update $x set { age: $first_new_age }
    match { $x: Person, $x.age > $second_threshold }
    update $x set { age: $second_new_age }
    match { $x: Person, $x.age > $second_threshold }
    update $x set { age: $third_new_age }
}

query update_three_times_in_one_group(
    $name: String, $first_age: I32, $second_age: I32, $third_age: I32
) {
    match { $x: Person, $x.name = $name }
    update $x set { age: $first_age }
    update $x set { age: $second_age }
    update $x set { age: $third_age }
}

query delete_two_persons($first: String, $second: String) {
    match { $x: Person, $x.name = $first or $x.name = $second }
    delete $x
}

query delete_overlapping_persons($name: String, $threshold: I32) {
    match { $x: Person, $x.name = $name or $x.age > $threshold }
    delete $x
}

query update_age_by_name($name: String, $age: I32) {
    match { $x: Person, $x.name = $name }
    update $x set { age: $age }
}
"#;

fn bulk_insert_mutation(rows: usize) -> String {
    let mut query = String::with_capacity(rows * 48);
    query.push_str("query bulk_insert() {\n");
    for row in 0..rows {
        query.push_str(&format!(
            "    replace Thing {{ key: \"mutation-{row}\" }}\n"
        ));
    }
    query.push_str("}\n");
    query
}

fn bulk_update_fixture(rows: usize) -> String {
    let mut data = String::with_capacity(rows * 64);
    for row in 0..rows {
        data.push_str(&format!(
            "{{\"type\":\"Thing\",\"data\":{{\"key\":\"update-{row}\"}}}}\n"
        ));
    }
    data
}

/// Mutation staging shares the same inclusive 8,192-row keyed-write cap as
/// bulk load. The rejected one-over query must remain entirely pre-effect: no
/// recovery sidecar, table version, manifest version, or row may move.
#[tokio::test]
#[ignore = "heavy-repro: an 8192-statement insert mutation at the exact keyed-row cap"]
async fn mutation_keyed_write_row_cap_accepts_limit_and_rejects_one_over_pre_effect() {
    const LIMIT: usize = 8192;
    const SCHEMA: &str = "node Thing { key: String @key }\n";

    let exact_dir = tempfile::tempdir().unwrap();
    let exact = helpers::session(
        Omnigraph::init(exact_dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    let exact_result = exact
        .mutate(
            "main",
            &bulk_insert_mutation(LIMIT),
            "bulk_insert",
            &params(&[]),
        )
        .await
        .expect("the exact mutation keyed-row limit is inclusive");
    assert_eq!(exact_result.affected_nodes, LIMIT);
    assert_eq!(count_rows(&exact, "node:Thing").await, LIMIT);

    let over_dir = tempfile::tempdir().unwrap();
    let over = helpers::session(
        Omnigraph::init(over_dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    let before = snapshot_main(&over).await.unwrap();
    let before_manifest = before.graph_manifest_version();
    let entry = before.dataset("node:Thing").unwrap();
    let before_table = entry.published_dataset_version;
    let table_uri = format!(
        "{}/{}",
        over.uri().trim_end_matches('/'),
        entry.dataset_path.trim_start_matches('/')
    );
    let before_head = Dataset::open(&table_uri).await.unwrap().version().version;
    let error = over
        .mutate(
            "main",
            &bulk_insert_mutation(LIMIT + 1),
            "bulk_insert",
            &params(&[]),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: 8192,
                actual: 8193,
            } if resource == "keyed entities for node:Thing"
        ),
        "one-over mutation must return the typed keyed-row limit, got {error:?}"
    );
    let after = snapshot_main(&over).await.unwrap();
    assert_eq!(after.graph_manifest_version(), before_manifest);
    assert_eq!(
        after
            .dataset("node:Thing")
            .unwrap()
            .published_dataset_version,
        before_table
    );
    assert_eq!(
        Dataset::open(&table_uri).await.unwrap().version().version,
        before_head,
        "one-over mutation must fail before a Lance table effect"
    );
    assert_eq!(count_rows(&over, "node:Thing").await, 0);
    let recovery_dir = over_dir.path().join("__recovery");
    assert!(
        !recovery_dir.exists() || std::fs::read_dir(recovery_dir).unwrap().next().is_none(),
        "one-over mutation must fail before writing a recovery sidecar"
    );
}

const OPERATION_BYTES: u64 = 32 * 1024 * 1024;
const KEYED_BATCH_BYTES: &str = "retained keyed batch bytes per operation";
const REMOVED_ID_BYTES: &str = "retained removed-id bytes per operation";

fn operation_refusal(error: &OmniError, label: &str) -> bool {
    matches!(
        error,
        OmniError::ResourceLimitExceeded { resource, limit: OPERATION_BYTES, actual }
            if resource == label && *actual > OPERATION_BYTES
    )
}

async fn native_heads(db: &Omnigraph, table_keys: &[&str]) -> Vec<u64> {
    let snapshot = snapshot_main(db).await.unwrap();
    let mut heads = Vec::with_capacity(table_keys.len());
    for key in table_keys {
        let entry = snapshot.dataset(key).unwrap();
        let uri = format!(
            "{}/{}",
            db.uri().trim_end_matches('/'),
            entry.dataset_path.trim_start_matches('/')
        );
        heads.push(Dataset::open(&uri).await.unwrap().version().version);
    }
    heads
}

/// Each table fits its own byte limit; the sum over tables is what refuses.
/// Rust, not GQT: 17 MiB payloads and the stage-write probe are outside the case format.
#[tokio::test]
async fn keyed_bytes_summed_across_tables_refuse_mutation_and_every_load_door_before_staging() {
    const SCHEMA: &str = "node Thing { key: String @key payload: String? }\nnode Other { key: String @key payload: String? }\n";
    const TABLES: [&str; 2] = ["node:Thing", "node:Other"];

    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    let before_manifest = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let before_heads = native_heads(&db, &TABLES).await;

    let payload = "x".repeat(17 * 1024 * 1024);
    let probes = StageWriteProbes::rendezvous(1);
    let error = with_stage_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            r#"query wide($payload: String) {
                replace Thing { key: "one", payload: $payload }
                replace Other { key: "two", payload: $payload }
            }"#,
            "wide",
            &params(&[("$payload", &payload)]),
        ),
    )
    .await
    .expect_err("retained keyed batches must be bounded across tables");
    assert_eq!(
        probes.entered(),
        0,
        "aggregate admission must precede any table staging call"
    );
    assert!(
        operation_refusal(&error, KEYED_BATCH_BYTES),
        "unexpected aggregate refusal: {error:?}"
    );
    let input = format!(
        "{}\n{}",
        serde_json::json!({"type":"Thing","data":{"key":"one","payload":payload}}),
        serde_json::json!({"type":"Other","data":{"key":"two","payload":payload}}),
    );
    drop(payload);
    for mode in [LoadMode::Insert, LoadMode::Replace] {
        for strict in [false, true] {
            let outcome = if strict {
                with_stage_write_probes(probes.clone(), db.load_graph_batch("main", &input, mode))
                    .await
            } else {
                with_stage_write_probes(probes.clone(), db.load_jsonl(&input, mode)).await
            };
            let error =
                outcome.expect_err("every keyed load door must bound its complete parse spool");
            assert!(
                operation_refusal(&error, "keyed parsed entity bytes per operation"),
                "unexpected load refusal (strict={strict}, mode={mode:?}): {error:?}"
            );
            assert_eq!(
                probes.entered(),
                0,
                "load refusal must precede fragment staging"
            );
        }
    }
    drop(input);
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        before_manifest
    );
    assert_eq!(
        native_heads(&db, &TABLES).await,
        before_heads,
        "an aggregate refusal must precede every Lance table effect"
    );
    assert_eq!(count_rows(&db, "node:Thing").await, 0);
    assert_eq!(count_rows(&db, "node:Other").await, 0);
    let recovery_dir = dir.path().join("__recovery");
    assert!(
        !recovery_dir.exists() || std::fs::read_dir(recovery_dir).unwrap().next().is_none(),
        "an aggregate refusal must precede the recovery sidecar"
    );
    let accepted = db
        .mutate(
            "main",
            r#"query small() {
            replace Thing { key: "one", payload: "fits" }
            replace Other { key: "two", payload: "fits" }
        }"#,
            "small",
            &params(&[]),
        )
        .await
        .expect("a rejected wide request must not prevent a bounded multi-table write");
    assert_eq!(accepted.affected_nodes, 2);
    assert_eq!(count_rows(&db, "node:Thing").await, 1);
    assert_eq!(count_rows(&db, "node:Other").await, 1);
}

/// The JSON estimate charges a null vector nothing; its Arrow column is ~8 KiB a row.
/// Rust, not GQT: 4,400 generated rows per door and the stage-write probe are outside the case format.
#[tokio::test]
async fn prepared_arrow_bytes_summed_across_types_refuse_each_load_door_before_later_types_are_built()
 {
    const SCHEMA: &str = "\
node WideA { key: String @key embedding: Vector(2048)? }
node WideB { key: String @key embedding: Vector(2048)? }
node Zed { key: String @key n: I32? }
edge LinkA: Zed -> Zed { embedding: Vector(2048)? }
edge LinkB: Zed -> Zed { embedding: Vector(2048)? }
edge LinkZ: Zed -> Zed { n: I32? }
";
    const ROWS: usize = 2200;

    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    let before_manifest = snapshot_main(&db).await.unwrap().graph_manifest_version();

    // Bulk replacement can exceed the keyed budget, but even an omitted
    // nullable vector needs a full allocation before Arrow can store it.
    let limited = with_setting(&db, "write_max_bytes", "4096");
    let error = limited
        .load_jsonl(
            r#"{"type":"WideA","data":{"key":"omitted"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, OmniError::ResourceLimitExceeded {
        ref resource, limit: 4096, actual: 8192
    } if resource == "strict_input_arrow_bytes"),
        "{error}"
    );

    let mut nodes = String::new();
    let mut edges = String::new();
    for row in 0..ROWS {
        for wide in ["A", "B"] {
            nodes.push_str(&format!(
                "{{\"type\":\"Wide{wide}\",\"data\":{{\"key\":\"k{row}\"}}}}\n"
            ));
            edges.push_str(&format!(
                "{{\"edge\":\"Link{wide}\",\"from\":\"a\",\"to\":\"b\"}}\n"
            ));
        }
    }
    nodes.push_str("{\"type\":\"Zed\",\"data\":{\"key\":\"z\",\"n\":4294967296}}\n");
    edges
        .push_str("{\"edge\":\"LinkZ\",\"from\":\"a\",\"to\":\"b\",\"data\":{\"n\":4294967296}}\n");

    let probes = StageWriteProbes::rendezvous(1);
    let mut refusals = Vec::new();
    for input in [&nodes, &edges] {
        for strict in [false, true] {
            let error = if strict {
                with_stage_write_probes(
                    probes.clone(),
                    db.load_graph_batch("main", input, LoadMode::Insert),
                )
                .await
                .err()
            } else {
                with_stage_write_probes(probes.clone(), db.load_jsonl(input, LoadMode::Insert))
                    .await
                    .err()
            };
            refusals.push(match error {
                Some(error) if operation_refusal(&error, KEYED_BATCH_BYTES) => {
                    KEYED_BATCH_BYTES.to_string()
                }
                other => format!("{other:?}"),
            });
        }
    }
    assert_eq!(
        refusals,
        vec![KEYED_BATCH_BYTES; 4],
        "doors are nodes/stream, nodes/strict, edges/stream, edges/strict; each must refuse \
         at the second wide type, before the out-of-range I32 of the last type is converted"
    );
    assert_eq!(probes.entered(), 0, "refusal must precede fragment staging");
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        before_manifest
    );
}

/// The read probe distinguishes payload admission from a late staging refusal.
#[tokio::test]
async fn write_max_bytes_checks_inline_and_repeated_external_payloads_before_reading() {
    const SCHEMA: &str = "node Document { title: String @key content: Blob? note: String? }\nnode Image { title: String @key content: Blob? }";
    let dir = tempfile::tempdir().unwrap();
    let external_path = dir.path().join("payload.blob");
    std::fs::write(&external_path, vec![0; 2048]).unwrap();
    let external_uri = format!("file://{}", external_path.display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let graph_path = graph_dir.path().join("graph");
    let db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    let before = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let files = files_under(&graph_path);
    let stage_probes = StageWriteProbes::rendezvous(1);
    let read_probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let source = r#"set write_max_bytes = 8191;
        query mixed($uri: String, $inline: Blob) {
            replace Document { title: "one", content: $uri }
            replace Document { title: "two", content: $uri }
            replace Image { title: "three", content: $inline }
        }"#;
    use base64::Engine as _;
    let inline = format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(vec![0; 4096])
    );
    let error = with_stage_write_probes(
        stage_probes.clone(),
        omnigraph::instrumentation::with_merge_write_probes(
            read_probes.clone(),
            db.mutate(
                "main",
                source,
                "mixed",
                &params(&[("$uri", &external_uri), ("$inline", &inline)]),
            ),
        ),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            OmniError::ResourceLimitExceeded {
                limit: 8191,
                actual: 8192,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(
        read_probes.blob_payload_read_calls(),
        0,
        "inline and external admission precedes GET"
    );
    assert_eq!(stage_probes.entered(), 0);
    assert_eq!(files_under(&graph_path), files);
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        before
    );

    let inline = format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(vec![0; 4095])
    );
    let accepted = omnigraph::instrumentation::with_merge_write_probes(
        read_probes.clone(),
        db.mutate(
            "main",
            source,
            "mixed",
            &params(&[("$uri", &external_uri), ("$inline", &inline)]),
        ),
    )
    .await
    .expect("8191 payload bytes plus independent scalar rows fit");
    assert_eq!(accepted.affected_nodes, 3);
    assert_eq!(
        read_probes.blob_payload_read_calls(),
        1,
        "fetch caching preserves repeated-reference charging"
    );
}

/// A `load csv` source that never answers is refused at
/// `CSV_SOURCE_READ_DEADLINE` with nothing staged or published; the stall is
/// the instrumentation hook at the request site, on a paused clock.
#[tokio::test(start_paused = true)]
async fn load_csv_source_read_is_bounded_by_the_deadline() {
    use omnigraph::loader::{CSV_SOURCE_READ_DEADLINE, CsvLoadRequest, LoadMode};
    use omnigraph_compiler::query::file::LoadTarget;
    const SCHEMA: &str = "node Person { id: I64 @key name: String }";
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("people.csv");
    std::fs::write(&csv_path, "id,name\n1,alice\n").unwrap();
    let source = format!("file://{}", csv_path.display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let graph_path = graph_dir.path().join("graph");
    let db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    let before = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let files = files_under(&graph_path);
    let request = CsvLoadRequest {
        source: source.clone(),
        target: LoadTarget::Node("Person".to_string()),
        mode: LoadMode::Insert,
        delimiter: b',',
        header: true,
        columns: None,
    };
    let stage_probes = StageWriteProbes::rendezvous(1);
    let started = tokio::time::Instant::now();
    let error = with_stage_write_probes(
        stage_probes.clone(),
        omnigraph::instrumentation::with_external_payload_read_stalled(
            db.load_csv_as_with_receipt("main", &request, None),
        ),
    )
    .await
    .unwrap_err();
    assert!(
        started.elapsed() >= CSV_SOURCE_READ_DEADLINE,
        "the refusal waits for the deadline, not less"
    );
    let text = error.to_string();
    assert!(
        text.contains("load csv: reading the source exceeded")
            && text.contains(&format!("{} seconds", CSV_SOURCE_READ_DEADLINE.as_secs())),
        "{text}"
    );
    assert_eq!(
        stage_probes.entered(),
        0,
        "nothing is staged after a stalled read"
    );
    assert_eq!(files_under(&graph_path), files);
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        before
    );

    let receipt = db
        .load_csv_as_with_receipt("main", &request, None)
        .await
        .expect("the same source loads once the read is not stalled");
    assert_eq!(receipt.result.nodes_loaded.values().sum::<usize>(), 1);
}

/// A `load csv` source replaced between its metadata probe and its payload
/// read is refused as an external-source error naming the change, nothing
/// staged or published: the read is bound to the probed version (`If-Match`).
#[tokio::test]
async fn load_csv_refuses_a_source_replaced_between_probe_and_read() {
    use omnigraph::instrumentation::{ExternalPayloadReadHold, with_external_payload_read_held};
    use omnigraph::loader::{CsvLoadRequest, LoadMode};
    use omnigraph_compiler::query::file::LoadTarget;
    const SCHEMA: &str = "node Person { id: I64 @key name: String }";
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("people.csv");
    std::fs::write(&csv_path, "id,name\n1,alice\n").unwrap();
    let source = format!("file://{}", csv_path.display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let graph_path = graph_dir.path().join("graph");
    let db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    let before = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let files = files_under(&graph_path);
    let request = CsvLoadRequest {
        source: source.clone(),
        target: LoadTarget::Node("Person".to_string()),
        mode: LoadMode::Overwrite,
        delimiter: b',',
        header: true,
        columns: None,
    };
    let stage_probes = StageWriteProbes::rendezvous(1);
    let hold = ExternalPayloadReadHold::default();
    let (error, ()) = tokio::join!(
        with_stage_write_probes(
            stage_probes.clone(),
            with_external_payload_read_held(
                hold.clone(),
                db.load_csv_as_with_receipt("main", &request, None),
            ),
        ),
        async {
            hold.reached().await;
            std::fs::write(&csv_path, "id,name\n1,alice\n2,bob\n").unwrap();
            hold.release();
        }
    );
    let error = error.unwrap_err();
    assert!(
        matches!(error, OmniError::ExternalBlobSource { ref uri, ref reason }
            if uri.ends_with("/people.csv") && reason.contains("changed")),
        "{error}"
    );
    assert_eq!(
        stage_probes.entered(),
        0,
        "nothing is staged after a changed source"
    );
    assert_eq!(files_under(&graph_path), files);
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        before
    );

    let receipt = db
        .load_csv_as_with_receipt("main", &request, None)
        .await
        .expect("a fresh statement captures the replaced source");
    assert_eq!(receipt.result.nodes_loaded.values().sum::<usize>(), 2);
}

/// `explain load csv` answers the accepted plan from the source's metadata alone: one probe, no
/// payload read, rows untouched; overwrite explains on `plan`, append on `pipeline`; a source over
/// `load_source_max_bytes` refuses as the load would. Rust: the probe counters are process instrumentation.
#[tokio::test]
async fn explain_load_answers_the_plan_without_reading_the_source() {
    use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};
    use omnigraph::settings::{SettingId, SettingValue, Source};
    use omnigraph_compiler::query::file::{FileBody, LoadStmt};
    use omnigraph_compiler::query::parser::parse_query;
    const SCHEMA: &str = "node Person { id: I64 @key name: String }";
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("people.csv");
    std::fs::write(&csv_path, "id,name\n2,bob\n3,carol\n").unwrap();
    let source = format!("file://{}", csv_path.display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let graph_path = graph_dir.path().join("graph");
    let mut db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Person","data":{"id":1,"name":"ann"}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let parse_explain = |mode: &str| -> LoadStmt {
        let text = format!("explain load csv \"{source}\" into node:Person mode {mode} header");
        match parse_query(&text).unwrap().body {
            FileBody::ExplainLoad(stmt) => stmt,
            other => panic!("expected an explain load statement, got {other:?}"),
        }
    };
    let nodes = |rows: &serde_json::Value| -> Vec<String> {
        rows.as_array()
            .unwrap()
            .iter()
            .filter(|row| row["tree"] == "physical")
            .map(|row| row["node"].as_str().unwrap().to_string())
            .collect()
    };
    let route = |rows: &serde_json::Value| -> String {
        rows.as_array()
            .unwrap()
            .iter()
            .find(|row| row["tree"] == "plan" && row["node"] == "route")
            .map(|row| row["detail"].as_str().unwrap().to_string())
            .unwrap_or_else(|| panic!("no route row: {rows}"))
    };

    let probes = MergeWriteProbes::default();
    let (result, head) = with_merge_write_probes(
        probes.clone(),
        db.explain_load("main", &parse_explain("overwrite")),
    )
    .await
    .unwrap();
    assert_eq!(probes.external_blob_probe_calls(), 1, "one metadata probe");
    assert_eq!(
        probes.external_blob_payload_read_calls(),
        0,
        "no payload read"
    );
    assert!(head.is_some(), "the pinned head's commit id is answered");
    let rows = result.to_rust_json().unwrap();
    let columns: Vec<&str> = result
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(columns, ["tree", "depth", "node", "detail"]);
    let load_nodes = nodes(&rows);
    assert_eq!(
        load_nodes,
        ["FragmentWrite", "Validate", "CsvSource"],
        "{rows}"
    );
    assert_eq!(route(&rows), "engine", "{rows}");
    assert_eq!(
        helpers::count_rows_branch(&db, "main", "node:Person").await,
        1,
        "an explain stages nothing"
    );

    let (result, _) = db
        .explain_load("main", &parse_explain("insert"))
        .await
        .unwrap();
    assert_eq!(route(&result.to_rust_json().unwrap()), "executor");

    db.set(
        SettingId::LoadSourceMaxBytes,
        &SettingValue::Integer(4),
        Source::File,
    )
    .unwrap();
    let error = db
        .explain_load("main", &parse_explain("overwrite"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            OmniError::ResourceLimitExceeded { resource, limit: 4, actual } if resource == "csv_source_bytes" && *actual > 4
        ),
        "{error}"
    );

    let snapshot = ReadTarget::snapshot(omnigraph::db::SnapshotId::new(head.unwrap()));
    let error = db
        .explain_load(snapshot, &parse_explain("overwrite"))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("a load targets a branch head"),
        "{error}"
    );
}

/// One probe per statement in every mode; the payload reads are the route's:
/// append, replace and upsert capture once and every attempt parses it, overwrite reads
/// the head range then its one partition's one piece. Rust: process counters.
#[tokio::test]
async fn load_csv_statement_probes_and_reads_its_source_once() {
    use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};
    use omnigraph::loader::{CsvLoadRequest, LoadMode};
    use omnigraph_compiler::query::file::LoadTarget;
    const SCHEMA: &str = "node Person { id: I64 @key name: String }";
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("people.csv");
    std::fs::write(&csv_path, "id,name\n2,bob\n3,carol\n").unwrap();
    let source = format!("file://{}", csv_path.display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let graph_path = graph_dir.path().join("graph");
    let db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );

    for (mode, expected_rows, payload_reads) in [
        (LoadMode::Insert, 2, 1),
        (LoadMode::Replace, 2, 1),
        (LoadMode::Overwrite, 2, 2),
    ] {
        let request = CsvLoadRequest {
            source: source.clone(),
            target: LoadTarget::Node("Person".to_string()),
            mode,
            delimiter: b',',
            header: true,
            columns: None,
        };
        let write_probes = MergeWriteProbes::default();
        let receipt = with_merge_write_probes(
            write_probes.clone(),
            db.load_csv_as_with_receipt("main", &request, None),
        )
        .await
        .unwrap_or_else(|error| panic!("{mode:?}: {error}"));
        assert_eq!(receipt.result.nodes_loaded.values().sum::<usize>(), 2);
        assert_eq!(
            write_probes.external_blob_probe_calls(),
            1,
            "{mode:?}: one statement probes its source once"
        );
        assert_eq!(
            write_probes.external_blob_payload_read_calls(),
            payload_reads,
            "{mode:?}: the route's payload reads, no attempt fetches again"
        );
        assert_eq!(
            helpers::count_rows_branch(&db, "main", "node:Person").await,
            expected_rows
        );
    }
}

/// The source probe, no row loaded: a readable `file://` object with its size, a missing
/// one, a symlink to nothing, one outside every base, the default `Deny`. Rust: the engine
/// surface `check --sources` calls, over a store no `.gqt` case reaches.
#[tokio::test]
async fn probe_external_source_answers_readable_missing_and_denied() {
    use omnigraph::ExternalSourceProbe;
    const SCHEMA: &str = "node Person { id: I64 @key name: String }";
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("people.csv");
    std::fs::write(&csv_path, "id,name\n2,bob\n").unwrap();
    let source = format!("file://{}", csv_path.display());
    let missing = format!("file://{}", dir.path().join("absent.csv").display());
    let outside_dir = tempfile::tempdir().unwrap();
    let outside = format!("file://{}", outside_dir.path().join("people.csv").display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let db = Omnigraph::init(graph_dir.path().join("graph").to_str().unwrap(), SCHEMA)
        .await
        .unwrap()
        .with_external_blob_policy(policy)
        .unwrap();

    assert_eq!(
        db.probe_external_source(&source).await,
        ExternalSourceProbe::Readable {
            size: 14,
            versioned: false
        }
    );
    match db.probe_external_source(&missing).await {
        ExternalSourceProbe::Missing(text) => assert!(
            text.contains("could not resolve external Blob file target"),
            "{text}"
        ),
        other => panic!("a missing object: {other:?}"),
    }
    #[cfg(unix)]
    {
        let link_path = dir.path().join("dangling.csv");
        std::os::unix::fs::symlink(dir.path().join("gone.csv"), &link_path).unwrap();
        let dangling = format!("file://{}", link_path.display());
        match db.probe_external_source(&dangling).await {
            ExternalSourceProbe::Missing(text) => assert!(
                text.contains("could not resolve external Blob file target"),
                "{text}"
            ),
            other => panic!("a symlink to nothing: {other:?}"),
        }
    }
    match db.probe_external_source(&outside).await {
        ExternalSourceProbe::Denied(text) => assert!(
            text.contains("URI is outside every configured external Blob base"),
            "{text}"
        ),
        other => panic!("a URI outside the base: {other:?}"),
    }
    assert_eq!(
        helpers::count_rows_branch(&db, "main", "node:Person").await,
        0,
        "a probe loads no row"
    );

    let denying = Omnigraph::init(graph_dir.path().join("denying").to_str().unwrap(), SCHEMA)
        .await
        .unwrap();
    match denying.probe_external_source(&source).await {
        ExternalSourceProbe::Denied(text) => assert!(
            text.contains("new external Blob URI ingress is denied for this graph"),
            "{text}"
        ),
        other => panic!("the default policy: {other:?}"),
    }
}

/// Generated scale belongs here: GQT fixtures cannot cover the default pool's
/// row-capacity regression without checking in a large CSV payload.
#[tokio::test]
async fn load_csv_overwrite_admits_compact_keys_under_default_memory() {
    use omnigraph::loader::CsvLoadRequest;
    use omnigraph_compiler::query::file::LoadTarget;
    use std::io::Write;

    const ROWS: usize = 400_000;
    let source_dir = tempfile::tempdir().unwrap();
    let csv_path = source_dir.path().join("people.csv");
    let mut csv = std::io::BufWriter::new(std::fs::File::create(&csv_path).unwrap());
    writeln!(csv, "id").unwrap();
    for row in 0..ROWS {
        writeln!(csv, "p{row:07}").unwrap();
    }
    csv.flush().unwrap();
    drop(csv);
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(source_dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            graph_dir.path().to_str().unwrap(),
            "node Person { id: String @key }",
        )
        .await
        .unwrap()
        .with_external_blob_policy(policy)
        .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Person","data":{"id":"old"}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let request = CsvLoadRequest {
        source: format!("file://{}", csv_path.display()),
        target: LoadTarget::Node("Person".to_string()),
        mode: LoadMode::Overwrite,
        delimiter: b',',
        header: true,
        columns: None,
    };
    let receipt = db
        .load_csv_as_with_receipt("main", &request, None)
        .await
        .unwrap();
    assert_eq!(receipt.result.nodes_loaded.values().sum::<usize>(), ROWS);
    assert_eq!(
        helpers::count_rows_branch(&db, "main", "node:Person").await,
        ROWS
    );
}

/// A source cut into many slices loads the same rows in the same order as one
/// slice, and the receipt records every slice; GQT cannot shrink the 8 MiB
/// slice without an 8 MiB fixture.
#[tokio::test]
async fn load_csv_overwrite_from_many_slices_keeps_source_order() {
    use omnigraph::instrumentation::with_csv_slice_bytes;
    use omnigraph::loader::CsvLoadRequest;
    use omnigraph_compiler::query::file::LoadTarget;
    use std::io::Write;

    const ROWS: usize = 2_000;
    let source_dir = tempfile::tempdir().unwrap();
    let csv_path = source_dir.path().join("people.csv");
    let mut csv = std::io::BufWriter::new(std::fs::File::create(&csv_path).unwrap());
    writeln!(csv, "key,name").unwrap();
    for row in 0..ROWS {
        writeln!(csv, "{row},p{row:04}").unwrap();
    }
    csv.flush().unwrap();
    drop(csv);
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(source_dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            graph_dir.path().to_str().unwrap(),
            "node Person { key: I64 @key name: String }",
        )
        .await
        .unwrap()
        .with_external_blob_policy(policy)
        .unwrap(),
    );
    let request = CsvLoadRequest {
        source: format!("file://{}", csv_path.display()),
        target: LoadTarget::Node("Person".to_string()),
        mode: LoadMode::Overwrite,
        delimiter: b',',
        header: true,
        columns: None,
    };
    let receipt = with_csv_slice_bytes(64, db.load_csv_as_with_receipt("main", &request, None))
        .await
        .unwrap();
    assert_eq!(receipt.result.nodes_loaded.values().sum::<usize>(), ROWS);
    let executed = receipt.executed_plan().expect("an overwrite runs the plan");
    assert!(
        executed.partitions > 1,
        "the pinned slice cuts the planner's partitions too: {}",
        executed.partitions
    );
    let source = &executed.operators[0];
    assert_eq!(
        (source.node.as_str(), source.partitions),
        ("CsvSource", executed.partitions)
    );
    assert!(source.slices.len() > 1, "{} slices", source.slices.len());
    assert_eq!(
        source
            .slices
            .iter()
            .map(|slice| slice.slice)
            .collect::<Vec<_>>(),
        (0..source.slices.len() as u32).collect::<Vec<_>>()
    );
    assert_eq!(
        source.slices.iter().map(|slice| slice.rows).sum::<u64>(),
        ROWS as u64
    );
    assert!(
        executed.operators[1..]
            .iter()
            .all(|operator| operator.partitions == 1 && operator.slices.is_empty())
    );
    let batches = helpers::read_table(db.db(), "node:Person").await;
    let keys: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("key")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(keys, (0..ROWS as i64).collect::<Vec<_>>());
}

/// An overwrite resolves its columns from one head range, the slice size
/// floored at 64 KiB, and refuses a first record that does not end inside
/// it; the seam makes 64 KiB the range, so the cliff is one byte past it.
#[tokio::test]
async fn load_csv_overwrite_refuses_a_first_record_longer_than_the_head_range() {
    use omnigraph::instrumentation::with_csv_slice_bytes;
    use omnigraph::loader::CsvLoadRequest;
    use omnigraph_compiler::query::file::LoadTarget;

    const HEAD_RANGE: usize = 64 * 1024;
    let source_dir = tempfile::tempdir().unwrap();
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(source_dir.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            graph_dir.path().to_str().unwrap(),
            "node Person { key: I64 @key name: String }",
        )
        .await
        .unwrap()
        .with_external_blob_policy(policy)
        .unwrap(),
    );
    for (file, first_record_bytes) in [("fits.csv", HEAD_RANGE), ("long.csv", HEAD_RANGE + 1)] {
        let csv_path = source_dir.path().join(file);
        let name = "x".repeat(first_record_bytes - "1,\n".len());
        std::fs::write(&csv_path, format!("1,{name}\n2,b\n")).unwrap();
        let request = CsvLoadRequest {
            source: format!("file://{}", csv_path.display()),
            target: LoadTarget::Node("Person".to_string()),
            mode: LoadMode::Overwrite,
            delimiter: b',',
            header: false,
            columns: Some(vec!["key".to_string(), "name".to_string()]),
        };
        let outcome =
            with_csv_slice_bytes(64, db.load_csv_as_with_receipt("main", &request, None)).await;
        if first_record_bytes <= HEAD_RANGE {
            let receipt = outcome.expect("a first record ending inside the head range loads");
            assert_eq!(receipt.result.nodes_loaded.values().sum::<usize>(), 2);
        } else {
            let error = outcome.expect_err("a first record past the head range is refused");
            assert!(
                error.to_string().contains(&format!(
                    "the first record of the source exceeds {HEAD_RANGE} bytes"
                )),
                "{error}"
            );
        }
    }
}

/// Update predicate matching is itself a bounded allocation. The committed
/// side must stream and charge rows before it is retained/concatenated, rather
/// than first collecting an arbitrarily wide match set and relying on the
/// later staging guard.
#[tokio::test]
async fn mutation_update_row_cap_accepts_limit_and_rejects_one_over_pre_effect() {
    const LIMIT: usize = 8192;
    const SCHEMA: &str = "node Thing { key: String @key marked: Bool? }\n";
    const UPDATE_ALL: &str = r#"
query update_all() {
    match { $x: Thing, $x.key != "" }
    update $x set { marked: true }
}
"#;

    let exact_dir = tempfile::tempdir().unwrap();
    let exact = helpers::session(
        Omnigraph::init(exact_dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    exact
        .load_jsonl(&bulk_update_fixture(LIMIT), LoadMode::Overwrite)
        .await
        .unwrap();
    let exact_result = exact
        .mutate("main", UPDATE_ALL, "update_all", &params(&[]))
        .await
        .expect("the exact mutation update-row limit is inclusive");
    assert_eq!(exact_result.affected_nodes, LIMIT);
    assert_eq!(count_rows(&exact, "node:Thing").await, LIMIT);

    let over_dir = tempfile::tempdir().unwrap();
    let over = helpers::session(
        Omnigraph::init(over_dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    over.load_jsonl(&bulk_update_fixture(LIMIT + 1), LoadMode::Overwrite)
        .await
        .unwrap();
    let before = snapshot_main(&over).await.unwrap();
    let before_manifest = before.graph_manifest_version();
    let entry = before.dataset("node:Thing").unwrap();
    let before_table = entry.published_dataset_version;
    let table_uri = format!(
        "{}/{}",
        over.uri().trim_end_matches('/'),
        entry.dataset_path.trim_start_matches('/')
    );
    let before_head = Dataset::open(&table_uri).await.unwrap().version().version;

    let error = over
        .mutate("main", UPDATE_ALL, "update_all", &params(&[]))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: 8192,
                actual: 8193,
            } if resource == "keyed entities for node:Thing"
        ),
        "one-over update must return the typed keyed-row limit, got {error:?}"
    );
    let after = snapshot_main(&over).await.unwrap();
    assert_eq!(after.graph_manifest_version(), before_manifest);
    assert_eq!(
        after
            .dataset("node:Thing")
            .unwrap()
            .published_dataset_version,
        before_table
    );
    assert_eq!(
        Dataset::open(&table_uri).await.unwrap().version().version,
        before_head,
        "one-over update must fail before a Lance table effect"
    );
    assert_eq!(count_rows(&over, "node:Thing").await, LIMIT + 1);
    let recovery_dir = over_dir.path().join("__recovery");
    assert!(
        !recovery_dir.exists() || std::fs::read_dir(recovery_dir).unwrap().next().is_none(),
        "one-over update must fail before writing a recovery sidecar"
    );
}

/// Blob descriptors do not represent their payload allocation. An update that
/// carries a Blob (here, beside a second statement on the type, an insert
/// whose selection matches nothing, it rewrites whole rows) must consult `BlobFile::size()` against its remaining byte
/// budget before calling `BlobFile::read`; the scoped payload-read probe makes
/// this a structural assertion rather than inferring it from the eventual
/// error. Alone, the same update patches `note` (issue #1264): it keeps the
/// oversized external reference without sizing or reading it.
#[tokio::test]
async fn mutation_update_rejects_oversized_blob_before_payload_read_pre_effect() {
    const LIMIT: u64 = 32 * 1024 * 1024;
    const SCHEMA: &str = r#"
node Document {
    title: String @key
    content: Blob?
    note: String?
}
node Marker {
    name: String @key
}
"#;
    const UPDATE: &str = r#"
query update_note($note: String) {
    match { $x: Document, $x.title = "wide" }
    update $x set { note: $note }
    match { $m: Marker, $m.name = "nobody" }
    replace Document { title: "never" }
}

query patch_note($note: String) {
    match { $x: Document, $x.title = "wide" }
    update $x set { note: $note }
}
"#;

    let dir = tempfile::tempdir().unwrap();
    let external_path = dir.path().join("wide.blob");
    let file = std::fs::File::create(&external_path).unwrap();
    file.set_len(LIMIT + 1).unwrap();
    drop(file);
    let external_uri = format!("file://{}", external_path.display());
    let external_policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).expect("external blob base is absolute"),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();

    // The graph root must lie outside every external base.
    let graph_dir = tempfile::tempdir().unwrap();
    let graph_path = graph_dir.path().join("graph");
    let db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(external_policy)
            .unwrap(),
    );
    let row = serde_json::json!({
        "type": "Document",
        "data": {
            "title": "wide",
            "content": external_uri,
        }
    })
    .to_string();
    db.load_jsonl(&row, LoadMode::Overwrite).await.unwrap();
    let before = snapshot_main(&db).await.unwrap();
    let before_manifest = before.graph_manifest_version();
    let entry = before.dataset("node:Document").unwrap();
    let before_table = entry.published_dataset_version;
    let table_uri = format!(
        "{}/{}",
        db.uri().trim_end_matches('/'),
        entry.dataset_path.trim_start_matches('/')
    );
    let before_head = Dataset::open(&table_uri).await.unwrap().version().version;

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let error = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            UPDATE,
            "update_note",
            &params(&[("$note", "bounded")]),
        ),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: LIMIT,
                actual,
            } if resource == "materialized blob payload bytes" && actual > LIMIT
        ),
        "oversized update blob must be rejected before payload read, got {error:?}"
    );
    assert_eq!(
        probes.blob_payload_read_calls(),
        0,
        "BlobFile::size must reject the update before BlobFile::read"
    );
    assert_eq!(probes.blob_managed_batch_read_calls(), 0);
    let after = snapshot_main(&db).await.unwrap();
    assert_eq!(after.graph_manifest_version(), before_manifest);
    assert_eq!(
        after
            .dataset("node:Document")
            .unwrap()
            .published_dataset_version,
        before_table
    );
    assert_eq!(
        Dataset::open(&table_uri).await.unwrap().version().version,
        before_head,
        "oversized update must fail before a Lance table effect"
    );
    let recovery_dir = graph_path.join("__recovery");
    assert!(
        !recovery_dir.exists() || std::fs::read_dir(recovery_dir).unwrap().next().is_none(),
        "oversized update must fail before writing a recovery sidecar"
    );

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            UPDATE,
            "patch_note",
            &params(&[("$note", "patched")]),
        ),
    )
    .await
    .expect("a column patch never sizes or reads the carried reference");
    assert_eq!(result.affected_nodes, 1);
    assert_eq!(
        (
            probes.blob_payload_read_calls(),
            probes.external_blob_probe_calls()
        ),
        (0, 0)
    );
    let kept = db
        .read_blob_at(
            ReadTarget::branch("main"),
            node_blob_cell("Document", "wide", "content"),
        )
        .await
        .unwrap();
    assert!(
        matches!(kept.content, omnigraph::BlobContent::External(_)),
        "the oversized reference is kept as stored"
    );

    const REPLACE: &str = r#"
query replace_content($c: Blob) {
    match { $x: Document, $x.title = "wide" }
    update $x set { content: $c }
}
"#;
    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            REPLACE,
            "replace_content",
            &params(&[("$c", "base64:AQID")]),
        ),
    )
    .await
    .expect("assigning the oversized Blob is not charged for its old bytes");
    assert_eq!(result.affected_nodes, 1);
    assert_eq!(probes.external_blob_probe_calls(), 0);
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    assert_eq!(
        probes.blob_payload_read_calls(),
        0,
        "assigning the oversized Blob never reads its old cell"
    );
    assert_eq!(probes.blob_managed_batch_read_calls(), 0);
    let bytes = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Document", "wide", "content"),
    )
    .await;
    assert_eq!(&bytes[..], &[1, 2, 3]);
}

/// A predicate update that rewrites whole rows (here beside a second
/// statement on the type, an insert whose selection matches nothing) carries many rows' Blob cells: it reads the managed
/// ones in one batched read and the external one through its admitted object,
/// and rewrites each exactly; the null stays null and the external becomes
/// managed. The same update alone patches `note` (issue #1264) and reads no
/// Blob payload at all.
#[tokio::test]
async fn mutation_update_carries_mixed_blob_rows_through_batched_managed_read() {
    use base64::Engine;

    const SCHEMA: &str = r#"
node Document {
    title: String @key
    shelf: String
    content: Blob?
    note: String?
}
node Marker {
    name: String @key
}
"#;
    const UPDATE: &str = r#"
query update_shelf($note: String) {
    match { $x: Document, $x.shelf = "a" }
    update $x set { note: $note }
    match { $m: Marker, $m.name = "nobody" }
    replace Document { title: "never", shelf: "never" }
}

query patch_shelf($note: String) {
    match { $x: Document, $x.shelf = "a" }
    update $x set { note: $note }
}
"#;

    let sources = tempfile::tempdir().unwrap();
    let external_path = sources.path().join("carried.bin");
    std::fs::write(&external_path, b"carried external bytes").unwrap();
    let external_uri = url::Url::from_file_path(&external_path)
        .unwrap()
        .to_string();
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(sources.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    // The graph root must lie outside every external base.
    let graph_dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(graph_dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );

    let managed: Vec<(&str, Vec<u8>)> = vec![
        ("inline", b"inline bytes".to_vec()),
        ("packed", vec![b'p'; 96 * 1024]),
        ("empty", Vec::new()),
        ("packed-two", vec![b'q'; 70 * 1024]),
    ];
    let mut lines = managed
        .iter()
        .map(|(title, bytes)| {
            serde_json::json!({
                "type": "Document",
                "data": {
                    "title": title,
                    "shelf": "a",
                    "content": format!(
                        "base64:{}",
                        base64::engine::general_purpose::STANDARD.encode(bytes)
                    ),
                },
            })
            .to_string()
        })
        .collect::<Vec<_>>();
    lines.push(
        serde_json::json!({"type": "Document", "data": {"title": "null", "shelf": "a", "content": null}})
            .to_string(),
    );
    lines.push(
        serde_json::json!({"type": "Document", "data": {"title": "external", "shelf": "a", "content": external_uri}})
            .to_string(),
    );
    lines.push(
        serde_json::json!({"type": "Document", "data": {"title": "other-shelf", "shelf": "b", "content": "base64:AQID"}})
            .to_string(),
    );
    // A full-table overwrite keeps the admitted external reference as a descriptor.
    db.load_jsonl(&lines.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            UPDATE,
            "update_shelf",
            &params(&[("$note", "moved")]),
        ),
    )
    .await
    .unwrap();
    assert_eq!(result.affected_nodes, 6);
    assert_eq!(probes.external_blob_payload_read_calls(), 1);
    assert_eq!(
        probes.blob_payload_read_calls() - probes.external_blob_payload_read_calls(),
        managed.len() as u64,
        "one payload read per carried managed value"
    );
    assert_eq!(
        probes.blob_managed_batch_read_calls(),
        1,
        "the managed values are read through one batched read, not one read per value"
    );

    for (title, bytes) in &managed {
        let actual = read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Document", *title, "content"),
        )
        .await;
        assert!(actual == *bytes, "{title} changed through the update");
    }
    assert_eq!(
        read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Document", "external", "content"),
        )
        .await,
        b"carried external bytes",
        "the carried external reference is copied into a managed value"
    );
    let null = db
        .read_blob_at(
            ReadTarget::branch("main"),
            node_blob_cell("Document", "null", "content"),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(null, OmniError::Manifest(ref error) if error.kind == omnigraph::error::ManifestErrorKind::NotFound),
        "the null cell stays null, got {null:?}"
    );

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            UPDATE,
            "patch_shelf",
            &params(&[("$note", "patched")]),
        ),
    )
    .await
    .unwrap();
    assert_eq!(result.affected_nodes, 6);
    assert_eq!(
        (
            probes.blob_payload_read_calls(),
            probes.blob_managed_batch_read_calls()
        ),
        (0, 0),
        "the update alone patches `note` and reads no Blob payload"
    );
    for (title, bytes) in &managed {
        let actual = read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Document", *title, "content"),
        )
        .await;
        assert!(actual == *bytes, "{title} changed through the patch");
    }
}

/// Blob puts retain their fixed cap under raised session allowances.
/// Lower allowances also bound the put and its carried sibling payloads.
/// Rust: the GQT format has no Blob put step.
#[tokio::test]
async fn blob_put_payload_bound_is_inclusive_and_counts_carried_siblings() {
    use base64::Engine;
    use omnigraph::settings::{SettingId, SettingValue, Source};

    const DEFAULT_LIMIT: usize = 32 * 1024 * 1024;
    const LOWERED_LIMIT: usize = 4096;
    const SCHEMA: &str = "node Document { title: String @key content: Blob? preview: Blob? }\n";
    let dir = tempfile::tempdir().unwrap();
    let mut db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    let preview = format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(vec![5_u8; 3000])
    );
    let rows = format!(
        "{}\n{}",
        serde_json::json!({"type": "Document", "data": {"title": "lone"}}),
        serde_json::json!({"type": "Document", "data": {"title": "paired", "preview": preview}}),
    );
    db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
    let cell = |title: &str, property: &str| node_blob_cell("Document", title, property);
    let refused_put = |error: &OmniError, limit: usize, actual: usize| {
        matches!(error, OmniError::ResourceLimitExceeded { resource, limit: l, actual: a }
            if resource == "Blob write payload bytes"
                && *l == limit as u64
                && *a == actual as u64)
    };

    db.set(
        SettingId::WriteMaxBytes,
        &SettingValue::Integer((2 * DEFAULT_LIMIT) as i64),
        Source::File,
    )
    .unwrap();
    db.put_blob_at_as(
        "main",
        cell("lone", "content"),
        bytes::Bytes::from(vec![7_u8; DEFAULT_LIMIT]),
        None,
        None,
    )
    .await
    .expect("a value of exactly the fixed Blob put limit is admitted");
    let stored =
        read_managed_blob_bytes(&db, ReadTarget::branch("main"), cell("lone", "content")).await;
    assert_eq!(stored.len(), DEFAULT_LIMIT);
    let head = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let over = db
        .put_blob_at_as(
            "main",
            cell("lone", "content"),
            bytes::Bytes::from(vec![7_u8; DEFAULT_LIMIT + 1]),
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(
        refused_put(&over, DEFAULT_LIMIT, DEFAULT_LIMIT + 1),
        "{over:?}"
    );
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        head,
        "the refusal precedes any graph effect"
    );

    // A lowered `write_max_bytes` lowers the put's bound and the allowance
    // the carried sibling shares.
    db.set(
        SettingId::WriteMaxBytes,
        &SettingValue::Integer(LOWERED_LIMIT as i64),
        Source::File,
    )
    .unwrap();
    db.put_blob_at_as(
        "main",
        cell("lone", "content"),
        bytes::Bytes::from(vec![7_u8; LOWERED_LIMIT]),
        None,
        None,
    )
    .await
    .expect("a value of exactly the session's limit is admitted");
    let head = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let over = db
        .put_blob_at_as(
            "main",
            cell("lone", "content"),
            bytes::Bytes::from(vec![7_u8; LOWERED_LIMIT + 1]),
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(
        refused_put(&over, LOWERED_LIMIT, LOWERED_LIMIT + 1),
        "{over:?}"
    );
    let carried = db
        .put_blob_at_as(
            "main",
            cell("paired", "content"),
            bytes::Bytes::from(vec![7_u8; 2000]),
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&carried, OmniError::ResourceLimitExceeded { resource, limit, actual }
            if resource == "decoded blob input bytes per operation"
                && *limit == LOWERED_LIMIT as u64
                && *actual == 5000),
        "the carried sibling shares the payload allowance: {carried:?}"
    );
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        head,
        "both refusals precede any graph effect"
    );
}

/// A put never reads the old value of the cell it replaces, so it succeeds
/// when that value is an external reference whose object is gone. Under an
/// admitting policy it carries the row's other cells by value: a managed
/// sibling stays byte-identical, and an external sibling is read and stored as
/// managed bytes, because Lance's merge-insert cannot carry the reference.
#[tokio::test]
async fn blob_put_carries_siblings_by_value_and_never_reads_its_target() {
    const SCHEMA: &str = "node Document { title: String @key content: Blob? preview: Blob? }\n";

    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("sources");
    std::fs::create_dir(&source_dir).unwrap();
    let gone = source_dir.join("gone.bin");
    std::fs::write(&gone, b"about to vanish").unwrap();
    let sibling = source_dir.join("sibling.bin");
    std::fs::write(&sibling, b"external sibling").unwrap();
    let file_uri = |path: &std::path::Path| url::Url::from_file_path(path).unwrap().to_string();
    let allow = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(&source_dir).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_path = root.path().join("graph");
    let db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(allow)
            .unwrap(),
    );
    let rows = format!(
        "{}\n{}",
        serde_json::json!({"type": "Document", "data": {
            "title": "stale-target", "content": file_uri(&gone), "preview": "base64:a2VwdA=="}}),
        serde_json::json!({"type": "Document", "data": {
            "title": "external-sibling", "content": "base64:b2xk", "preview": file_uri(&sibling)}}),
    );
    db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
    std::fs::remove_file(&gone).unwrap();

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.put_blob_at_as(
            "main",
            node_blob_cell("Document", "stale-target", "content"),
            bytes::Bytes::from_static(b"replacement"),
            None,
            None,
        ),
    )
    .await
    .expect("a put never reads the value it replaces");
    assert_eq!(probes.external_blob_probe_calls(), 0);
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    for (property, expected) in [("content", &b"replacement"[..]), ("preview", &b"kept"[..])] {
        assert_eq!(
            read_managed_blob_bytes(
                &db,
                ReadTarget::branch("main"),
                node_blob_cell("Document", "stale-target", property),
            )
            .await,
            expected,
            "{property}"
        );
    }

    db.put_blob_at_as(
        "main",
        node_blob_cell("Document", "external-sibling", "content"),
        bytes::Bytes::from_static(b"new"),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Document", "external-sibling", "preview"),
        )
        .await,
        b"external sibling",
        "the carried external sibling is stored as managed bytes"
    );
}

/// An assignment that reads a Blob from its group's row copies the cell the
/// row selects, read at the write's snapshot: a managed cell's bytes, an
/// external reference's object (materialized as managed bytes by the keyed
/// write, under the graph's external Blob policy), and a null cell as null,
/// in `update`, `insert`, `upsert` and `replace`. A write over several rows
/// reads each source column's chosen cells in one batched read, and only the
/// cells a row chooses; their bytes are charged to `write_max_bytes` before
/// any is read; two rows giving one entity two different Blobs are `E4`.
/// Each write publishes once. A ranged source is the next test's.
#[tokio::test]
async fn blob_read_from_a_row_copies_the_cell_its_row_selects() {
    use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};
    const SCHEMA: &str = r#"
node Document {
    title: String @key
    content: Blob?
    note: String?
}
edge Feeds: Document -> Document {
    content: Blob?
}
"#;
    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("sources");
    std::fs::create_dir(&source_dir).unwrap();
    let object = source_dir.join("object.bin");
    std::fs::write(&object, b"external object").unwrap();
    let object_uri = url::Url::from_file_path(&object).unwrap().to_string();
    let allow = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(&source_dir).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_path = root.path().join("graph");
    let db = helpers::session(
        Omnigraph::init(graph_path.to_str().unwrap(), SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(allow)
            .unwrap(),
    );
    let node = |title: &str, content: Option<&str>| {
        serde_json::json!({"type": "Document", "data": {"title": title, "content": content}})
            .to_string()
    };
    let edge = |from: &str, to: &str| {
        serde_json::json!({"edge": "Feeds", "from": from, "to": to, "data": {}}).to_string()
    };
    let rows = [
        node("managed", Some("base64:bWFuYWdlZA==")),
        node("external", Some(&object_uri)),
        node("empty", None),
        node("s1", Some("base64:b25l")),
        node("s2", Some("base64:dHdv")),
        node("s3", Some("base64:dGhyZWU=")),
        node("t1", Some("base64:b2xk")),
        node("t2", Some("base64:b2xk")),
        node("t3", Some("base64:b2xk")),
        node("target", Some("base64:b2xk")),
        edge("s1", "t1"),
        edge("s2", "t2"),
        edge("s3", "t3"),
    ]
    .join("\n");
    db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
    let cell = |title: &str| node_blob_cell("Document", title, "content");
    let version = || async { snapshot_main(&db).await.unwrap().graph_manifest_version() };
    let copy = |source: &str, statement: &str| {
        format!("query copy() {{ match {{ $s: Document, $s.title = \"{source}\" }} {statement} }}")
    };

    // Several rows: one batched read of the source column, one payload per
    // chosen cell, one publication.
    let before = version().await;
    let probes = MergeWriteProbes::default();
    let result = with_merge_write_probes(
        probes.clone(),
        mutate_main(
            &db,
            "query fan() { match { $s: Document, $s feeds $t } update $t set { content: $s.content } }",
            "fan",
            &params(&[]),
        ),
    )
    .await
    .unwrap();
    assert_eq!(result.affected_nodes, 3);
    assert_eq!(probes.blob_managed_batch_read_calls(), 1);
    assert_eq!(probes.blob_payload_read_calls(), 3);
    assert_eq!(version().await, before + 1);
    for (target, bytes) in [("t1", &b"one"[..]), ("t2", b"two"), ("t3", b"three")] {
        assert_eq!(
            read_managed_blob_bytes(&db, "main", cell(target)).await,
            bytes
        );
    }

    // A managed cell, in each statement.
    for (statement, title) in [
        (
            "match { $t: Document, $t.title = \"target\" } update $t set { content: $s.content }",
            "target",
        ),
        (
            "insert Document { title: \"inserted\", content: $s.content }",
            "inserted",
        ),
        (
            "upsert Document { title: \"upserted\", content: $s.content }",
            "upserted",
        ),
        (
            "replace Document { title: \"replaced\", content: $s.content }",
            "replaced",
        ),
    ] {
        let source = if statement.starts_with("match") {
            "query copy() { match { $s: Document, $t: Document, $s.title = \"managed\" and $t.title = \"target\" } update $t set { content: $s.content } }".to_string()
        } else {
            copy("managed", statement)
        };
        mutate_main(&db, &source, "copy", &params(&[]))
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
        assert_eq!(
            read_managed_blob_bytes(&db, "main", cell(title)).await,
            b"managed",
            "{statement}"
        );
    }

    // An external reference: the keyed write materializes its object.
    mutate_main(
        &db,
        &copy(
            "external",
            "replace Document { title: \"from-external\", content: $s.content }",
        ),
        "copy",
        &params(&[]),
    )
    .await
    .unwrap();
    assert_eq!(
        read_managed_blob_bytes(&db, "main", cell("from-external")).await,
        b"external object"
    );

    // A null cell writes null; `coalesce` passes over it, reading only the
    // cell it chooses.
    let probes = MergeWriteProbes::default();
    with_merge_write_probes(
        probes.clone(),
        mutate_main(
            &db,
            "query copy() { match { $e: Document, $m: Document, $t: Document, $e.title = \"empty\" and $m.title = \"managed\" and $t.title = \"t1\" } update $t set { content: coalesce($e.content, $m.content) } }",
            "copy",
            &params(&[]),
        ),
    )
    .await
    .unwrap();
    assert_eq!(probes.blob_payload_read_calls(), 1);
    assert_eq!(
        read_managed_blob_bytes(&db, "main", cell("t1")).await,
        b"managed"
    );
    mutate_main(
        &db,
        "query copy() { match { $s: Document, $t: Document, $s.title = \"empty\" and $t.title = \"t1\" } update $t set { content: $s.content } }",
        "copy",
        &params(&[]),
    )
    .await
    .unwrap();
    let cleared = db
        .read_blob_at(ReadTarget::branch("main"), cell("t1"))
        .await
        .unwrap_err();
    assert!(
        matches!(&cleared, OmniError::Manifest(error) if error.kind == omnigraph::error::ManifestErrorKind::NotFound),
        "{cleared:?}"
    );

    // The chosen bytes are charged before any is read.
    let before = version().await;
    let probes = MergeWriteProbes::default();
    let refused = with_merge_write_probes(
        probes.clone(),
        mutate_main(
            &db,
            "set write_max_bytes = 10;\nquery fan() { match { $s: Document, $s feeds $t } update $t set { content: $s.content } }",
            "fan",
            &params(&[]),
        ),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            refused,
            OmniError::ResourceLimitExceeded {
                limit: 10,
                actual: 11,
                ..
            }
        ),
        "{refused:?}"
    );
    assert_eq!(probes.blob_payload_read_calls(), 0);
    assert_eq!(version().await, before);

    // Two different Blobs for one entity are `E4`, and nothing publishes.
    let two = mutate_main(
        &db,
        "query two() { match { $s: Document, $t: Document, $t.title = \"target\" and ($s.title = \"s1\" or $s.title = \"s2\") } update $t set { content: $s.content } }",
        "two",
        &params(&[]),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        two.contains("E4") && two.contains("two different Blob values for `content`"),
        "{two}"
    );
    assert_eq!(version().await, before);
}

/// A Blob read from a row whose cell holds a ranged external reference is
/// refused, without naming its URI and before anything publishes: its
/// whole-object spelling would widen it. No public write path creates one,
/// so the fixture writes it raw.
#[tokio::test]
#[cfg(feature = "failpoints")]
async fn blob_read_from_a_row_refuses_a_ranged_external_source() {
    let copy = |source: &str, statement: &str| {
        format!("query copy() {{ match {{ $s: Document, $s.title = \"{source}\" }} {statement} }}")
    };
    let ranged_dir = tempfile::tempdir().unwrap();
    let ranged_uri = ranged_dir.path().to_str().unwrap();
    let ranged_db = Omnigraph::init(
        ranged_uri,
        "node Document {\n    title: String @key\n    content: Blob?\n}\n",
    )
    .await
    .unwrap();
    helpers::seed_ranged_external_blob_row(&ranged_db, ranged_uri).await;
    let ranged_db = helpers::session(ranged_db);
    let before = snapshot_main(&ranged_db)
        .await
        .unwrap()
        .graph_manifest_version();
    let refused = mutate_main(
        &ranged_db,
        &copy(
            "ranged",
            "replace Document { title: \"copy\", content: $s.content }",
        ),
        "copy",
        &params(&[]),
    )
    .await
    .unwrap_err();
    let message = refused.to_string();
    assert!(
        matches!(&refused, OmniError::Manifest(error) if error.kind == omnigraph::error::ManifestErrorKind::BadRequest),
        "{refused:?}"
    );
    assert!(
        message.contains("ranged external Blob descriptor (offset 4, length 8)"),
        "{message}"
    );
    assert!(!message.contains("s3://"), "{message}");
    assert_eq!(
        snapshot_main(&ranged_db)
            .await
            .unwrap()
            .graph_manifest_version(),
        before
    );
}

/// Under a denying policy a put or clear that must carry a stored external
/// reference fails with `StoredExternalBlobDenied` naming that sibling, on a
/// node and on an edge, without effect. A row holding two such cells is
/// recovered by a `merge` load of the whole row, which never reads the stored
/// cells, for a node and an edge; a node can also be recovered by a `.gq`
/// update assigning both cells. An edge has no `.gq` update.
#[tokio::test]
async fn blob_write_under_deny_names_the_carried_reference_and_whole_row_writes_recover() {
    const SCHEMA: &str = r#"
node Document {
    title: String @key
    content: Blob?
    preview: Blob?
}
edge Attachment: Document -> Document {
    payload: Blob?
    thumb: Blob?
}
"#;
    const CLEAR_BOTH: &str = r#"
query clear_both($content: Blob?, $preview: Blob?) {
    match { $x: Document, $x.title = "by-update" }
    update $x set { content: $content, preview: $preview }
}
"#;

    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("sources");
    std::fs::create_dir(&source_dir).unwrap();
    let source = source_dir.join("stored.bin");
    std::fs::write(&source, b"stored external bytes").unwrap();
    let source_uri = url::Url::from_file_path(&source).unwrap().to_string();
    let allow = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(&source_dir).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_path = root.path().join("graph");
    let uri = graph_path.to_str().unwrap().to_string();
    {
        let seeding = helpers::session(
            Omnigraph::init(&uri, SCHEMA)
                .await
                .unwrap()
                .with_external_blob_policy(allow)
                .unwrap(),
        );
        let mut rows = Vec::new();
        for title in ["by-load", "by-update"] {
            rows.push(serde_json::json!({"type": "Document", "data": {
                "title": title, "content": source_uri, "preview": source_uri}}));
        }
        rows.push(serde_json::json!({"edge": "Attachment", "id": "attached",
            "from": "by-load", "to": "by-update",
            "data": {"payload": source_uri, "thumb": source_uri}}));
        let rows = rows
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        seeding
            .load_jsonl(&rows, LoadMode::Overwrite)
            .await
            .unwrap();
    }

    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let head = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let node = |property: &str| node_blob_cell("Document", "by-load", property);
    let edge = |property: &str| BlobCell {
        entity: omnigraph::EntityKind::Edge,
        type_name: "Attachment".into(),
        id: "attached".into(),
        property: property.into(),
    };
    for (cell, carried, type_key) in [
        (node("content"), "preview", "node:Document"),
        (edge("payload"), "thumb", "edge:Attachment"),
    ] {
        let put = db
            .put_blob_at_as(
                "main",
                cell.clone(),
                bytes::Bytes::from_static(b"x"),
                None,
                None,
            )
            .await
            .unwrap_err();
        let clear = db
            .clear_blob_at_as("main", cell.clone(), None, None)
            .await
            .unwrap_err();
        for error in [put, clear] {
            assert!(
                matches!(&error, OmniError::StoredExternalBlobDenied { type_key: key, property, .. }
                    if key == type_key && property == carried),
                "{error:?}"
            );
        }
    }
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        head,
        "a denied carry has no effect"
    );

    let whole_rows = format!(
        "{}\n{}",
        serde_json::json!({"type": "Document", "data": {
            "title": "by-load", "content": "base64:bmV3", "preview": null}}),
        serde_json::json!({"edge": "Attachment", "id": "attached",
            "from": "by-load", "to": "by-update",
            "data": {"payload": "base64:bmV3", "thumb": null}}),
    );
    db.load_jsonl(&whole_rows, LoadMode::Replace)
        .await
        .expect("a replace load of the whole row never reads the stored cells");
    for cell in [node("content"), edge("payload")] {
        assert_eq!(
            read_managed_blob_bytes(&db, ReadTarget::branch("main"), cell).await,
            b"new"
        );
    }
    let mut nulls = params(&[]);
    for name in ["content", "preview"] {
        nulls.insert(
            name.to_string(),
            omnigraph_compiler::query::value::Literal::Null,
        );
    }
    db.mutate("main", CLEAR_BOTH, "clear_both", &nulls)
        .await
        .expect("an update assigning both cells reads neither");
}

/// An update that rewrites whole rows carries an unassigned stored external
/// reference, which needs the graph's policy to admit its source; under Deny
/// the refusal names the row and property. An update that is the mutation's
/// only write to the type patches its scalar columns instead (issue #1264):
/// it keeps the reference without probing, reading or refusing it. Assigning
/// the property (a new value or null) replaces it without reading it.
#[tokio::test]
async fn mutation_update_keeps_or_replaces_stored_external_reference_under_deny_issue_1264() {
    const SCHEMA: &str = r#"
node Document {
    title: String @key
    content: Blob?
    note: String?
}
node Marker {
    name: String @key
}
"#;
    const MUTATIONS: &str = r#"
query update_note($note: String) {
    match { $x: Document, $x.title = "doc" }
    update $x set { note: $note }
}

query update_note_beside_another($note: String) {
    match { $x: Document, $x.title = "doc" }
    update $x set { note: $note }
    match { $m: Marker, $m.name = "nobody" }
    replace Document { title: "never" }
}

query set_content($c: Blob?) {
    match { $x: Document, $x.title = "doc" }
    update $x set { content: $c }
}
"#;

    let root = tempfile::tempdir().unwrap();
    let source_dir = root.path().join("sources");
    std::fs::create_dir(&source_dir).unwrap();
    let source = source_dir.join("stored.bin");
    std::fs::write(&source, b"stored external bytes").unwrap();
    let source_uri = url::Url::from_file_path(&source).unwrap().to_string();
    let allow = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(&source_dir).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let graph_path = root.path().join("graph");
    let uri = graph_path.to_str().unwrap().to_string();
    {
        let seeding = helpers::session(
            Omnigraph::init(&uri, SCHEMA)
                .await
                .unwrap()
                .with_external_blob_policy(allow)
                .unwrap(),
        );
        let row = serde_json::json!({
            "type": "Document",
            "data": {"title": "doc", "content": source_uri, "note": "before"},
        });
        seeding
            .load_jsonl(&row.to_string(), LoadMode::Overwrite)
            .await
            .unwrap();
    }

    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let cell = || node_blob_cell("Document", "doc", "content");
    let stored = db
        .read_blob_at(ReadTarget::branch("main"), cell())
        .await
        .unwrap();
    let omnigraph::BlobContent::External(stored) = stored.content else {
        panic!("overwrite load must retain the external descriptor");
    };
    // A narrow upsert uses the same patch under deny. A load that
    // requires a whole-row rewrite must fail before copying the reference.
    db.mutate(
        "main",
        r#"query retitle() { upsert Document { title: "doc", note: "before" } }"#,
        "retitle",
        &params(&[]),
    )
    .await
    .unwrap();
    let original_head = head_commit_id(&uri).await;
    let err = db
        .load_jsonl(
            r#"{"type":"Document","data":{"title":"doc","note":"unsafe"}}"#,
            LoadMode::Upsert,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("cannot preserve"), "{err}");
    assert_eq!(head_commit_id(&uri).await, original_head);
    let before = snapshot_main(&db).await.unwrap();
    let before_manifest = before.graph_manifest_version();
    let before_table = before
        .dataset("node:Document")
        .unwrap()
        .published_dataset_version;
    let before_head = head_commit_id(&uri).await;

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let error = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            MUTATIONS,
            "update_note_beside_another",
            &params(&[("$note", "after")]),
        ),
    )
    .await
    .unwrap_err();
    match &error {
        OmniError::StoredExternalBlobDenied {
            type_key,
            entity_id,
            property,
            uri,
            ..
        } => {
            assert_eq!(type_key, "node:Document");
            assert_eq!(entity_id, "doc");
            assert_eq!(property, "content");
            assert_eq!(uri, &stored.uri);
        }
        other => panic!("expected StoredExternalBlobDenied, got {other:?}"),
    }
    assert!(error.to_string().contains("assign 'content'"), "{error}");
    assert_eq!(probes.external_blob_probe_calls(), 0);
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    let after = snapshot_main(&db).await.unwrap();
    assert_eq!(after.graph_manifest_version(), before_manifest);
    assert_eq!(
        after
            .dataset("node:Document")
            .unwrap()
            .published_dataset_version,
        before_table
    );
    assert_eq!(head_commit_id(&uri).await, before_head);

    // Alone, the update patches `note` and never touches the stored reference.
    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            MUTATIONS,
            "update_note",
            &params(&[("$note", "after")]),
        ),
    )
    .await
    .expect("a column patch keeps the stored reference without admitting it");
    assert_eq!(result.affected_nodes, 1);
    assert_eq!(probes.external_blob_probe_calls(), 0);
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    let kept = db
        .read_blob_at(ReadTarget::branch("main"), cell())
        .await
        .unwrap();
    let omnigraph::BlobContent::External(kept) = kept.content else {
        panic!("the patch must keep the external descriptor");
    };
    assert_eq!(kept.uri, stored.uri, "the reference is kept as stored");
    assert_eq!(
        latest_update_mode(&db, "main", "node:Document").await,
        Some(lance::dataset::transaction::UpdateMode::RewriteColumns),
        "the sole scalar update stages a column patch"
    );

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            MUTATIONS,
            "set_content",
            &params(&[("$c", "base64:AQID")]),
        ),
    )
    .await
    .unwrap();
    assert_eq!(result.affected_nodes, 1);
    assert_eq!(
        probes.external_blob_probe_calls(),
        0,
        "assigning managed bytes replaces the reference without reading it"
    );
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    let bytes = read_managed_blob_bytes(&db, ReadTarget::branch("main"), cell()).await;
    assert_eq!(&bytes[..], &[1, 2, 3]);

    let mut null_params = omnigraph_compiler::ir::ParamMap::new();
    null_params.insert(
        "c".to_string(),
        omnigraph_compiler::query::value::Literal::Null,
    );
    let result = db
        .mutate("main", MUTATIONS, "set_content", &null_params)
        .await
        .unwrap();
    assert_eq!(result.affected_nodes, 1);
    let cleared = db
        .read_blob_at(ReadTarget::branch("main"), cell())
        .await
        .unwrap_err();
    assert!(cleared.to_string().contains("is null"), "{cleared}");

    let error = db
        .mutate(
            "main",
            MUTATIONS,
            "set_content",
            &params(&[("$c", url::Url::from_file_path(&source).unwrap().as_str())]),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, OmniError::ExternalBlobPolicy { .. }),
        "new external input stays a policy refusal, got {error:?}"
    );
}

/// D₂: a query mixing inserts/updates with deletes is rejected at parse
/// time, BEFORE any I/O. The error shape directs the user to split the
/// query into two mutations.
#[tokio::test]
async fn mutation_rejects_mixed_insert_and_delete_at_parse_time() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    // Capture pre-mutation state on touched tables to confirm no I/O.
    let persons_before = count_rows(&db, "node:Person").await;

    let err = db
        .mutate(
            "main",
            STAGED_QUERIES,
            "mixed_insert_and_delete",
            &mixed_params(&[("$name", "Eve"), ("$victim", "Alice")], &[("$age", 22)]),
        )
        .await
        .expect_err("D₂ must reject mixed insert+delete");
    assert!(
        err.to_string().contains("T76"),
        "the type checker refuses the mixed write: {err}"
    );
    assert!(
        err.to_string().contains("split it into separate mutations"),
        "error message should direct user to split: {err}"
    );

    // No I/O — counts unchanged, branches unchanged.
    let persons_after = count_rows(&db, "node:Person").await;
    assert_eq!(
        persons_before, persons_after,
        "D₂ rejection must fire before any write",
    );
    assert_eq!(db.branch_list().await.unwrap(), vec!["main".to_string()]);
}

/// Overlapping delete predicates must NOT double-count `affected_*`: the
/// contract is the DISTINCT count of rows removed. Two delete groups on one
/// type are refused (`T91`), so the predicates are one group's disjunction
/// `(p1) OR (p2)`, and its node and cascaded edge counts are distinct.
///
/// Fixture: Alice(30), Bob(25), Charlie(35), Diana(28); Knows Alice→Bob,
/// Alice→Charlie, Bob→Diana; WorksAt Alice→Acme, Bob→Globex. `name = "Alice"`
/// ∪ `age > 29` = {Alice, Charlie} (2 distinct nodes); the combined cascade
/// removes {Alice→Bob, Alice→Charlie, Alice→Acme} (3 distinct edges — Charlie
/// adds none new). Buggy per-statement counting reports 3 nodes / 6 edges.
#[tokio::test]
async fn overlapping_delete_predicates_do_not_double_count_affected() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let r = db
        .mutate(
            "main",
            STAGED_QUERIES,
            "delete_overlapping_persons",
            &mixed_params(&[("$name", "Alice")], &[("$threshold", 29)]),
        )
        .await
        .expect("delete-only mutation must succeed");

    assert_eq!(
        r.affected_nodes, 2,
        "distinct nodes removed are {{Alice, Charlie}}; overlapping predicates must not double-count",
    );
    assert_eq!(
        r.affected_edges, 3,
        "distinct edges removed are {{Alice→Bob, Alice→Charlie, Alice→Acme}}; cascade must not double-count",
    );

    // The data is correct regardless of the count: Bob + Diana remain.
    assert_eq!(
        count_rows(&db, "node:Person").await,
        2,
        "Bob and Diana remain"
    );
    assert_eq!(
        count_rows(&db, "edge:Knows").await,
        1,
        "only Bob→Diana remains"
    );
    assert_eq!(
        count_rows(&db, "edge:WorksAt").await,
        1,
        "only Bob→Globex remains",
    );
}

/// Overwrite seeds the wide ids because bulk replacement has no keyed row or byte cap;
/// the edge type makes the overwrite's plan scan the removed ids (`removal: scan`).
/// Rust, not GQT: 16 MiB ids, the on-disk file listing and the stage-write probe.
#[tokio::test]
async fn removed_ids_summed_across_types_refuse_delete_and_overwrite_before_staging() {
    const SCHEMA: &str = "node Person { name: String @key }\nnode Company { name: String @key }\nedge WorksAt: Person -> Company\n";
    const TABLES: [&str; 2] = ["node:Person", "node:Company"];
    const CLEAR: &str = r#"query clear() {
        match { $x: Person, $x.name != "" }
        delete $x
        match { $x: Company, $x.name != "" }
        delete $x
    }"#;

    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    let wide = "x".repeat(16 * 1024 * 1024);
    let input = format!(
        "{}\n{}",
        serde_json::json!({"type":"Person","data":{"name":wide}}),
        serde_json::json!({"type":"Company","data":{"name":wide}}),
    );
    db.load_jsonl(&input, LoadMode::Overwrite).await.unwrap();
    drop(input);
    drop(wide);
    let before_manifest = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let before_heads = native_heads(&db, &TABLES).await;
    let files = files_under(dir.path());

    let error = db
        .mutate("main", CLEAR, "clear", &params(&[]))
        .await
        .expect_err("delete ids must share an operation byte allowance");
    assert!(
        operation_refusal(&error, REMOVED_ID_BYTES),
        "unexpected delete refusal: {error:?}"
    );
    assert_eq!(
        files_under(dir.path()),
        files,
        "a refused delete must leave no staged deletion file"
    );

    let probes = StageWriteProbes::rendezvous(1);
    let error = with_stage_write_probes(
        probes.clone(),
        db.load_jsonl(
            "{\"type\":\"Person\",\"data\":{\"name\":\"small\"}}\n{\"type\":\"Company\",\"data\":{\"name\":\"small\"}}",
            LoadMode::Overwrite,
        ),
    )
    .await
    .expect_err("overwrite removals must share the same bounded id scan");
    assert!(
        operation_refusal(&error, REMOVED_ID_BYTES),
        "unexpected overwrite refusal: {error:?}"
    );
    assert_eq!(
        probes.entered(),
        0,
        "a refused overwrite must precede every table staging call"
    );
    assert_eq!(
        files_under(dir.path()),
        files,
        "a refused overwrite must leave no staged fragment"
    );

    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        before_manifest
    );
    assert_eq!(native_heads(&db, &TABLES).await, before_heads);
    assert_eq!(count_rows(&db, "node:Person").await, 1);
    assert_eq!(count_rows(&db, "node:Company").await, 1);

    with_stage_write_probes(
        probes.clone(),
        db.load_jsonl(
            "{\"type\":\"Person\",\"data\":{\"name\":\"small\"}}",
            LoadMode::Insert,
        ),
    )
    .await
    .expect("a small write must succeed after both refusals");
    assert_eq!(
        probes.entered(),
        1,
        "the same probe must observe the staging call of an accepted load"
    );
    assert_ne!(
        files_under(dir.path()),
        files,
        "the file listing must observe an accepted write"
    );
    let removed = db
        .mutate(
            "main",
            r#"query one() { match { $x: Person, $x.name = "small" }  delete $x }"#,
            "one",
            &params(&[]),
        )
        .await
        .expect("a delete that fits the allowance must succeed after the refusals");
    assert_eq!(removed.affected_nodes, 1);
    assert_eq!(count_rows(&db, "node:Person").await, 1);
}

/// The node id costs 27 bytes; each cascaded edge id costs 17 MiB + 24 and fits alone.
/// Rust, not GQT: two 17 MiB edge ids and the on-disk file listing are outside the case format.
#[tokio::test]
async fn cascaded_edge_ids_share_the_removed_id_allowance_with_the_deleted_node() {
    const SCHEMA: &str = "\
node Hub { name: String @key }
node Leaf { name: String @key }
edge Left: Hub -> Leaf
edge Right: Hub -> Leaf
";
    const TABLES: [&str; 4] = ["node:Hub", "node:Leaf", "edge:Left", "edge:Right"];
    const WIDE: usize = 17 * 1024 * 1024;

    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    let wide = "x".repeat(WIDE);
    let input = format!(
        "{}\n{}\n{}\n{}",
        serde_json::json!({"type":"Hub","data":{"name":"hub"}}),
        serde_json::json!({"type":"Leaf","data":{"name":"leaf"}}),
        serde_json::json!({"edge":"Left","id":wide,"from":"hub","to":"leaf"}),
        serde_json::json!({"edge":"Right","id":wide,"from":"hub","to":"leaf"}),
    );
    db.load_jsonl(&input, LoadMode::Overwrite).await.unwrap();
    drop(input);
    drop(wide);
    let before_manifest = snapshot_main(&db).await.unwrap().graph_manifest_version();
    let before_heads = native_heads(&db, &TABLES).await;
    let files = files_under(dir.path());

    let error = db
        .mutate(
            "main",
            r#"query drop_hub() { match { $x: Hub, $x.name = "hub" }  delete $x }"#,
            "drop_hub",
            &params(&[]),
        )
        .await
        .expect_err("cascaded edge ids must be charged to the mutation's one allowance");
    let charged = (2 * (WIDE + 24) + "hub".len() + 24) as u64;
    assert!(
        matches!(
            error,
            OmniError::ResourceLimitExceeded { ref resource, limit: OPERATION_BYTES, actual }
                if resource == REMOVED_ID_BYTES && actual == charged
        ),
        "the refusal must count the node id and both edge ids ({charged} bytes): {error:?}"
    );
    assert_eq!(
        files_under(dir.path()),
        files,
        "a refused cascade must leave no staged deletion file"
    );
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        before_manifest
    );
    assert_eq!(native_heads(&db, &TABLES).await, before_heads);
    for table in TABLES {
        assert_eq!(count_rows(&db, table).await, 1, "{table}");
    }

    let accepted = db
        .mutate(
            "main",
            r#"query add() { replace Leaf { name: "after" } }"#,
            "add",
            &params(&[]),
        )
        .await
        .expect("a small write must succeed after the refused cascade");
    assert_eq!(accepted.affected_nodes, 1);
    assert_eq!(count_rows(&db, "node:Leaf").await, 2);
}

/// A delete disjunct over a nullable column must not drop a row another
/// disjunct matches just because that column is NULL (SQL UNKNOWN): the row
/// must be deleted and its edges cascaded, never orphaned.
///
/// Data: Charlie (age 35), Zoe (age NULL); Knows Zoe→Charlie. The query deletes
/// `age > 30 or name = "Zoe"`. Zoe must still be deleted and her edge cascaded
/// despite `age > 30` evaluating to UNKNOWN for her.
#[tokio::test]
async fn delete_dedup_filter_does_not_drop_null_column_rows() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = r#"
node Person {
    name: String @key
    age: I32?
}
edge Knows: Person -> Person
"#;
    let data = r#"{"type":"Person","data":{"name":"Charlie","age":35}}
{"type":"Person","data":{"name":"Zoe"}}
{"edge":"Knows","from":"Zoe","to":"Charlie"}"#;
    let db = helpers::session(Omnigraph::init(uri, schema).await.unwrap());
    db.load_jsonl(data, LoadMode::Overwrite).await.unwrap();

    let q = r#"
query del_age_then_name($threshold: I32, $name: String) {
    match { $x: Person, $x.age > $threshold or $x.name = $name }
    delete $x
}
"#;
    let r = db
        .mutate(
            "main",
            q,
            "del_age_then_name",
            &mixed_params(&[("$name", "Zoe")], &[("$threshold", 30)]),
        )
        .await
        .expect("delete-only mutation must succeed");

    assert_eq!(
        count_rows(&db, "node:Person").await,
        0,
        "both Charlie (age>30) and Zoe (name=Zoe, NULL age) must be deleted",
    );
    assert_eq!(
        count_rows(&db, "edge:Knows").await,
        0,
        "Zoe→Charlie must cascade — Zoe's NULL age must not skip her cascade",
    );
    assert_eq!(r.affected_nodes, 2, "Charlie + Zoe");
    assert_eq!(r.affected_edges, 1, "Zoe→Charlie, counted once");
}

/// Two keyed inserts of one person in one write both produce content on
/// `node:Person` and coalesce into one `stage_keyed_write` at end-of-query.
/// The pending image keeps the later version, so the second upsert's value
/// wins. Single Lance commit per table per query.
#[tokio::test]
async fn mixed_insert_and_update_on_same_person_coalesces_to_one_merge() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let pre_version = version_main(&db).await.unwrap();

    let result = db
        .mutate(
            "main",
            STAGED_QUERIES,
            "insert_then_update_same_person",
            &mixed_params(
                &[("$name", "Yves")],
                &[("$insert_age", 10), ("$update_age", 99)],
            ),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_nodes, 2, "two upserts reported");

    // The end-state row carries the update value (last-write-wins via
    // end-of-query dedupe), proving the staged merge_insert ran with the
    // correct source dedupe. Read the underlying Person table directly
    // and assert age=99 for the row we just inserted+updated.
    let batches = read_table(&db, "node:Person").await;
    let mut found_age: Option<i32> = None;
    for batch in &batches {
        let names = batch
            .column_by_name("name")
            .expect("Person table missing 'name' column")
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .expect("'name' should be Utf8");
        let ages = batch
            .column_by_name("age")
            .expect("Person table missing 'age' column")
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .expect("'age' should be I32");
        for i in 0..batch.num_rows() {
            if names.is_valid(i) && names.value(i) == "Yves" {
                if ages.is_valid(i) {
                    found_age = Some(ages.value(i));
                }
            }
        }
    }
    assert_eq!(
        found_age,
        Some(99),
        "dedupe must keep the update's age value, not the insert's",
    );

    // One-publish guarantee: manifest version advanced by exactly 1. The graph
    // commit (`graph_commit` + `graph_head` rows) rides the SAME publish CAS as
    // the table-version rows (RFC-013), so one graph commit is exactly
    // one manifest version bump.
    let post_version = version_main(&db).await.unwrap();
    assert_eq!(
        post_version,
        pre_version + 1,
        "insert+update query must publish exactly once",
    );
}

/// `insert Knows from='Alice' to='Bob'; insert Knows from='Alice' to='Eve'`
/// — both add rows to `edge:Knows`. The accumulator coalesces them into one
/// strict exact-id fenced write at end-of-query. Edge IDs are ULID-generated,
/// but the write still carries the same conflict filter as every graph table.
#[tokio::test]
async fn multiple_edge_inserts_coalesce_to_one_fenced_write() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    // Add Eve so the second edge has a valid endpoint.
    db.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();

    let edges_before = count_rows(&db, "edge:Knows").await;
    let pre_version = version_main(&db).await.unwrap();

    let result = db
        .mutate(
            "main",
            STAGED_QUERIES,
            "insert_two_friends",
            &params(&[("$from", "Alice"), ("$a", "Bob"), ("$b", "Eve")]),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_edges, 2);

    // Both edges visible.
    let edges_after = count_rows(&db, "edge:Knows").await;
    assert_eq!(edges_after, edges_before + 2);

    // One manifest version bump for the two-edge query (atomic publish): the
    // graph commit rides the same publish CAS as the table-version rows
    // (RFC-013).
    let post_version = version_main(&db).await.unwrap();
    assert_eq!(
        post_version,
        pre_version + 1,
        "two-statement edge insert must publish exactly once",
    );
}

/// A multi-statement insert query touching two Person rows produces a
/// single `stage_*` + `commit_staged` per table — verified by checking
/// that the manifest version advances exactly once across the query.
#[tokio::test]
async fn multi_statement_inserts_publish_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let pre_version = version_main(&db).await.unwrap();

    db.mutate(
        "main",
        STAGED_QUERIES,
        "insert_two_persons",
        &mixed_params(
            &[("$a_name", "Owen"), ("$b_name", "Pat")],
            &[("$a_age", 50), ("$b_age", 51)],
        ),
    )
    .await
    .unwrap();

    // One manifest version bump: the graph commit rides the same publish CAS
    // as the table-version rows (RFC-013).
    let post_version = version_main(&db).await.unwrap();
    assert_eq!(
        post_version,
        pre_version + 1,
        "two-statement insert query must publish exactly once",
    );

    // Both rows visible.
    let owen = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Owen")]),
        )
        .await
        .unwrap();
    assert_eq!(owen.num_rows(), 1);
    let pat = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Pat")]),
        )
        .await
        .unwrap();
    assert_eq!(pat.num_rows(), 1);
}

/// A load with a mid-input edge RI violation must leave Lance HEAD on
/// the touched node tables untouched (staged loader never commits any
/// fragment when the load fails). The next load on the same tables
/// succeeds — no `PublishedDatasetVersionMismatch` from drift.
#[tokio::test]
async fn load_with_bad_edge_reference_unblocks_next_load() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap());
    // Seed with the standard fixture so we're working from a non-empty
    // baseline.
    db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();

    let pre_persons = count_rows(&db, "node:Person").await;
    let pre_edges = count_rows(&db, "edge:Knows").await;

    // First load: append a Person + an edge whose `to` points to a
    // non-existent Person. RI fails AFTER the staged Person is in the
    // accumulator but BEFORE the publish.
    let bad = r#"{"type": "Person", "data": {"name": "Mallory", "age": 5}}
{"edge": "Knows", "from": "Mallory", "to": "Ghost"}
"#;
    let err = db
        .load_jsonl(bad, LoadMode::Insert)
        .await
        .expect_err("RI violation must fail the load");
    let OmniError::Manifest(manifest_err) = err else {
        panic!("expected Manifest error, got {err:?}");
    };
    assert!(
        manifest_err.message.contains("not found"),
        "unexpected error: {}",
        manifest_err.message,
    );

    // No write made it to disk: counts unchanged.
    let mid_persons = count_rows(&db, "node:Person").await;
    let mid_edges = count_rows(&db, "edge:Knows").await;
    assert_eq!(
        mid_persons, pre_persons,
        "failed load must not advance Person count"
    );
    assert_eq!(
        mid_edges, pre_edges,
        "failed load must not advance Knows count"
    );

    // Second load against the same tables — succeeds (no HEAD drift).
    let good = r#"{"type": "Person", "data": {"name": "Pat", "age": 55}}"#;
    db.load_jsonl(good, LoadMode::Insert).await.unwrap();
    assert_eq!(
        count_rows(&db, "node:Person").await,
        pre_persons + 1,
        "follow-up load must succeed (no drift)",
    );
}

#[tokio::test]
async fn load_overwrite_with_bad_edge_reference_unblocks_next_load() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap());
    db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();

    let pre_persons = count_rows(&db, "node:Person").await;
    let pre_edges = count_rows(&db, "edge:Knows").await;

    let bad = r#"{"type": "Person", "data": {"name": "Mallory", "age": 5}}
{"edge": "Knows", "from": "Mallory", "to": "Ghost"}
"#;
    let err = db
        .load_jsonl(bad, LoadMode::Overwrite)
        .await
        .expect_err("RI violation must fail overwrite before commit_staged");
    let OmniError::Manifest(manifest_err) = err else {
        panic!("expected Manifest error, got {err:?}");
    };
    assert!(
        manifest_err.message.contains("not found"),
        "unexpected error: {}",
        manifest_err.message,
    );

    assert_eq!(count_rows(&db, "node:Person").await, pre_persons);
    assert_eq!(count_rows(&db, "edge:Knows").await, pre_edges);

    // The good overwrite must be self-consistent: it replaces Person, so it also
    // replaces every edge table that referenced the old Persons. WorksAt is in the
    // batch (pointing the surviving Company at a new Person) so the retained
    // WorksAt rows that named Alice/Bob don't strand against the new node image.
    let good = r#"{"type": "Person", "data": {"name": "Pat", "age": 55}}
{"type": "Person", "data": {"name": "Quinn", "age": 56}}
{"edge": "Knows", "from": "Pat", "to": "Quinn"}
{"edge": "WorksAt", "from": "Pat", "to": "Acme"}
"#;
    db.load_jsonl(good, LoadMode::Overwrite).await.unwrap();
    assert_eq!(count_rows(&db, "node:Person").await, 2);
    assert_eq!(count_rows(&db, "edge:Knows").await, 1);
}

/// Same shape as the RI test above, but driven by a cardinality
/// violation (`@card(0..1)` on `WorksAt`). The staged loader's pending
/// edge accumulator drives the cardinality scan; a violation aborts
/// the load before publish; the next load on the same tables succeeds.
#[tokio::test]
async fn load_with_cardinality_violation_unblocks_next_load() {
    // Use a custom schema where WorksAt has a strict 0..1 cardinality
    // bound — the default test schema leaves WorksAt unbounded. Seed
    // Alice + two companies, then attempt two WorksAt edges from Alice,
    // which violates the bound.
    const CARD_SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I32?
}
node Company {
    name: String @key
}
edge WorksAt: Person -> Company @card(0..1)
"#;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, CARD_SCHEMA).await.unwrap());

    let seed = r#"{"type": "Person", "data": {"name": "Alice", "age": 30}}
{"type": "Company", "data": {"name": "Acme"}}
{"type": "Company", "data": {"name": "Bigco"}}
"#;
    db.load_jsonl(seed, LoadMode::Overwrite).await.unwrap();

    let pre_works = count_rows(&db, "edge:WorksAt").await;

    // Two WorksAt edges from Alice — exceeds @card(0..1).
    let bad = r#"{"edge": "WorksAt", "from": "Alice", "to": "Acme"}
{"edge": "WorksAt", "from": "Alice", "to": "Bigco"}
"#;
    let err = db
        .load_jsonl(bad, LoadMode::Insert)
        .await
        .expect_err("cardinality violation must fail the load");
    let OmniError::Manifest(manifest_err) = err else {
        panic!("expected Manifest error, got {err:?}");
    };
    assert!(
        manifest_err.message.contains("@card violation"),
        "unexpected error: {}",
        manifest_err.message,
    );

    // No edges added; next load on the same edge table succeeds.
    let mid_works = count_rows(&db, "edge:WorksAt").await;
    assert_eq!(mid_works, pre_works);

    let good = r#"{"edge": "WorksAt", "from": "Alice", "to": "Acme"}"#;
    db.load_jsonl(good, LoadMode::Insert).await.unwrap();
    assert_eq!(
        count_rows(&db, "edge:WorksAt").await,
        pre_works + 1,
        "follow-up load must succeed (no drift on edge table)",
    );
}

#[tokio::test]
async fn load_overwrite_with_cardinality_violation_unblocks_next_load() {
    const CARD_SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I32?
}
node Company {
    name: String @key
}
edge WorksAt: Person -> Company @card(0..1)
"#;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, CARD_SCHEMA).await.unwrap());

    let seed = r#"{"type": "Person", "data": {"name": "Alice", "age": 30}}
{"type": "Company", "data": {"name": "Acme"}}
{"type": "Company", "data": {"name": "Bigco"}}
"#;
    db.load_jsonl(seed, LoadMode::Overwrite).await.unwrap();

    let pre_works = count_rows(&db, "edge:WorksAt").await;

    let bad = r#"{"edge": "WorksAt", "from": "Alice", "to": "Acme"}
{"edge": "WorksAt", "from": "Alice", "to": "Bigco"}
"#;
    let err = db
        .load_jsonl(bad, LoadMode::Overwrite)
        .await
        .expect_err("cardinality violation must fail overwrite before commit_staged");
    let OmniError::Manifest(manifest_err) = err else {
        panic!("expected Manifest error, got {err:?}");
    };
    assert!(
        manifest_err.message.contains("@card violation"),
        "unexpected error: {}",
        manifest_err.message,
    );
    assert_eq!(count_rows(&db, "edge:WorksAt").await, pre_works);

    let good = r#"{"edge": "WorksAt", "from": "Alice", "to": "Acme"}"#;
    db.load_jsonl(good, LoadMode::Overwrite).await.unwrap();
    assert_eq!(count_rows(&db, "edge:WorksAt").await, 1);
}

// ─── Chained-mutation correctness — pinned coverage ─────────────────────────

/// Repeated `update`s of one row in one write (#925). Every group of a
/// write selects on its one snapshot, so the issue's chain of groups, a
/// later one re-selecting the rows an earlier one updated, is refused at
/// type check (`T91`) and publishes nothing. Several statements over one
/// group's selection each see the version the statement before wrote: the
/// write's pending rows hold one current version per id, so three updates
/// of Alice stage three successive versions, end at the last, count three
/// and publish once, where the pending table that kept every version
/// matched Alice twice in the third statement.
#[tokio::test]
async fn chained_updates_with_overlapping_predicate_respects_intermediate_value_issue_925() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let pre_version = version_main(&db).await.unwrap();

    let refused = db
        .mutate(
            "main",
            STAGED_QUERIES,
            "update_then_filter_by_old_value",
            &mixed_params(
                &[("$first_name", "Alice")],
                &[
                    ("$first_new_age", 99),
                    ("$second_threshold", 50),
                    ("$second_new_age", 10),
                    ("$third_new_age", 77),
                ],
            ),
        )
        .await
        .expect_err("a later group re-selecting the type an earlier group changed");
    assert!(refused.to_string().contains("T91"), "{refused}");
    assert_eq!(
        version_main(&db).await.unwrap(),
        pre_version,
        "a refusal publishes nothing"
    );

    let result = db
        .mutate(
            "main",
            STAGED_QUERIES,
            "update_three_times_in_one_group",
            &mixed_params(
                &[("$name", "Alice")],
                &[("$first_age", 99), ("$second_age", 10), ("$third_age", 77)],
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        result.affected_nodes, 3,
        "each statement updates Alice once"
    );
    let batches = read_table(&db, "node:Person").await;
    let mut alice_ages = Vec::new();
    for batch in &batches {
        let names = batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        let ages = batch
            .column_by_name("age")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            if names.is_valid(i) && names.value(i) == "Alice" && ages.is_valid(i) {
                alice_ages.push(ages.value(i));
            }
        }
    }
    assert_eq!(
        alice_ages,
        vec![77],
        "one Alice, at the last statement's value"
    );

    // One manifest version bump: the graph commit rides the same publish CAS
    // as the table-version rows (RFC-013).
    let post_version = version_main(&db).await.unwrap();
    assert_eq!(
        post_version,
        pre_version + 1,
        "chained update must publish exactly once",
    );
}

/// Repeated writes of one entity in one write keep one pending version:
/// sixteen updates of one row stay one pending entity, below
/// `KEYED_WRITE_MAX_ROWS` where the copies once doubled past it; a Blob row
/// rewritten four times retains one version's payload; and a load, whose
/// input is a set, still refuses a key it repeats and a `@unique` value two
/// keys share, writing nothing.
#[tokio::test]
async fn issue_925_multi_update_keeps_one_pending_version_and_preserves_load_semantics() {
    const SCHEMA: &str = r#"
node Item {
    label: String
    step: I64
}
node Doc {
    slug: String @key
    tag: String @unique
    note: String?
    body: Blob?
}
"#;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());

    db.load_jsonl(
        concat!(
            r#"{"type":"Item","data":{"label":"solo","step":0}}"#,
            "\n",
            r#"{"type":"Doc","data":{"slug":"d1","tag":"t1","note":"v0","body":"base64:AQIDBA=="}}"#,
            "\n",
        ),
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // 1. Sixteen updates of one unkeyed row, statements over one group's
    //    selection: with every version kept, the kth statement read 2^(k-2)
    //    copies and the fifteenth passed `keyed entities for node:Item`
    //    (16,384 > 8,192). One version stays pending, and each statement
    //    updates the row once.
    let mut updates =
        String::from("query sixteen_updates() {\n    match { $i: Item, $i.label = \"solo\" }\n");
    for step in 1..=16 {
        updates.push_str(&format!("    update $i set {{ step: {step} }}\n"));
    }
    updates.push_str("}\n");
    let res = db
        .mutate(
            "main",
            &updates,
            "sixteen_updates",
            &std::collections::HashMap::new(),
        )
        .await
        .expect("16 sequential updates on one row must stay within keyed entity cap");
    assert_eq!(res.affected_nodes, 16);
    assert_eq!(count_rows(&db, "node:Item").await, 1);

    // 2. A Blob row inserted and then rewritten four times in one write, under
    //    a `write_max_bytes` that holds two copies of its payload but not the
    //    five versions written: each `upsert` keeps the pending version's
    //    Blob and replaces that version, so the retained payload is one
    //    copy, the write is admitted and the Blob is stored unchanged.
    let blob_payload = vec![0x5Au8; 1024];
    use base64::Engine as _;
    let b64 = format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(&blob_payload)
    );
    let blob_query = r#"set write_max_bytes = 3072;
query four_blob_updates($b: Blob) {
    insert Doc { slug: "d2", tag: "t2", note: "n0", body: $b }
    upsert Doc { slug: "d2", note: "n1" }
    upsert Doc { slug: "d2", note: "n2" }
    upsert Doc { slug: "d2", note: "n3" }
    upsert Doc { slug: "d2", note: "n4" }
}"#;
    let blob_res = db
        .mutate(
            "main",
            blob_query,
            "four_blob_updates",
            &params(&[("$b", &b64)]),
        )
        .await
        .expect("4 rewrites of a pending Blob row must not multiply retained payload bytes");
    assert_eq!(blob_res.affected_nodes, 5);
    let stored_blob = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Doc", "d2", "body"),
    )
    .await;
    assert_eq!(&stored_blob[..], &blob_payload[..]);

    // 3. Loads do not take the statement fold: a key repeated in one load's
    //    input is refused in `insert` and in `replace` mode alike, and so is a
    //    `@unique` value shared by two keys. None of them writes a row.
    for (label, mode, rows, refusal) in [
        (
            "insert load with a repeated key",
            LoadMode::Insert,
            [
                r#"{"type":"Doc","data":{"slug":"dup","tag":"u1"}}"#,
                r#"{"type":"Doc","data":{"slug":"dup","tag":"u2"}}"#,
            ],
            "@unique violation on Doc.slug: value 'dup'",
        ),
        (
            "replace load with a repeated key",
            LoadMode::Replace,
            [
                r#"{"type":"Doc","data":{"slug":"rep","tag":"r1","note":"first"}}"#,
                r#"{"type":"Doc","data":{"slug":"rep","tag":"r2","note":"last"}}"#,
            ],
            "@unique violation on Doc.slug: value 'rep'",
        ),
        (
            "replace load with one @unique value on two keys",
            LoadMode::Replace,
            [
                r#"{"type":"Doc","data":{"slug":"m1","tag":"shared"}}"#,
                r#"{"type":"Doc","data":{"slug":"m2","tag":"shared"}}"#,
            ],
            "@unique violation on Doc.tag: value 'shared'",
        ),
    ] {
        let error = db
            .load_jsonl(&format!("{}\n{}\n", rows[0], rows[1]), mode)
            .await
            .expect_err(label)
            .to_string();
        assert!(error.contains(refusal), "{label} must fail loudly: {error}");
    }
    assert_eq!(
        count_rows(&db, "node:Doc").await,
        2,
        "no refused load wrote a row: only d1 and d2 remain"
    );
}

/// One `delete` of two rows on one node table: both rows are gone and the
/// manifest version advances by 1. Two delete groups on one type are
/// refused (`T91`, every group selects on the write's one snapshot), so the
/// two names are one group's disjunction.
#[tokio::test]
async fn multi_statement_delete_on_same_node_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let pre_persons = count_rows(&db, "node:Person").await;
    let pre_version = version_main(&db).await.unwrap();

    db.mutate(
        "main",
        STAGED_QUERIES,
        "delete_two_persons",
        &params(&[("$first", "Alice"), ("$second", "Bob")]),
    )
    .await
    .expect("multi-delete on same table must succeed");

    assert_eq!(
        count_rows(&db, "node:Person").await,
        pre_persons - 2,
        "both deletes must land",
    );
    // One manifest version bump: the graph commit (delete-only queries record
    // one too) rides the same publish CAS as the table-version rows
    // (RFC-013).
    let post_version = version_main(&db).await.unwrap();
    assert_eq!(
        post_version,
        pre_version + 1,
        "multi-delete query publishes exactly once at end",
    );

    // Both rows actually gone:
    for name in ["Alice", "Bob"] {
        let qr = db
            .query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "get_person",
                &params(&[("$name", name)]),
            )
            .await
            .unwrap();
        assert_eq!(qr.num_rows(), 0, "{name} should be deleted");
    }
}

/// Deleting a node cascades to its edges, so a later group selecting that
/// edge type would read it on the write's snapshot, before the cascade:
/// it is refused at type check (`T91`) and nothing is deleted.
#[tokio::test]
async fn cascade_delete_node_then_explicit_delete_edge_on_same_table() {
    const QUERY: &str = r#"
query cascade_then_explicit($name: String, $other: String) {
    match { $x: Person, $x.name = $name }
    delete $x
    match { $x: Knows, $x.@src = $other }
    delete $x
}
"#;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let pre_knows = count_rows(&db, "edge:Knows").await;
    assert_eq!(
        pre_knows, 3,
        "fixture invariant: TEST_DATA seeds 3 Knows edges"
    );
    let pre_version = version_main(&db).await.unwrap();

    let error = db
        .mutate(
            "main",
            QUERY,
            "cascade_then_explicit",
            &params(&[("$name", "Alice"), ("$other", "Bob")]),
        )
        .await
        .expect_err("a group selecting the edge type an earlier group's cascade changes");
    assert!(error.to_string().contains("T91"), "{error}");
    assert_eq!(count_rows(&db, "edge:Knows").await, pre_knows);
    assert_eq!(version_main(&db).await.unwrap(), pre_version);
}

/// A node delete's cascade reads the edge table through
/// `validate::RemovalEdgeReads`: never one filter over every removed id,
/// whose memory grew with removed ids times edge fragments (#1442). The
/// removal holds more ids than one filter, so with no index every fragment
/// is read whole once and matched in memory; after `ensure_indices`, the
/// indexed fragments are probed one chunk of 8,192 ids per scan and the two
/// appended since are matched. Either way: an edge whose
/// deleted endpoint sits in the last chunk is found, an edge with both
/// endpoints deleted (first chunk as `src`, last chunk as `dst`) is counted
/// once.
/// The scale symptom, peak RSS, is guarded by the `heavy-repro:` tests in
/// `integration/repro_issue_1442.rs`.
#[tokio::test]
async fn delete_cascade_across_removed_id_chunks_counts_each_edge_once_issue_1442() {
    const SCHEMA: &str = "\
node Doc { slug: String @key }
edge Link: Doc -> Doc
";
    const QUERY: &str = r#"
query drop_docs() {
    match { $d: Doc, $d.slug != "keep" }
    delete $d
}
"#;
    let removed = 2 * 8_192 + 5;
    let first = format!("d{:07}", 0);
    let middle = format!("d{:07}", 8_192 + 3);
    let last = format!("d{:07}", removed - 1);

    for indexed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = helpers::session(
            Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
                .await
                .unwrap(),
        );
        let mut input = vec![serde_json::json!({"type":"Doc","data":{"slug":"keep"}}).to_string()];
        input.extend((0..removed).map(|i| {
            serde_json::json!({"type":"Doc","data":{"slug":format!("d{i:07}")}}).to_string()
        }));
        db.load_jsonl(&input.join("\n"), LoadMode::Overwrite)
            .await
            .unwrap();
        // One edge per append, so every edge is its own fragment.
        let append = |from: &str, to: &str| {
            serde_json::json!({"edge":"Link","from":from,"to":to}).to_string()
        };
        for (from, to) in [("keep", last.as_str()), (first.as_str(), last.as_str())] {
            db.load_jsonl(&append(from, to), LoadMode::Insert)
                .await
                .unwrap();
        }
        if indexed {
            db.ensure_indices_as(None).await.unwrap();
        }
        for (from, to) in [("keep", middle.as_str()), ("keep", "keep")] {
            db.load_jsonl(&append(from, to), LoadMode::Insert)
                .await
                .unwrap();
        }

        let result = db
            .mutate("main", QUERY, "drop_docs", &params(&[]))
            .await
            .expect("a cascade over several removed-id chunks must succeed");
        assert_eq!(result.affected_nodes, removed, "indexed: {indexed}");
        assert_eq!(
            result.affected_edges, 3,
            "keep->{last}, {first}->{last} and keep->{middle} are cascaded once each \
             (indexed: {indexed})"
        );
        assert_eq!(count_rows(&db, "node:Doc").await, 1);
        assert_eq!(
            count_rows(&db, "edge:Link").await,
            1,
            "only keep->keep survives (indexed: {indexed})"
        );
    }
}

/// The engine cardinality path must enforce `min` bounds. Pre-fix the
/// engine path silently dropped the min check (a `let _ = card.min;`
/// line). The loader path always enforced both. Post-fix, both paths
/// route through `enforce_cardinality_bounds` which checks both bounds.
///
/// Build a custom schema with `Knows: Person -> Person @card(2..*)`.
/// A new person inserted with a single Knows edge violates min=2. The
/// mutation path must reject.
#[tokio::test]
async fn mutation_insert_edge_enforces_min_cardinality() {
    use omnigraph::loader::LoadMode;

    const MIN_CARD_SCHEMA: &str = r#"
node Person {
    name: String @key
}
edge Knows: Person -> Person @card(2..)
"#;
    const MIN_CARD_QUERY: &str = r#"
query add_person($name: String, $friend: String) {
    replace Person { name: $name }
    insert Knows { @src: $name, @dst: $friend }
}
"#;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, MIN_CARD_SCHEMA).await.unwrap());

    let seed = r#"{"type": "Person", "data": {"name": "Alice"}}
{"type": "Person", "data": {"name": "Bob"}}
{"type": "Person", "data": {"name": "Carol"}}
{"edge": "Knows", "from": "Alice", "to": "Bob", "data": {}}
{"edge": "Knows", "from": "Alice", "to": "Carol", "data": {}}
{"edge": "Knows", "from": "Bob", "to": "Alice", "data": {}}
{"edge": "Knows", "from": "Bob", "to": "Carol", "data": {}}
{"edge": "Knows", "from": "Carol", "to": "Alice", "data": {}}
{"edge": "Knows", "from": "Carol", "to": "Bob", "data": {}}
"#;
    db.load_jsonl(seed, LoadMode::Overwrite).await.unwrap();

    // Dave with a single edge: count=1 < min=2 → reject with clear message.
    let err = db
        .mutate(
            "main",
            MIN_CARD_QUERY,
            "add_person",
            &params(&[("$name", "Dave"), ("$friend", "Alice")]),
        )
        .await
        .expect_err("min cardinality must reject the engine path");
    let OmniError::Manifest(manifest_err) = err else {
        panic!("expected Manifest error, got {err:?}");
    };
    assert!(
        manifest_err.message.contains("@card violation") && manifest_err.message.contains("min 2"),
        "unexpected error: {}",
        manifest_err.message,
    );
}

/// `LoadMode::Replace` on edges must NOT double-count the committed
/// edge AND its updated pending replacement. Build a custom
/// schema where WorksAt has @card(0..1). Seed Alice with one WorksAt to
/// Acme. Then Merge-load the SAME edge id (so it's an update, not an
/// insert) pointing Alice's WorksAt at Bigco. Cardinality must count
/// Alice's edges as 1 (the post-merge count), not 2 (committed + pending).
#[tokio::test]
async fn load_replace_mode_dedupes_edge_for_cardinality_count() {
    use omnigraph::loader::LoadMode;

    const CARD_SCHEMA: &str = r#"
node Person {
    name: String @key
}
node Company {
    name: String @key
}
edge WorksAt: Person -> Company @card(0..1)
"#;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, CARD_SCHEMA).await.unwrap());

    let seed = r#"{"type": "Person", "data": {"name": "Alice"}}
{"type": "Company", "data": {"name": "Acme"}}
{"type": "Company", "data": {"name": "Bigco"}}
{"edge": "WorksAt", "id": "w1", "from": "Alice", "to": "Acme", "data": {}}
"#;
    db.load_jsonl(seed, LoadMode::Overwrite).await.unwrap();

    // Merge-update the same edge id w1 to point at Bigco. Counted naively
    // as union, Alice has 2 WorksAt (committed Acme + pending Bigco) which
    // would trip @card(0..1). With merge dedupe, Alice has 1 WorksAt.
    let merge_data = r#"{"edge": "WorksAt", "id": "w1", "from": "Alice", "to": "Bigco", "data": {}}
"#;
    db.load_jsonl(merge_data, LoadMode::Replace)
        .await
        .expect("Merge update must dedupe the committed edge by id");

    // Confirm there's exactly 1 WorksAt edge after merge.
    assert_eq!(count_rows(&db, "edge:WorksAt").await, 1);
}

/// A Replace load whose input has TWO rows with the same edge id must be
/// deduped at cardinality-count time, not just during end-of-query staging. Without
/// dedup, two pending rows count twice → spurious `@card` violation.
/// With dedup (last-occurrence-wins, mirroring
/// `dedupe_merge_batches_by_id`), the pending side counts once.
///
/// This is a separate path from `load_replace_mode_dedupes_edge_for_cardinality_count`
/// (which dedupes committed-vs-pending). Here we verify pending-vs-pending
/// dedup.
#[tokio::test]
async fn load_replace_mode_dedupes_within_pending_for_cardinality_count() {
    use omnigraph::loader::LoadMode;

    const CARD_SCHEMA: &str = r#"
node Person {
    name: String @key
}
node Company {
    name: String @key
}
edge WorksAt: Person -> Company @card(0..1)
"#;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, CARD_SCHEMA).await.unwrap());

    let seed = r#"{"type": "Person", "data": {"name": "Alice"}}
{"type": "Company", "data": {"name": "Acme"}}
{"type": "Company", "data": {"name": "Bigco"}}
"#;
    db.load_jsonl(seed, LoadMode::Overwrite).await.unwrap();

    // Replace load with the SAME edge id twice — the second row supersedes
    // the first in the end-of-query dedupe. If pending-counting doesn't
    // dedupe, Alice has 2 pending edges → @card(0..1) trips → load
    // fails. With dedupe, Alice has 1 → load succeeds.
    let dup_data = r#"{"edge": "WorksAt", "id": "w1", "from": "Alice", "to": "Acme", "data": {}}
{"edge": "WorksAt", "id": "w1", "from": "Alice", "to": "Bigco", "data": {}}
"#;
    db.load_jsonl(dup_data, LoadMode::Replace)
        .await
        .expect("Replace load with within-input dup ids must dedupe pending count");

    // Exactly one WorksAt edge after the dedup; the second row wins
    // (last-occurrence) so dst should be Bigco.
    assert_eq!(count_rows(&db, "edge:WorksAt").await, 1);
}

/// A Blob-assigning update followed by a non-Blob update of the same row in
/// one group must remain one full-schema merge stream. The second update reads
/// the pending row the first wrote, copies its logical Blob column through,
/// and replaces the pending row under the last-write-wins shadow semantics.
/// This used to produce a partial update batch and fail schema validation at
/// the second op. (A later group cannot re-select a row an earlier group
/// wrote: every group selects on the write's one snapshot, `T91`.)
#[tokio::test]
async fn blob_table_insert_then_non_blob_update_preserves_full_schema() {
    use omnigraph::loader::LoadMode;

    const BLOB_SCHEMA: &str = r#"
node Document {
    title: String @key
    content: Blob?
    note: String?
}
"#;
    const BLOB_QUERIES: &str = r#"
query assign_blob_then_update_note(
    $title: String, $blob: String, $note: String
) {
    match { $x: Document, $x.title = $title }
    update $x set { content: $blob }
    update $x set { note: $note }
}

query upsert_then_replace_blob(
    $title: String, $first: String, $second: String
) {
    replace Document { title: $title, content: $first }
    replace Document { title: $title, content: $second }
}
"#;

    let dir = tempfile::tempdir().unwrap();
    // The graph root must lie outside every external base.
    let graph_dir = tempfile::tempdir().unwrap();
    let uri = graph_dir.path().to_str().unwrap();
    let allowed_path = dir.path().join("allowed-source.bin");
    std::fs::write(&allowed_path, b"last write wins").unwrap();
    let allowed_uri = url::Url::from_file_path(&allowed_path)
        .expect("allowed external source is absolute")
        .to_string();
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(dir.path()).expect("external Blob base is absolute"),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let db = helpers::session(
        Omnigraph::init(uri, BLOB_SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );

    // Keep one committed blob row beside the row the two updates rewrite so
    // the table has the real blob-v2 physical representation while this query
    // exercises the pending union.
    db.load_jsonl(
        r#"{"type":"Document","data":{"title":"seed","content":"base64:AQID"}}
{"type":"Document","data":{"title":"letter"}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();

    let result = db
        .mutate(
            "main",
            BLOB_QUERIES,
            "assign_blob_then_update_note",
            &params(&[
                ("$title", "letter"),
                ("$blob", "base64:BAUG"),
                ("$note", "draft 1"),
            ]),
        )
        .await
        .expect("a Blob update + non-blob update must share a full-schema merge batch");
    assert_eq!(
        result.affected_nodes, 2,
        "one Blob update plus one pending-row update"
    );

    let blob = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Document", "letter", "content"),
    )
    .await;
    assert_eq!(&blob[..], &[4, 5, 6]);

    let qr = db
        .query(
            ReadTarget::branch("main"),
            r#"query get_doc($title: String) {
                match { $d: Document, $d.title = $title }
                return { $d.title, $d.note }
            }"#,
            "get_doc",
            &params(&[("$title", "letter")]),
        )
        .await
        .unwrap();
    assert_eq!(qr.num_rows(), 1);
    let json = qr.to_rust_json().unwrap();
    let row = json.as_array().unwrap().first().unwrap();
    assert_eq!(row["d.title"], "letter");
    assert_eq!(row["d.note"], "draft 1");

    // Mutation coalescing is last-write-wins before URI admission. The first
    // pending value is deliberately outside the allow base; because the
    // second upsert replaces it in the same query, it must cause no policy check,
    // HEAD, or payload read. Only the surviving URI is copied.
    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            BLOB_QUERIES,
            "upsert_then_replace_blob",
            &params(&[
                ("$title", "last-wins"),
                (
                    "$first",
                    "file:///definitely-outside-the-allowed-base/ignored",
                ),
                ("$second", &allowed_uri),
            ]),
        ),
    )
    .await
    .expect("superseded external URI must not participate in admission");
    assert_eq!(result.affected_nodes, 2);
    assert_eq!(probes.external_blob_probe_inputs(), 1);
    assert_eq!(probes.external_blob_probe_calls(), 1);
    assert_eq!(probes.blob_payload_read_calls(), 1);
    let blob = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Document", "last-wins", "content"),
    )
    .await;
    assert_eq!(&blob[..], b"last write wins");
}

/// GQT checks the scalar/vector result. Read the managed payload through
/// the public Blob API and ensure a narrow node upsert leaves it unread.
#[tokio::test]
async fn omitted_managed_blob_survives_keyed_writes_issue_1278() {
    use base64::Engine as _;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            "node Doc { slug: String @key\n title: String\n file: Blob?\n }",
        )
        .await
        .unwrap(),
    );
    let bytes = vec![0x5a; 300_000];
    let file = format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(&bytes)
    );
    let rows = ["a", "b"].map(|slug| {
        serde_json::json!({"type":"Doc","data":{"slug":slug,"title":"old","file":file}}).to_string()
    });
    db.load_jsonl(&rows.join("\n"), LoadMode::Insert)
        .await
        .unwrap();

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.mutate(
            "main",
            r#"query title() { upsert Doc { slug: "a", title: "changed" } }"#,
            "title",
            &params(&[]),
        ),
    )
    .await
    .unwrap();
    assert_eq!(probes.blob_payload_read_calls(), 0);
    let read = |key: &str| node_blob_cell("Doc", key, "file");
    assert_eq!(
        &read_managed_blob_bytes(&db, ReadTarget::branch("main"), read("a")).await[..],
        &bytes
    );

    // The two records omit different columns. Never read or carry a Blob
    // that an explicit null clears on a different row of the same batch.
    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.load_jsonl(
            r#"{"type":"Doc","data":{"slug":"a","file":null}}
{"type":"Doc","data":{"slug":"b","title":"via load"}}"#,
            LoadMode::Upsert,
        ),
    )
    .await
    .unwrap();
    assert_eq!(probes.blob_payload_read_calls(), 1);
    assert!(
        db.read_blob_at(ReadTarget::branch("main"), read("a"))
            .await
            .is_err()
    );
    assert_eq!(
        &read_managed_blob_bytes(&db, ReadTarget::branch("main"), read("b")).await[..],
        &bytes
    );

    db.mutate(
        "main",
        r#"query replace_b() { replace Doc { slug: "b", title: "whole" } }"#,
        "replace_b",
        &params(&[]),
    )
    .await
    .unwrap();
    assert!(
        db.read_blob_at(ReadTarget::branch("main"), read("b"))
            .await
            .is_err()
    );

    // Export omits nulls. Replaying a snapshot over populated rows requires
    // whole-row replacement. The same bytes as a patch keep the old file.
    let snapshot = db.export_jsonl("main", &[]).await.unwrap();
    db.load_jsonl(&rows[0], LoadMode::Replace).await.unwrap();
    db.load_jsonl(&snapshot, LoadMode::Upsert).await.unwrap();
    assert_eq!(
        &read_managed_blob_bytes(&db, ReadTarget::branch("main"), read("a")).await[..],
        &bytes
    );
    db.load_jsonl(&snapshot, LoadMode::Replace).await.unwrap();
    assert_eq!(db.export_jsonl("main", &[]).await.unwrap(), snapshot);
}

/// A load must stop before reading a second table's carried payload.
/// Only a read probe can distinguish this from rejecting at staging.
#[tokio::test]
async fn load_upsert_limits_carried_blobs_before_reading_next_table_issue_1278() {
    use base64::Engine as _;
    use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};
    use omnigraph::settings::{SettingId, SettingValue, Source};

    let dir = tempfile::tempdir().unwrap();
    let schema = r#"
node Doc { slug: String @key file: Blob? }
node Photo { slug: String @key file: Blob? }
edge Shows: Doc -> Photo { file: Blob? @key(@src, @dst) }
"#;
    let mut db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), schema)
            .await
            .unwrap(),
    );
    let file = format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(vec![5_u8; 300_000])
    );
    let seed = [
        serde_json::json!({"type":"Doc","data":{"slug":"d","file":file}}),
        serde_json::json!({"type":"Photo","data":{"slug":"p","file":file}}),
        serde_json::json!({"edge":"Shows","from":"d","to":"p","data":{"file":file}}),
    ]
    .map(|row| row.to_string())
    .join("\n");
    db.load_jsonl(&seed, LoadMode::Insert).await.unwrap();
    let before = version_main(&db).await.unwrap();
    db.set(
        SettingId::WriteMaxBytes,
        &SettingValue::Integer(500_000),
        Source::File,
    )
    .unwrap();
    for next in [
        r#"{"type":"Photo","data":{"slug":"p"}}"#,
        r#"{"edge":"Shows","from":"d","to":"p"}"#,
    ] {
        let source = format!("{}\n{next}", r#"{"type":"Doc","data":{"slug":"d"}}"#);
        let probes = MergeWriteProbes::default();
        let error = with_merge_write_probes(
            probes.clone(),
            db.load_graph_batch("main", &source, LoadMode::Upsert),
        )
        .await
        .unwrap_err()
        .into_completion_evidence()
        .0;
        assert!(
            matches!(&error,
                OmniError::ResourceLimitExceeded { resource, limit: 500_000, actual: 600_000 }
                if resource == "materialized blob payload bytes"
            ),
            "{error:?}"
        );
        assert_eq!(probes.blob_payload_read_calls(), 1);
        assert_eq!(version_main(&db).await.unwrap(), before);
    }
}

/// Two Blob properties interleaved with scalars: an update assigns one Blob and
/// carries the other, on the committed rows and, in a second statement of the
/// same group, on the pending rows the first statement wrote. Carried bytes
/// and scalars keep their values on both rows.
#[tokio::test]
async fn update_assigning_one_of_two_blobs_carries_the_other_byte_identical() {
    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    first: Blob?
    title: String
    second: Blob?
    rank: I64
}
"#;
    const MUTATIONS: &str = r#"
query set_first_twice($a: Blob, $first: Blob) {
    match { $x: Doc, $x.rank > 0 }
    update $x set { first: $a }
    update $x set { first: $first }
}

query clear_second($second: Blob?) {
    match { $x: Doc, $x.rank > 0 }
    update $x set { second: $second }
}
"#;
    const SCALARS: &str = r#"
query scalars() {
    match { $d: Doc }
    return { $d.slug, $d.title, $d.rank }
    order { $d.slug asc }
}
"#;

    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"kept","first":"base64:AQID","title":"kept title","second":"base64:BAUG","rank":3}}
{"type":"Doc","data":{"slug":"fresh","first":"base64:AQID","title":"fresh title","second":"base64:CgsM","rank":7}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();

    let result = db
        .mutate(
            "main",
            MUTATIONS,
            "set_first_twice",
            &params(&[("$a", "base64:BwgJ"), ("$first", "base64:DQ4P")]),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_nodes, 4, "each statement updates both rows");

    let blob = async |slug: &str, property: &str| {
        read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Doc", slug, property),
        )
        .await
    };
    let scalars = async || {
        db.query(ReadTarget::branch("main"), SCALARS, "scalars", &params(&[]))
            .await
            .unwrap()
            .to_rust_json()
            .unwrap()
    };
    let unchanged_scalars = serde_json::json!([
        {"d.slug": "fresh", "d.title": "fresh title", "d.rank": 7},
        {"d.slug": "kept", "d.title": "kept title", "d.rank": 3},
    ]);

    assert_eq!(blob("kept", "first").await, [13, 14, 15]);
    assert_eq!(blob("kept", "second").await, [4, 5, 6]);
    assert_eq!(blob("fresh", "first").await, [13, 14, 15]);
    assert_eq!(blob("fresh", "second").await, [10, 11, 12]);
    assert_eq!(scalars().await, unchanged_scalars);

    let mut null_second = omnigraph_compiler::ir::ParamMap::new();
    null_second.insert(
        "second".to_string(),
        omnigraph_compiler::query::value::Literal::Null,
    );
    let result = db
        .mutate("main", MUTATIONS, "clear_second", &null_second)
        .await
        .unwrap();
    assert_eq!(result.affected_nodes, 2);
    for slug in ["kept", "fresh"] {
        assert_eq!(blob(slug, "first").await, [13, 14, 15], "{slug}");
        let cleared = db
            .read_blob_at(
                ReadTarget::branch("main"),
                node_blob_cell("Doc", slug, "second"),
            )
            .await
            .unwrap_err();
        assert!(cleared.to_string().contains("is null"), "{slug}: {cleared}");
    }
    assert_eq!(scalars().await, unchanged_scalars);
}

/// Two sequential updates to one row must both succeed and retain the second
/// value. This preserves the mutation regression for lance-format/lance#6877
/// alongside the repeated merge-load owner in `consistency.rs`.
#[tokio::test]
async fn second_sequential_update_on_same_row_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    db.mutate(
        "main",
        STAGED_QUERIES,
        "update_age_by_name",
        &mixed_params(&[("$name", "Alice")], &[("$age", 99)]),
    )
    .await
    .expect("first sequential update on Alice must succeed");

    let batches = read_table(&db, "node:Person").await;
    let alice_count: usize = batches
        .iter()
        .map(|b| {
            let names = b
                .column_by_name("name")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            (0..b.num_rows())
                .filter(|i| names.is_valid(*i) && names.value(*i) == "Alice")
                .count()
        })
        .sum();
    assert_eq!(
        alice_count, 1,
        "after first update, exactly one Alice row should be visible"
    );

    db.mutate(
        "main",
        STAGED_QUERIES,
        "update_age_by_name",
        &mixed_params(&[("$name", "Alice")], &[("$age", 42)]),
    )
    .await
    .expect("second sequential update on Alice must succeed");

    let batches = read_table(&db, "node:Person").await;
    let mut alice_age: Option<i32> = None;
    for batch in &batches {
        let names = batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        let ages = batch
            .column_by_name("age")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            if names.is_valid(i) && names.value(i) == "Alice" && ages.is_valid(i) {
                alice_age = Some(ages.value(i));
            }
        }
    }
    assert_eq!(
        alice_age,
        Some(42),
        "Alice's age must reflect the second update"
    );
}

// A raw table ref may have the exact name of a live graph branch. Both
// load and mutate must stage on the inherited table without replacing it.
#[tokio::test]
async fn first_write_preserves_a_same_named_native_table_ref() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    let feature_native = helpers::graph_native_ref(db.uri(), "feature").await;

    // Forge the manifest-unreferenced fork directly at the Lance layer.
    let main = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let person_path = &main.dataset("node:Person").unwrap().dataset_path;
    let person_uri = format!(
        "{}/{}",
        db.uri().trim_end_matches('/'),
        person_path.trim_start_matches('/')
    );
    let original = {
        let mut ds = lance::Dataset::open(&person_uri).await.unwrap();
        let base = ds.version().version;
        let branch = ds.create_branch(&feature_native, base, None).await.unwrap();
        branch.branch_identifier().await.unwrap()
    };

    let row = r#"{"type":"Person","data":{"name":"Zoe","age":30}}"#;
    db.load_as("feature", None, row, LoadMode::Replace, None)
        .await
        .unwrap();

    mutate_branch(
        &db,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Yan")], &[("$age", 41)]),
    )
    .await
    .unwrap();

    let table = lance::Dataset::open(&person_uri).await.unwrap();
    assert_eq!(
        table.list_branches().await.unwrap()[&feature_native].identifier,
        original
    );

    let feature_people = count_rows_branch(&db, "feature", "node:Person").await;
    let main_people = count_rows(&db, "node:Person").await;
    assert!(
        feature_people >= main_people + 2,
        "feature must contain the two new rows on top of the inherited set \
         (feature={feature_people}, main={main_people})"
    );
}

// A node delete cascades to every edge table touching that node, forking those
// edge tables during execution. The up-front fork-queue acquisition must cover
// those cascade-forked edges, not just the node table named in the IR — else
// commit_all's held-guard coverage check fails the write (and, before the
// coverage check was promoted out of debug-only, edge commits would slip
// through unserialized). This drives the new code via a DELETE (the only
// cascading op), on a branch, as the FIRST write (so it actually forks).
#[tokio::test]
async fn branch_cascade_delete_forks_node_and_edges_under_held_queues() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();

    // Baseline inherited from main (Alice has 2 Knows + 1 WorksAt edge).
    let main_people = count_rows(&db, "node:Person").await;
    let main_knows = count_rows(&db, "edge:Knows").await;

    // First write to `feature` is `delete Person Alice`, whose cascade forks
    // node:Person AND edge:Knows + edge:WorksAt. Pre-fix the up-front set held
    // only node:Person, so commit_all's coverage check rejected the write.
    mutate_branch(
        &db,
        "feature",
        MUTATION_QUERIES,
        "remove_person",
        &mixed_params(&[("$name", "Alice")], &[]),
    )
    .await
    .expect("branch cascade-delete must hold queues for cascade-forked edge tables");

    // Alice and her edges are gone on feature; main is untouched.
    assert_eq!(
        count_rows_branch(&db, "feature", "node:Person").await,
        main_people - 1,
        "feature should have Alice removed from the inherited set"
    );
    assert!(
        count_rows_branch(&db, "feature", "edge:Knows").await < main_knows,
        "feature should have Alice's cascade-deleted Knows edges removed"
    );
    assert_eq!(
        count_rows(&db, "node:Person").await,
        main_people,
        "main must be untouched by the branch delete"
    );
}

// #283: a mutation predicate (`where camelField = ...`) on a camelCase column
// must execute, not fail at the Lance scan with "No field named ...". Covers
// both `update` (committed scan via scan_with_pending) and `delete`
// (stage_delete), which share the same emitted SQL filter string.
const CC_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    repoName: String @index
    status: String?
}
"#;
const CC_DATA: &str = r#"{"type":"Doc","data":{"slug":"d1","repoName":"acme","status":"open"}}
{"type":"Doc","data":{"slug":"d2","repoName":"globex","status":"open"}}"#;

#[tokio::test]
async fn camelcase_mutation_predicate_updates_and_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, CC_SCHEMA).await.unwrap());
    db.load_jsonl(CC_DATA, LoadMode::Overwrite).await.unwrap();

    let m = r#"
query set_status($repo: String, $st: String) { match { $x: Doc, $x.repoName = $repo }  update $x set { status: $st } }
query del($repo: String) { match { $x: Doc, $x.repoName = $repo }  delete $x }
"#;

    let upd = db
        .mutate(
            "main",
            m,
            "set_status",
            &params(&[("$repo", "acme"), ("$st", "closed")]),
        )
        .await
        .expect("update with a camelCase predicate must execute");
    assert_eq!(upd.affected_nodes, 1, "exactly the acme Doc should update");

    let del = db
        .mutate("main", m, "del", &params(&[("$repo", "globex")]))
        .await
        .expect("delete with a camelCase predicate must execute");
    assert_eq!(
        del.affected_nodes, 1,
        "exactly the globex Doc should delete"
    );

    assert_eq!(
        count_rows(&db, "node:Doc").await,
        1,
        "one Doc (acme) should remain"
    );
}

// #283 (pending side): a second update of a camelCase-selected row in one
// group must read op-1's staged row from the pending rows. Every group of a
// write selects on its one snapshot (a later group re-selecting the type is
// T91), so the second statement reads the pending row by identity.
#[tokio::test]
async fn camelcase_chained_mutation_reads_pending_by_camelcase() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, CC_SCHEMA).await.unwrap());
    db.load_jsonl(CC_DATA, LoadMode::Overwrite).await.unwrap();

    // op-1 stages a status change to the acme Doc; op-2 re-filters the same
    // camelCase column, so it must match op-1's pending row.
    let m = r#"
query chain($repo: String) {
    match { $x: Doc, $x.repoName = $repo }
    update $x set { status: "stage1" }
    update $x set { status: "stage2" }
}
"#;
    let r = db
        .mutate("main", m, "chain", &params(&[("$repo", "acme")]))
        .await
        .expect(
            "chained camelCase mutation must read the pending row, not fail at the MemTable SELECT",
        );
    assert_eq!(
        r.affected_nodes, 2,
        "both ops should touch the acme Doc (read-your-writes)"
    );
}

/// A node delete matching no edges cascades a 0-row delete into `edge:Knows`
/// that commits no Lance version at all: the registration keeps its pin,
/// no detached version is staged, and the linear HEAD does not move.
#[tokio::test]
async fn node_delete_with_no_incident_edges_leaves_no_edge_table_drift() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let root = dir.path().to_str().unwrap().to_string();

    // A person with NO Knows edges. Deleting it cascades a 0-row delete
    // into `edge:Knows` (the cascade runs for every incident edge type).
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Loner")], &[("$age", 30)]),
    )
    .await
    .unwrap();
    let before = snapshot_main(&db)
        .await
        .unwrap()
        .dataset("edge:Knows")
        .expect("edge:Knows must be in the manifest")
        .clone();
    let full = format!("{}/{}", root.trim_end_matches('/'), before.dataset_path);
    let head_before = Dataset::open(&full).await.unwrap().version().version;
    let detached_before = helpers::collector::detached_versions(&full).await;
    let pin_before = pinned_version(&db, "main", "edge:Knows").await;

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "remove_person",
        &params(&[("$name", "Loner")]),
    )
    .await
    .expect("the delete succeeds");

    let after = snapshot_main(&db)
        .await
        .unwrap()
        .dataset("edge:Knows")
        .expect("edge:Knows must be in the manifest")
        .clone();
    assert_eq!(
        pinned_version(&db, "main", "edge:Knows").await,
        pin_before,
        "a 0-row cascade delete publishes no new pin for edge:Knows"
    );
    assert_eq!(
        after.published_dataset_version,
        before.published_dataset_version
    );
    assert_eq!(
        helpers::collector::detached_versions(&full).await,
        detached_before,
        "a 0-row cascade delete stages no detached version on edge:Knows"
    );
    assert_eq!(
        Dataset::open(&full).await.unwrap().version().version,
        head_before,
        "a 0-row cascade delete commits no linear version on edge:Knows"
    );
}

/// RFC-013 PR2 #1b: the publisher folds the new `known_state` in-memory after a
/// publish instead of re-scanning `__manifest`. That fold MUST be byte-identical
/// to a fresh re-scan, or the warm coordinator silently desyncs. After a sequence
/// of writes (insert, a second insert to the same table, then a delete that
/// advances the table version), the in-memory coordinator holds the folded state;
/// a freshly reopened graph rebuilds it via a real `read_manifest_state` scan.
/// Counting `node:Person` off each resolves the table at the version each side
/// recorded — a fold that set the wrong version (or path → open failure) makes the
/// in-memory count diverge from the reopened one. Reopen is the scan side; the live
/// `db` is the fold side.
#[tokio::test]
async fn post_publish_fold_matches_fresh_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;

    db.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "fold_a")], &[("$age", 30)]),
    )
    .await
    .unwrap();
    db.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "fold_b")], &[("$age", 31)]),
    )
    .await
    .unwrap();
    db.mutate(
        "main",
        MUTATION_QUERIES,
        "remove_person",
        &mixed_params(&[("$name", "fold_a")], &[]),
    )
    .await
    .unwrap();

    // Fold side: count resolves the snapshot from the in-memory folded known_state.
    let folded = count_rows(&db, "node:Person").await;

    // Scan side: a fresh open rebuilds known_state via `read_manifest_state`.
    let reopened = Omnigraph::open(uri).await.unwrap();
    let scanned = count_rows(&reopened, "node:Person").await;

    assert_eq!(
        folded, scanned,
        "post-publish fold diverged from a fresh re-scan (folded {folded} vs scanned {scanned})"
    );
}

const FIND_PERSON_QUERY: &str = r#"
query find_person($name: String) {
    match { $p: Person, $p.name = $name }
    return { $p.name }
}
"#;

/// Regression: iss-merge-rowid-overlap-corrupts-filtered-reads / lance#7444.
///
/// A same-key replace load reuses the updated rows'
/// stable row ids in the rewritten fragments while the superseded fragment
/// keeps its full row-id sequence plus a deletion vector — overlapping
/// cross-fragment id ranges, legal per the Lance row-id-lineage spec. A
/// later delete punches a hole in that overlapping range; on unpatched
/// Lance 7.0.0 `RowIdIndex::new` then fails any filtered scan that needs
/// the id→address map ("all columns in a record batch must have the same
/// length" in release, a "Wrong range" debug assert). Fixed upstream by
/// lance#7480 and shipped in the pinned crates.io Lance release.
#[tokio::test]
async fn filtered_read_after_merge_update_and_delete_keeps_row_ids_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap());

    let seed: String = (1..=40)
        .map(|i| format!("{{\"type\":\"Person\",\"data\":{{\"name\":\"p{i}\",\"age\":{i}}}}}\n"))
        .collect();
    db.load_jsonl(&seed, LoadMode::Replace).await.unwrap();

    // Same-key updates: Lance Operation::Update rewrites these 15 rows into
    // new fragments that keep their original stable row ids (the overlap).
    let updates: String = (1..=15)
        .map(|i| {
            format!(
                "{{\"type\":\"Person\",\"data\":{{\"name\":\"p{i}\",\"age\":{}}}}}\n",
                100 + i
            )
        })
        .collect();
    db.load_jsonl(&updates, LoadMode::Replace).await.unwrap();

    // The delete adds a deletion vector, so the overlapping region no longer
    // densely tiles its id range — the shape lance#7444 choked on.
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "remove_person",
        &mixed_params(&[("$name", "p20")], &[]),
    )
    .await
    .unwrap();

    // Filtered point lookups must still resolve: an updated row, an
    // untouched row, and the deleted row (absent), each via the key filter.
    for (name, expected) in [("p3", vec!["p3"]), ("p30", vec!["p30"]), ("p20", vec![])] {
        let result = query_main(
            &db,
            FIND_PERSON_QUERY,
            "find_person",
            &mixed_params(&[("$name", name)], &[]),
        )
        .await
        .unwrap_or_else(|e| panic!("filtered read for {name} failed: {e}"));
        let got = first_column_sorted(&result);
        assert_eq!(got, expected, "filtered read for {name}");
    }
}

/// Isolation control for the regression above: the same load/delete/filtered
/// read walk WITHOUT same-key updates (append-only merges, disjoint keys)
/// never produces overlapping row-id ranges and passed on the historical
/// unpatched substrate as well.
/// If this one fails alongside the merge-update case, the defect is not the
/// lance#7444 overlap shape.
#[tokio::test]
async fn filtered_read_after_append_and_delete_is_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap());

    let seed: String = (1..=40)
        .map(|i| format!("{{\"type\":\"Person\",\"data\":{{\"name\":\"p{i}\",\"age\":{i}}}}}\n"))
        .collect();
    db.load_jsonl(&seed, LoadMode::Replace).await.unwrap();

    // Disjoint keys: plain inserts, no fragment rewrite, no id reuse.
    let more: String = (41..=55)
        .map(|i| format!("{{\"type\":\"Person\",\"data\":{{\"name\":\"p{i}\",\"age\":{i}}}}}\n"))
        .collect();
    db.load_jsonl(&more, LoadMode::Replace).await.unwrap();

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "remove_person",
        &mixed_params(&[("$name", "p20")], &[]),
    )
    .await
    .unwrap();

    for (name, expected) in [("p3", vec!["p3"]), ("p50", vec!["p50"]), ("p20", vec![])] {
        let result = query_main(
            &db,
            FIND_PERSON_QUERY,
            "find_person",
            &mixed_params(&[("$name", name)], &[]),
        )
        .await
        .unwrap_or_else(|e| panic!("filtered read for {name} failed: {e}"));
        let got = first_column_sorted(&result);
        assert_eq!(got, expected, "filtered read for {name}");
    }
}

/// The update mode of the transaction that wrote the branch's pinned version
/// of `table_key`, `None` when that transaction is not an `Update`.
async fn latest_update_mode(
    db: &Omnigraph,
    branch: &str,
    table_key: &str,
) -> Option<lance::dataset::transaction::UpdateMode> {
    let dataset = open_pinned_dataset_for_test(db, branch, table_key).await;
    match dataset.read_transaction().await.unwrap()?.operation {
        lance::dataset::transaction::Operation::Update { update_mode, .. } => update_mode,
        _ => None,
    }
}

async fn head_commit_id(uri: &str) -> String {
    CommitGraph::open(uri)
        .await
        .unwrap()
        .head_commit()
        .await
        .unwrap()
        .expect("loaded graph has at least one commit")
        .graph_commit_id
}

/// GitHub #365: `mutate_as_with_expected_head` is a caller-facing
/// compare-and-swap on the branch head. A stale expectation is rejected with
/// `PreconditionFailed` carrying the exact expected/actual commit ids and
/// produces no commit; an expectation naming the current head passes.
#[tokio::test]
async fn mutate_expected_head_precondition_issue_365() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    let stale_head = head_commit_id(&uri).await;

    // Writer A advances the head past the commit both writers read.
    db.mutate(
        "main",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Alice")], &[("$age", 31)]),
    )
    .await
    .unwrap();
    let current_head = head_commit_id(&uri).await;
    assert_ne!(stale_head, current_head);

    // Writer B lost the race: its stale expectation must be rejected before
    // any effect, with the ids the caller needs to re-read and decide again.
    let err = db
        .mutate_as_with_expected_head(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Alice")], &[("$age", 52)]),
            None,
            Some(&stale_head),
        )
        .await
        .unwrap_err();
    match err {
        OmniError::PreconditionFailed {
            branch,
            expected,
            actual,
        } => {
            assert_eq!(branch, "main");
            assert_eq!(expected, stale_head);
            assert_eq!(actual.as_deref(), Some(current_head.as_str()));
        }
        other => panic!("expected PreconditionFailed, got: {other}"),
    }
    assert_eq!(
        head_commit_id(&uri).await,
        current_head,
        "rejected precondition must not produce a commit"
    );

    // An expectation naming the current head passes and returns the exact
    // commit produced by that same manifest publication.
    let receipt = db
        .mutate_as_with_expected_head_receipt(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Alice")], &[("$age", 33)]),
            None,
            Some(&current_head),
        )
        .await
        .unwrap();
    let commit = receipt
        .commit
        .expect("an effectful conditional mutation publishes once");
    assert_eq!(
        commit.parent_commit_id.as_deref(),
        Some(current_head.as_str())
    );
    assert_eq!(head_commit_id(&uri).await, commit.graph_commit_id);

    // A successful conditional no-op has a fresh linearization check but no
    // table or manifest publication, so its receipt carries no commit.
    let current_head = commit.graph_commit_id;
    let no_op = db
        .mutate_as_with_expected_head_receipt(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Missing")], &[("$age", 99)]),
            None,
            Some(&current_head),
        )
        .await
        .unwrap();
    assert_eq!(no_op.result.affected_nodes, 0);
    assert!(no_op.commit.is_none());
    assert_eq!(head_commit_id(&uri).await, current_head);

    // A fresh named branch has no materialized `graph_head:feature` row, but
    // it inherits main's exact lineage head. The read token must expose that
    // effective head because this is the value the mutation gate compares.
    let inherited_head = head_commit_id(&uri).await;
    db.branch_create("feature").await.unwrap();
    let (_, read_head) = db
        .query_with_head(
            ReadTarget::branch("feature"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap();
    assert_eq!(read_head.as_deref(), Some(inherited_head.as_str()));

    // The token returned by the fresh-branch read is immediately usable for a
    // conditional first write on that branch.
    db.mutate_as_with_expected_head(
        "feature",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "Alice")], &[("$age", 34)]),
        None,
        read_head.as_deref(),
    )
    .await
    .unwrap();
    let feature_head = CommitGraph::open_at_branch(&uri, "feature")
        .await
        .unwrap()
        .head_commit()
        .await
        .unwrap()
        .expect("feature first write creates a branch-owned head")
        .graph_commit_id;
    assert_ne!(feature_head, inherited_head);
}

/// A warm handle may refresh its manifest after another handle publishes.
/// The read token and the following write capture must both prefer the exact
/// graph-head row from that refreshed manifest over the handle's older derived
/// lineage cache, or a token returned by the read falsely rejects immediately.
#[tokio::test]
async fn refreshed_warm_read_token_is_accepted_by_next_conditional_write() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let reader = init_and_load(&dir).await;
    let writer = helpers::session(Omnigraph::open(&uri).await.unwrap());

    let (_, before) = reader
        .query_with_head(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap();
    writer
        .mutate(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Alice")], &[("$age", 31)]),
        )
        .await
        .unwrap();

    let (_, refreshed) = reader
        .query_with_head(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "Alice")]),
        )
        .await
        .unwrap();
    assert_ne!(
        refreshed, before,
        "the warm read must observe writer's commit"
    );
    let durable_head = head_commit_id(&uri).await;
    assert_eq!(
        refreshed.as_deref(),
        Some(durable_head.as_str()),
        "the token must come from the exact refreshed manifest snapshot"
    );

    reader
        .mutate_as_with_expected_head(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Alice")], &[("$age", 32)]),
            None,
            refreshed.as_deref(),
        )
        .await
        .expect("a just-returned warm read token must be usable immediately");
}

/// Tripwire for the precondition/reprepare interaction (GitHub #365): the
/// pre-effect retry loop replays insert-only mutations after an internal
/// `ReadSetChanged`, and a caller precondition must never ride that replay —
/// a retry against the fresh head would silently discard the compare-and-swap
/// the caller asked for. `PreconditionFailed` is a distinct variant so the
/// loop cannot classify it as retryable.
#[tokio::test]
async fn insert_only_mutation_stale_expected_head_is_terminal_issue_365() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    let stale_head = head_commit_id(&uri).await;

    db.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "WriterA")], &[("$age", 41)]),
    )
    .await
    .unwrap();
    let current_head = head_commit_id(&uri).await;

    let err = db
        .mutate_as_with_expected_head(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "WriterB")], &[("$age", 42)]),
            None,
            Some(&stale_head),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, OmniError::PreconditionFailed { .. }),
        "insert-only mutation with a stale expectation must surface \
         PreconditionFailed, got: {err}"
    );
    assert_eq!(
        head_commit_id(&uri).await,
        current_head,
        "rejected insert must not produce a commit"
    );
    let absent = query_main(
        &db,
        TEST_QUERIES,
        "get_person",
        &params(&[("$name", "WriterB")]),
    )
    .await
    .unwrap();
    assert_eq!(absent.num_rows(), 0, "rejected insert must leave no row");
}

/// `stage_all` now stages independent tables at the loader's concurrency
/// (issue #504). The deterministic rendezvous proves both table-storage futures
/// are in flight together at width 4, while width 1 peaks at one. The same query
/// also runs against two fresh stores and must land the same observable effects:
/// affected counts, per-table row counts, the inserted person's row values, and
/// the exact edge endpoint pairs all agree.
///
/// The width is forced through the task-local seam rather than the env var on
/// purpose: `#[serial]` only excludes other `#[serial]` tests, so an env-mutating
/// test still races every unannotated test in this binary — and `set_var` under a
/// live multi-thread runtime violates `setenv`'s thread-safety precondition. The
/// scoped override is process-safe and cannot leak past the future.
#[tokio::test]
async fn multi_table_staging_matches_serial_staging() {
    type Observation = (
        usize,
        usize,
        usize,
        usize,
        Option<i32>,
        Vec<(String, String)>,
    );

    async fn run_once(concurrency: usize, release_after: usize) -> (Observation, u64, u64) {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        let probes = StageWriteProbes::rendezvous(release_after);
        let observed = probes.clone();
        let mutation_params = mixed_params(
            &[("$name", "Nadia"), ("$a", "Alice"), ("$b", "Bob")],
            &[("$age", 41)],
        );
        // Keep the large mutation state machine behind one pointer while two
        // task-local scopes wrap it; debug test threads otherwise retain the
        // complete nested future on their stack.
        let staged =
            helpers::with_setting(&db, "stage_write_concurrency", &concurrency.to_string());
        let mutation = Box::pin(staged.mutate(
            "main",
            STAGED_QUERIES,
            "person_with_two_friends",
            &mutation_params,
        ));
        let mutation = with_stage_write_probes(probes, mutation);
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), mutation)
            .await
            .expect("configured staging width never reached the rendezvous")
            .unwrap();
        // Nadia's stored age proves the node batch landed with its values,
        // not just its cardinality.
        let mut nadia_age: Option<i32> = None;
        for batch in &read_table(&db, "node:Person").await {
            let names = batch
                .column_by_name("name")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            let ages = batch
                .column_by_name("age")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                if names.value(i) == "Nadia" {
                    nadia_age = Some(ages.value(i));
                }
            }
        }
        // The exact endpoint pairs prove the edge batches landed unswapped.
        let mut edges: Vec<(String, String)> = Vec::new();
        for batch in &read_table(&db, "edge:Knows").await {
            let from = batch
                .column_by_name("__src")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            let to = batch
                .column_by_name("__dst")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                edges.push((from.value(i).to_string(), to.value(i).to_string()));
            }
        }
        edges.sort();
        let result = (
            result.affected_nodes,
            result.affected_edges,
            count_rows(&db, "node:Person").await,
            count_rows(&db, "edge:Knows").await,
            nadia_age,
            edges,
        );
        (result, observed.entered(), observed.peak_in_flight())
    }

    let (serial, serial_entered, serial_peak) = run_once(1, 1).await;
    assert_eq!(
        serial_entered, 2,
        "the mutation must stage exactly two tables"
    );
    assert_eq!(serial_peak, 1, "width 1 must keep table staging serial");

    let (concurrent, concurrent_entered, concurrent_peak) = run_once(4, 2).await;
    assert_eq!(
        concurrent_entered, 2,
        "the mutation must stage exactly two tables"
    );
    assert_eq!(
        concurrent_peak, 2,
        "width 4 must overlap both independent table-storage futures"
    );
    assert_eq!(
        serial, concurrent,
        "staging concurrency must not change any observable effect"
    );
}

// ─── Edge @key write-path pins ───────────────────────────────────────────────

const EDGE_KEY_WRITE_SCHEMA: &str = r#"
node Person { name: String @key }
edge Knows: Person -> Person {
    since: String?
    @key(@src, @dst)
}
"#;

const EDGE_KEY_WRITE_SEED: &str = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Person","data":{"name":"Bob"}}"#;

/// A query is constructive or destructive, never both: a mutation mixing a
/// delete and an insert of the same derived edge id is refused with the
/// split guidance. Across two mutations the later commit wins: a delete
/// then a re-insert of the same key re-creates the row under the same
/// derived id.
#[tokio::test]
async fn keyed_edge_delete_then_reinsert_spans_two_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, EDGE_KEY_WRITE_SCHEMA).await.unwrap());
    db.load_jsonl(EDGE_KEY_WRITE_SEED, LoadMode::Overwrite)
        .await
        .unwrap();

    const MUTATIONS: &str = r#"
query seed_knows() {
    insert Knows { @src: "Alice", @dst: "Bob", since: "2020" }
}

query replace_knows() {
    match { $x: Knows, $x.@src = "Alice" }
    delete $x
    insert Knows { @src: "Alice", @dst: "Bob", since: "2021" }
}

query drop_knows() {
    match { $x: Knows, $x.@src = "Alice" }
    delete $x
}
"#;
    mutate_main(&db, MUTATIONS, "seed_knows", &params(&[]))
        .await
        .unwrap();

    let err = mutate_main(&db, MUTATIONS, "replace_knows", &params(&[]))
        .await
        .expect_err("a mutation mixing a delete and an insert must be refused");
    assert!(err.to_string().contains("T76"), "got: {}", err);

    mutate_main(&db, MUTATIONS, "drop_knows", &params(&[]))
        .await
        .unwrap();
    assert_eq!(count_rows(&db, "edge:Knows").await, 0);

    mutate_main(&db, MUTATIONS, "seed_knows", &params(&[]))
        .await
        .expect("re-inserting a deleted key re-creates the row");
    assert_eq!(count_rows(&db, "edge:Knows").await, 1);
}

/// Edge key immutability is enforced structurally: an edge's endpoints and
/// key are its identity, and the type checker refuses an `update` that
/// assigns one (`T93`), so nothing reaches the executor.
#[tokio::test]
async fn update_refuses_an_edge_endpoint_pinning_key_immutability() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, EDGE_KEY_WRITE_SCHEMA).await.unwrap());
    db.load_jsonl(EDGE_KEY_WRITE_SEED, LoadMode::Overwrite)
        .await
        .unwrap();

    const MUTATIONS: &str = r#"
query move_edge() {
    match { $x: Knows, $x.@src = "Alice" }
    update $x set { @dst: "Bob" }
}
"#;
    let err = mutate_main(&db, MUTATIONS, "move_edge", &params(&[]))
        .await
        .expect_err("an update of an edge's endpoint must be refused");
    assert!(
        err.to_string().contains("T93") && err.to_string().contains("an endpoint of `Knows`"),
        "got: {}",
        err
    );
}

/// Issue #1264: an `update` of one scalar on a type with a Blob and a vector
/// patches the assigned column in place when that saves bytes, so the bytes it
/// writes do not follow the size of the row: the graph grows by about the same
/// small amount whether each row holds a 64 KiB or a 1 MiB Blob, the
/// transaction is Lance's `RewriteColumns`, and the Blob bytes, vectors and
/// stable row ids are as before. A one-row update of a large table whose
/// omitted columns are a small vector rewrites the whole row, which writes
/// less there. The read and write byte counts per Blob size and match count
/// are measured with GQT `--measure` (see the pull request); this test keeps
/// the write side and the mode choice.
#[tokio::test]
async fn update_of_one_scalar_patches_instead_of_rewriting_blobs_and_vectors_issue_1264() {
    use arrow_array::cast::AsArray;
    use base64::Engine as _;
    use lance::dataset::transaction::UpdateMode;

    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    age: I32
    score: I32?
    content: Blob?
    emb: Vector(8)?
}
"#;
    const UPDATE: &str = r#"
query bump($slug: String) {
    match { $x: Doc, $x.slug = $slug }
    update $x set { score: 1 }
}
query bump_all() {
    match { $x: Doc, $x.age >= 0 }
    update $x set { score: 2 }
}
"#;

    fn dir_bytes(path: &std::path::Path) -> u64 {
        std::fs::read_dir(path)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let meta = entry.metadata().unwrap();
                if meta.is_dir() {
                    dir_bytes(&entry.path())
                } else {
                    meta.len()
                }
            })
            .sum()
    }

    async fn vectors(db: &Omnigraph) -> Vec<(String, Vec<f32>, u64)> {
        let ds = open_pinned_dataset_for_test(db, "main", "node:Doc").await;
        let mut scanner = ds.scan();
        scanner.with_row_id();
        let batch = scanner
            .project(&["slug", "emb"])
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        let slugs = batch.column_by_name("slug").unwrap().as_string::<i32>();
        let embs = batch.column_by_name("emb").unwrap().as_fixed_size_list();
        let row_ids = batch
            .column_by_name("_rowid")
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>();
        let mut rows = (0..batch.num_rows())
            .map(|row| {
                let values = embs.value(row);
                let values = values.as_primitive::<arrow_array::types::Float32Type>();
                (
                    slugs.value(row).to_string(),
                    values.values().to_vec(),
                    row_ids.value(row),
                )
            })
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    let mut growth = Vec::new();
    for blob_bytes in [64 * 1024_usize, 1024 * 1024] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());
        let rows = (0..4)
            .map(|row| {
                let payload = vec![row as u8 + 1; blob_bytes];
                serde_json::json!({"type": "Doc", "data": {
                    "slug": format!("d{row}"),
                    "age": row,
                    "content": format!(
                        "base64:{}",
                        base64::engine::general_purpose::STANDARD.encode(&payload)
                    ),
                    "emb": (0..8).map(|i| (row * 8 + i) as f32).collect::<Vec<_>>(),
                }})
                .to_string()
            })
            .collect::<Vec<_>>()
            .join("\n");
        db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
        let before_vectors = vectors(&db).await;

        let before = dir_bytes(dir.path());
        let result = db
            .mutate("main", UPDATE, "bump", &params(&[("$slug", "d2")]))
            .await
            .unwrap();
        assert_eq!(result.affected_nodes, 1);
        let one = dir_bytes(dir.path()) - before;
        assert_eq!(
            latest_update_mode(&db, "main", "node:Doc").await,
            Some(UpdateMode::RewriteColumns),
            "{blob_bytes}: a one-row scalar update of a Blob row patches the column"
        );
        let before = dir_bytes(dir.path());
        let result = db
            .mutate(
                "main",
                UPDATE,
                "bump_all",
                &omnigraph_compiler::ir::ParamMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(result.affected_nodes, 4);
        let all = dir_bytes(dir.path()) - before;
        assert_eq!(
            latest_update_mode(&db, "main", "node:Doc").await,
            Some(UpdateMode::RewriteColumns)
        );
        growth.push((blob_bytes, one, all));

        assert_eq!(
            vectors(&db).await,
            before_vectors,
            "vectors and stable row ids are untouched"
        );
        for row in 0..4 {
            assert_eq!(
                read_managed_blob_bytes(
                    &db,
                    ReadTarget::branch("main"),
                    node_blob_cell("Doc", format!("d{row}"), "content"),
                )
                .await,
                vec![row as u8 + 1; blob_bytes],
                "d{row}: the Blob keeps its bytes"
            );
        }
    }
    for (blob_bytes, one, all) in &growth {
        assert!(
            *one < 64 * 1024 && *all < 64 * 1024,
            "{blob_bytes}-byte Blobs: an update writes no Blob bytes (one row {one}, all rows {all})"
        );
    }
    let (_, small_one, small_all) = growth[0];
    let (_, large_one, large_all) = growth[1];
    assert!(
        large_one.abs_diff(small_one) < 4096 && large_all.abs_diff(small_all) < 4096,
        "the bytes an update writes do not follow the Blob size: {growth:?}"
    );

    // A one-row update of a 512-row fragment whose omitted column is a
    // 32-byte vector: patching would write a column file over every row of
    // the fragment, so it rewrites the row.
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            uri,
            "node Doc {\n    slug: String @key\n    age: I32\n    score: I32?\n    emb: Vector(8)?\n}\n",
        )
        .await
        .unwrap(),
    );
    let rows = (0..512)
        .map(|row| {
            serde_json::json!({"type": "Doc", "data": {
                "slug": format!("d{row}"), "age": row,
                "emb": (0..8).map(|i| (row * 8 + i) as f32).collect::<Vec<_>>(),
            }})
            .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
    db.mutate("main", UPDATE, "bump", &params(&[("$slug", "d2")]))
        .await
        .unwrap();
    assert_eq!(
        latest_update_mode(&db, "main", "node:Doc").await,
        Some(UpdateMode::RewriteRows),
        "a narrow one-row update rewrites the row"
    );
    db.mutate(
        "main",
        UPDATE,
        "bump_all",
        &omnigraph_compiler::ir::ParamMap::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        latest_update_mode(&db, "main", "node:Doc").await,
        Some(UpdateMode::RewriteColumns),
        "an update of every row patches the column"
    );
}

/// `replace` and a `replace` load write the whole row on an existing key:
/// every nullable property the statement or record omits becomes null, a
/// managed Blob and a vector included, and an explicit `null` clears too. A
/// missing required property is refused on an existing key as on a new one.
/// Setting only named properties is `upsert`'s and `update`'s job
/// (`upsert_keeps_omitted_blob_and_vector_issue_1278`). Pinned on main and on
/// a branch, and across a reopen; the GQT case
/// `issue_1278_replace_writes_the_whole_row.gqt` pins the scalar, list and
/// vector rows of the mutation door.
#[tokio::test]
async fn replace_statement_and_load_write_the_whole_row_issue_1278() {
    use arrow_array::cast::AsArray;
    use base64::Engine as _;

    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    title: String
    n: I64?
    tags: [String]?
    emb: Vector(3)?
    file: Blob?
}
"#;
    const WRITES: &str = r#"
query retitle($slug: String) {
    replace Doc { slug: $slug, title: "retitled" }
}
"#;

    fn full_row(slug: &str, byte: u8) -> String {
        serde_json::json!({"type": "Doc", "data": {
            "slug": slug,
            "title": "full",
            "n": 7,
            "tags": ["a", "b"],
            "emb": [1.0, 2.0, 3.0],
            "file": format!(
                "base64:{}",
                base64::engine::general_purpose::STANDARD.encode(vec![byte; 300])
            ),
        }})
        .to_string()
    }

    /// `(title, n, tags, emb)` presence per slug: the title's value and
    /// whether each nullable column holds a value.
    async fn row_state(db: &Omnigraph, branch: &str, slug: &str) -> (String, bool, bool, bool) {
        let ds = open_pinned_dataset_for_test(db, branch, "node:Doc").await;
        let batch = ds
            .scan()
            .project(&["slug", "title", "n", "tags", "emb"])
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        let slugs = batch.column_by_name("slug").unwrap().as_string::<i32>();
        let row = (0..batch.num_rows())
            .find(|&row| slugs.value(row) == slug)
            .unwrap_or_else(|| panic!("{branch}: no row {slug}"));
        let title = batch.column_by_name("title").unwrap().as_string::<i32>();
        (
            title.value(row).to_string(),
            batch.column_by_name("n").unwrap().is_valid(row),
            batch.column_by_name("tags").unwrap().is_valid(row),
            batch.column_by_name("emb").unwrap().is_valid(row),
        )
    }

    async fn blob_is_null(db: &Omnigraph, branch: &str, slug: &str) -> bool {
        match db
            .read_blob_at(
                ReadTarget::branch(branch),
                node_blob_cell("Doc", slug, "file"),
            )
            .await
        {
            Ok(_) => false,
            Err(error) => {
                let text = error.to_string();
                assert!(text.contains("is null for id"), "{branch}/{slug}: {text}");
                true
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, SCHEMA).await.unwrap());
    let seed = [full_row("d1", 1), full_row("d2", 2), full_row("d3", 3)].join("\n");
    db.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();
    db.branch_create("feature").await.unwrap();

    // The mutation door on main, the `replace` load on the branch.
    let result = db
        .mutate("main", WRITES, "retitle", &params(&[("$slug", "d1")]))
        .await
        .unwrap();
    assert_eq!(result.affected_nodes, 1);
    db.load_as(
        "feature",
        None,
        r#"{"type":"Doc","data":{"slug":"d2","title":"merged"}}"#,
        LoadMode::Replace,
        None,
    )
    .await
    .unwrap();
    // An explicit null clears through the `replace` load too.
    db.load_jsonl(
        &serde_json::json!({"type": "Doc", "data": {
            "slug": "d3", "title": "full", "n": 7, "tags": ["a", "b"],
            "emb": null, "file": null,
        }})
        .to_string(),
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // A missing required property is refused on an existing key, by both doors,
    // and moves nothing.
    let error = db
        .mutate(
            "main",
            "query untitled() { replace Doc { slug: \"d2\", n: 1 } }",
            "untitled",
            &params(&[]),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("T12"), "{error}");
    let error = db
        .load_jsonl(
            r#"{"type":"Doc","data":{"slug":"d2","n":1}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("title"), "{error}");

    for reopened in [false, true] {
        let db = if reopened {
            helpers::session(Omnigraph::open(&uri).await.unwrap())
        } else {
            db.clone()
        };
        let when = if reopened {
            "after a reopen"
        } else {
            "before a reopen"
        };
        assert_eq!(
            row_state(&db, "main", "d1").await,
            ("retitled".to_string(), false, false, false),
            "{when}: the keyed insert nulls every omitted property"
        );
        assert!(blob_is_null(&db, "main", "d1").await, "{when}");
        assert_eq!(
            row_state(&db, "feature", "d2").await,
            ("merged".to_string(), false, false, false),
            "{when}: the `replace` load nulls every omitted property on the branch"
        );
        assert!(blob_is_null(&db, "feature", "d2").await, "{when}");
        assert_eq!(
            row_state(&db, "main", "d2").await,
            ("full".to_string(), true, true, true),
            "{when}: main keeps the row the branch replaced"
        );
        assert_eq!(
            read_managed_blob_bytes(
                &db,
                ReadTarget::branch("main"),
                node_blob_cell("Doc", "d2", "file")
            )
            .await,
            vec![2_u8; 300],
            "{when}"
        );
        assert_eq!(
            row_state(&db, "main", "d3").await,
            ("full".to_string(), true, true, false),
            "{when}: an explicit null clears the vector"
        );
        assert!(
            blob_is_null(&db, "main", "d3").await,
            "{when}: and the Blob"
        );
    }
}

/// `upsert` on an existing key keeps every property it does not name, a
/// managed Blob and a vector included, and an explicit `null` clears one; on
/// a new key it creates, an omitted nullable property null. A second
/// `upsert` of a key in the same write keeps what the first wrote. Pinned on
/// main and on a branch, and across a reopen; the GQT case
/// `issue_1278_upsert_keeps_omitted_properties.gqt` pins the scalar, list and
/// vector rows.
#[tokio::test]
async fn upsert_keeps_omitted_blob_and_vector_issue_1278() {
    use arrow_array::cast::AsArray;
    use base64::Engine as _;

    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    title: String
    emb: Vector(3)?
    file: Blob?
}
"#;
    const WRITES: &str = r#"
query retitle($slug: String) {
    upsert Doc { slug: $slug, title: "retitled" }
}
query clear_file($slug: String) {
    upsert Doc { slug: $slug, file: null }
}
query twice() {
    upsert Doc { slug: "d4", title: "four" }
    upsert Doc { slug: "d4", emb: [7.0, 8.0, 9.0] }
}
"#;

    fn full_row(slug: &str, byte: u8) -> String {
        serde_json::json!({"type": "Doc", "data": {
            "slug": slug,
            "title": "full",
            "emb": [1.0, 2.0, 3.0],
            "file": format!(
                "base64:{}",
                base64::engine::general_purpose::STANDARD.encode(vec![byte; 300])
            ),
        }})
        .to_string()
    }

    /// `(title, emb)` of a row.
    async fn row_state(db: &Omnigraph, branch: &str, slug: &str) -> (String, Option<Vec<f32>>) {
        let ds = open_pinned_dataset_for_test(db, branch, "node:Doc").await;
        let batch = ds
            .scan()
            .project(&["slug", "title", "emb"])
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        let slugs = batch.column_by_name("slug").unwrap().as_string::<i32>();
        let row = (0..batch.num_rows())
            .find(|&row| slugs.value(row) == slug)
            .unwrap_or_else(|| panic!("{branch}: no row {slug}"));
        let title = batch.column_by_name("title").unwrap().as_string::<i32>();
        let emb = batch.column_by_name("emb").unwrap().as_fixed_size_list();
        let emb = emb.is_valid(row).then(|| {
            emb.value(row)
                .as_primitive::<arrow_array::types::Float32Type>()
                .values()
                .to_vec()
        });
        (title.value(row).to_string(), emb)
    }

    async fn blob(db: &Omnigraph, branch: &str, slug: &str) -> Option<Vec<u8>> {
        match db
            .read_blob_at(
                ReadTarget::branch(branch),
                node_blob_cell("Doc", slug, "file"),
            )
            .await
        {
            Ok(_) => Some(
                read_managed_blob_bytes(
                    db,
                    ReadTarget::branch(branch),
                    node_blob_cell("Doc", slug, "file"),
                )
                .await,
            ),
            Err(error) => {
                let text = error.to_string();
                assert!(text.contains("is null for id"), "{branch}/{slug}: {text}");
                None
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, SCHEMA).await.unwrap());
    let seed = [full_row("d1", 1), full_row("d2", 2), full_row("d3", 3)].join("\n");
    db.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();
    db.branch_create("feature").await.unwrap();

    db.mutate("main", WRITES, "retitle", &params(&[("$slug", "d1")]))
        .await
        .unwrap();
    db.mutate("feature", WRITES, "retitle", &params(&[("$slug", "d2")]))
        .await
        .unwrap();
    db.mutate("main", WRITES, "clear_file", &params(&[("$slug", "d3")]))
        .await
        .unwrap();
    let result = db
        .mutate("main", WRITES, "twice", &params(&[]))
        .await
        .unwrap();
    assert_eq!(result.affected_nodes, 2);

    // The load door: an `upsert` load keeps what a record omits, on main and
    // on a branch; an explicit null clears; a new key without the required
    // `title` is refused and publishes nothing, while an existing key needs
    // no `title`.
    db.load_jsonl(
        &[full_row("d5", 5), full_row("d6", 6)].join("\n"),
        LoadMode::Insert,
    )
    .await
    .unwrap();
    db.branch_create("loads").await.unwrap();
    db.load_jsonl(
        &[
            r#"{"type":"Doc","data":{"slug":"d5","title":"loaded"}}"#,
            r#"{"type":"Doc","data":{"slug":"d6","emb":[4.0,5.0,6.0],"file":null}}"#,
        ]
        .join("\n"),
        LoadMode::Upsert,
    )
    .await
    .unwrap();
    db.load_as(
        "loads",
        None,
        r#"{"type":"Doc","data":{"slug":"d6","title":"branch"}}"#,
        LoadMode::Upsert,
        None,
    )
    .await
    .unwrap();
    let head = head_commit_id(&uri).await;
    let error = db
        .load_jsonl(
            r#"{"type":"Doc","data":{"slug":"d7","emb":[1.0,1.0,1.0]}}"#,
            LoadMode::Upsert,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("title"), "{error}");
    assert_eq!(
        head_commit_id(&uri).await,
        head,
        "a refused upsert load publishes nothing"
    );

    for reopened in [false, true] {
        let db = if reopened {
            helpers::session(Omnigraph::open(&uri).await.unwrap())
        } else {
            db.clone()
        };
        let when = if reopened {
            "after a reopen"
        } else {
            "before a reopen"
        };
        assert_eq!(
            row_state(&db, "main", "d1").await,
            ("retitled".to_string(), Some(vec![1.0, 2.0, 3.0])),
            "{when}: upsert keeps the vector it does not name"
        );
        assert_eq!(
            blob(&db, "main", "d1").await,
            Some(vec![1_u8; 300]),
            "{when}"
        );
        assert_eq!(
            row_state(&db, "feature", "d2").await,
            ("retitled".to_string(), Some(vec![1.0, 2.0, 3.0])),
            "{when}: the same on a branch"
        );
        assert_eq!(
            blob(&db, "feature", "d2").await,
            Some(vec![2_u8; 300]),
            "{when}"
        );
        assert_eq!(
            row_state(&db, "main", "d2").await,
            ("full".to_string(), Some(vec![1.0, 2.0, 3.0])),
            "{when}: main keeps the row the branch changed"
        );
        assert_eq!(
            row_state(&db, "main", "d3").await,
            ("full".to_string(), Some(vec![1.0, 2.0, 3.0])),
            "{when}: an explicit null clears only the Blob"
        );
        assert_eq!(blob(&db, "main", "d3").await, None, "{when}");
        assert_eq!(
            row_state(&db, "main", "d4").await,
            ("four".to_string(), Some(vec![7.0, 8.0, 9.0])),
            "{when}: a second upsert of a key in one write keeps the first's title"
        );
        assert_eq!(
            blob(&db, "main", "d4").await,
            None,
            "{when}: created without a Blob"
        );
        assert_eq!(
            row_state(&db, "main", "d5").await,
            ("loaded".to_string(), Some(vec![1.0, 2.0, 3.0])),
            "{when}: an upsert load keeps the vector its record omits"
        );
        assert_eq!(
            blob(&db, "main", "d5").await,
            Some(vec![5_u8; 300]),
            "{when}: and the Blob"
        );
        assert_eq!(
            row_state(&db, "main", "d6").await,
            ("full".to_string(), Some(vec![4.0, 5.0, 6.0])),
            "{when}: an upsert load without `title` on an existing key keeps it"
        );
        assert_eq!(blob(&db, "main", "d6").await, None, "{when}: null clears");
        assert_eq!(
            row_state(&db, "loads", "d6").await,
            ("branch".to_string(), Some(vec![1.0, 2.0, 3.0])),
            "{when}: an upsert load on a branch keeps the branch's row"
        );
        assert_eq!(
            blob(&db, "loads", "d6").await,
            Some(vec![6_u8; 300]),
            "{when}"
        );
    }
}

/// `insert` on an existing key fails with `KeyConflict` and publishes
/// nothing, whether the key is committed, staged by an earlier statement of
/// the write, or met while another statement made its table an upsert; the
/// message names `upsert` and `replace`. The GQT case
/// `keyed_insert_refuses_an_existing_key.gqt` pins the rows.
#[tokio::test]
async fn insert_on_an_existing_key_publishes_nothing_issue_1278() {
    const WRITES: &str = r#"
query committed() {
    insert Person { name: "Alice", age: 1 }
}
query same_write() {
    insert Person { name: "Zed", age: 1 }
    insert Person { name: "Zed", age: 2 }
}
query beside_a_replace() {
    replace Person { name: "Bob", age: 99 }
    insert Person { name: "Alice", age: 1 }
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = dir.path().to_str().unwrap();
    let head = head_commit_id(uri).await;
    for name in ["committed", "same_write", "beside_a_replace"] {
        let error = db
            .mutate("main", WRITES, name, &params(&[]))
            .await
            .unwrap_err();
        assert!(
            matches!(error, OmniError::KeyConflict { .. }),
            "{name}: {error:?}"
        );
        let text = error.to_string();
        assert!(
            text.contains("`upsert`") && text.contains("`replace`"),
            "{name}: {text}"
        );
        assert_eq!(head_commit_id(uri).await, head, "{name} published nothing");
    }
    // The load door: an `insert` load of an existing key fails the same way.
    let error = db
        .load_jsonl(
            r#"{"type":"Person","data":{"name":"Alice","age":1}}"#,
            LoadMode::Insert,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, OmniError::KeyConflict { .. }),
        "insert load: {error:?}"
    );
    assert_eq!(
        head_commit_id(uri).await,
        head,
        "the insert load published nothing"
    );
}

/// A mixed keyed batch over a table whose id BTREE leaves a bounded tail
/// uncovered, large enough that the planner's lookup price favors the index,
/// takes Lance's indexed merge route: the route changes the write's cost and
/// not its meaning. Through it `upsert` sets the properties a record names and
/// keeps the rest, the rows of one statement that give a key one value write
/// it once while two values are `E4`, and `insert` of a stored key is
/// `key_conflict`; neither refusal publishes.
// contract: write:1, write:2
#[tokio::test]
async fn keyed_writes_keep_their_meaning_through_the_indexed_merge_route() {
    use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(
        Omnigraph::init(
            uri,
            "node Person { name: String @key age: I32? city: String? }\n",
        )
        .await
        .unwrap(),
    );
    // Three fragments the id BTREE covers, so a one-fragment tail is the
    // bounded tail the route needs.
    for part in 0..3 {
        let rows: String = (part * 3000..(part + 1) * 3000)
            .map(|i| {
                format!("{{\"type\":\"Person\",\"data\":{{\"name\":\"p{i:05}\",\"age\":{i},\"city\":\"c{i}\"}}}}\n")
            })
            .collect();
        db.load_jsonl(&rows, LoadMode::Insert).await.unwrap();
    }
    db.ensure_indices_as(None).await.unwrap();
    // A tail of one fragment the id BTREE does not cover.
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"tail","age":1,"city":"t"}}"#,
        LoadMode::Insert,
    )
    .await
    .unwrap();
    let person = |name: &'static str| {
        let db = db.clone();
        async move {
            let source = format!(
                "query q() {{ match {{ $p: Person, $p.name = \"{name}\" }} return {{ $p.age, $p.city }} }}"
            );
            query_main(&db, &source, "q", &params(&[]))
                .await
                .unwrap()
                .to_rust_json()
                .unwrap()
        }
    };

    // `upsert`: an existing key keeps the property its record omits; a new
    // key is created; the batch took the indexed route.
    let probes = MergeWriteProbes::default();
    with_merge_write_probes(
        probes.clone(),
        db.load_jsonl(
            "{\"type\":\"Person\",\"data\":{\"name\":\"p00001\",\"age\":100}}\n\
             {\"type\":\"Person\",\"data\":{\"name\":\"new\",\"age\":5}}",
            LoadMode::Upsert,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        probes.stage_indexed_merge_insert_calls(),
        1,
        "the mixed upsert takes the indexed merge route"
    );
    assert_eq!(
        person("p00001").await,
        serde_json::json!([{"p.age": 100, "p.city": "c1"}])
    );
    assert_eq!(person("new").await, serde_json::json!([{"p.age": 5}]));

    // One statement's rows giving a key one value write it once; two
    // values are `E4`, and nothing publishes.
    let probes = MergeWriteProbes::default();
    with_merge_write_probes(
        probes.clone(),
        mutate_main(
            &db,
            "query same() { match { $p: Person, $p.name = \"p00002\" or $p.name = \"p00003\" } upsert Person { name: \"p00004\", city: \"same\" } upsert Person { name: \"fresh\", age: 9 } }",
            "same",
            &params(&[]),
        ),
    )
    .await
    .unwrap();
    assert_eq!(probes.stage_indexed_merge_insert_calls(), 1);
    assert_eq!(
        person("p00004").await,
        serde_json::json!([{"p.age": 4, "p.city": "same"}])
    );
    let before = version_main(&db).await.unwrap();
    let two = mutate_main(
        &db,
        "query two() { match { $p: Person, $p.name = \"p00002\" or $p.name = \"p00003\" } upsert Person { name: \"p00004\", age: $p.age } upsert Person { name: \"other\", age: 9 } }",
        "two",
        &params(&[]),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(two.contains("E4"), "{two}");
    assert_eq!(version_main(&db).await.unwrap(), before);

    // `insert` of a stored key beside a new one is `key_conflict`.
    let refused = mutate_main(
        &db,
        "query ins() { insert Person { name: \"p00005\", age: 1 } insert Person { name: \"brand_new\", age: 2 } }",
        "ins",
        &params(&[]),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refused, OmniError::KeyConflict { .. }),
        "{refused:?}"
    );
    assert_eq!(version_main(&db).await.unwrap(), before);
    assert_eq!(person("brand_new").await, serde_json::json!([]));
}

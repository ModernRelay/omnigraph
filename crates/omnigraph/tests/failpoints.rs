#![cfg(feature = "failpoints")]
#![recursion_limit = "512"]

mod helpers;

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_schema::Schema;
use bytes::Bytes;
use lance::Dataset;
use omnigraph::db::{
    GraphCreateReconciliation, Omnigraph, PreparedGraphCreate, ReadTarget, SnapshotId,
    StagingVerdict,
};
use omnigraph::error::{CompletionEvidence, ManifestErrorKind, OmniError};
use omnigraph::instrumentation::{
    MergeWriteProbes, QueryIoProbes, with_merge_write_probes, with_query_io_probes,
};
use omnigraph::loader::LoadMode;
use omnigraph::seams::FailScenario;
use omnigraph::seams::catalog;
use omnigraph::{BlobCell, BlobContent, BlobEtag, BlobPrecondition, BlobWriteOutcome};
use serial_test::serial;

use helpers::collector::{
    KEY_SCORE_SCHEMA, detached_versions, insert_person, insert_scored, keep_one, main_plan,
    merge_three_chunk_chain, pins_in_history, staged_since, table_uri,
};
use helpers::recovery::{branch_head_commit_id, sidecar_operation_ids};
use helpers::{
    MUTATION_QUERIES, Session, TEST_QUERIES, collect_column_strings, count_rows, count_rows_branch,
    forge_linear_head_from_pin, init_and_load, is_detached_version, mixed_params, mutate_main,
    node_blob_cell, params, pinned_version, read_managed_blob_bytes, read_table, version_main,
};

const SCHEMA_V1: &str = "node Person { name: String @key }\n";
const SCHEMA_V2_ADDED_TYPE: &str =
    "node Person { name: String @key }\nnode Company { name: String @key }\n";

const RFC023_KEY_SCHEMA: &str = r#"
node Person {
    name: String @key
    score: I32
}
"#;

const RFC023_EXTERNAL_WRITER_ENV: &str = "OMNIGRAPH_RFC023_EXTERNAL_WRITER";
const RFC023_EXTERNAL_URI_ENV: &str = "OMNIGRAPH_RFC023_EXTERNAL_URI";
const RFC023_EXTERNAL_MODE_ENV: &str = "OMNIGRAPH_RFC023_EXTERNAL_MODE";
const RFC023_EXTERNAL_PAYLOAD_ENV: &str = "OMNIGRAPH_RFC023_EXTERNAL_PAYLOAD";
const RFC023_EXTERNAL_ACTION_ENV: &str = "OMNIGRAPH_RFC023_EXTERNAL_ACTION";

const BLOB_WRITE_SCHEMA: &str = r#"
node Document {
    title: String @key
    content: Blob?
    preview: Blob?
    note: String?
}
"#;

/// `readme` carries content `Hello`, preview `P0` and note `n0`.
const BLOB_WRITE_SEED: &str = r#"{"type":"Document","data":{"title":"readme","content":"base64:SGVsbG8=","preview":"base64:UDA=","note":"n0"}}"#;

const BLOB_WRITE_MUTATIONS: &str = r#"
query set_note($title: String, $note: String) {
    update Document set { note: $note } where title = $title
}
"#;

async fn seed_blob_write_graph(uri: &str) -> Session {
    let db = helpers::session(Omnigraph::init(uri, BLOB_WRITE_SCHEMA).await.unwrap());
    db.load_jsonl(BLOB_WRITE_SEED, LoadMode::Overwrite)
        .await
        .unwrap();
    db
}

fn readme(property: &str) -> BlobCell {
    node_blob_cell("Document", "readme", property)
}

/// The current validator of a managed cell on `branch`.
async fn blob_etag(db: &Omnigraph, branch: &str, cell: BlobCell) -> BlobEtag {
    match db
        .read_blob_at(ReadTarget::branch(branch), cell)
        .await
        .unwrap()
        .content
    {
        BlobContent::Managed { etag, .. } => etag,
        BlobContent::External(external) => panic!("expected a managed value, got {external:?}"),
    }
}

async fn set_readme_note(db: &Session, note: &str) {
    db.mutate(
        "main",
        BLOB_WRITE_MUTATIONS,
        "set_note",
        &params(&[("$title", "readme"), ("$note", note)]),
    )
    .await
    .unwrap();
}

async fn main_commit_count(db: &Omnigraph) -> usize {
    db.list_commits(Some("main")).await.unwrap().len()
}

const OCC_UNIQUE_SCHEMA: &str = r#"
node User {
    name: String @key
    email: String?
    @unique(email)
}
"#;

const OCC_UNIQUE_MUTATIONS: &str = r#"
query insert_user($name: String, $email: String) {
    insert User { name: $name, email: $email }
}
"#;

const OCC_DISJOINT_MUTATIONS: &str = r#"
query set_age($name: String, $age: I32) {
    update Person set { age: $age } where name = $name
}

query insert_company($name: String) {
    insert Company { name: $name }
}
"#;

async fn node_table_uri(db: &Omnigraph, type_name: &str) -> String {
    let table_key = format!("node:{type_name}");
    let snapshot = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    let table_path = &snapshot
        .dataset(&table_key)
        .unwrap_or_else(|| panic!("live manifest has no registration for {table_key}"))
        .dataset_path;
    format!(
        "{}/{}",
        db.uri().trim_end_matches('/'),
        table_path.trim_start_matches('/')
    )
}

/// A graph at `uri` with rows and no built indexes: the index writer has
/// work on every table. `init_and_load` builds the indexes; this does not.
async fn graph_with_unbuilt_indexes(uri: &str) -> Session {
    use omnigraph::loader::LoadMode;
    let db = helpers::session(Omnigraph::init(uri, helpers::TEST_SCHEMA).await.unwrap());
    db.load_jsonl(helpers::TEST_DATA, LoadMode::Overwrite)
        .await
        .unwrap();
    db
}

/// Run one independent-process writer through the public load entry point.
///
/// The parent failpoint test pauses after its final authority check but before
/// it writes a sidecar. A second invocation of this integration-test binary is
/// therefore the smallest faithful stand-in for a foreign process: it does not
/// share the root-scoped in-process gates, and it completes both the Lance
/// effect and manifest publish before the stale parent resumes.
fn run_rfc023_external_writer(
    uri: String,
    mode: LoadMode,
    payload: String,
) -> std::result::Result<(), String> {
    run_rfc023_external_writer_action(uri, mode, payload, "load")
}

fn run_rfc023_external_writer_action(
    uri: String,
    mode: LoadMode,
    payload: String,
    action: &'static str,
) -> std::result::Result<(), String> {
    let mode = mode.as_str();
    let stdout = tempfile::NamedTempFile::new().map_err(|error| error.to_string())?;
    let stderr = tempfile::NamedTempFile::new().map_err(|error| error.to_string())?;
    let mut child = Command::new(std::env::current_exe().map_err(|error| error.to_string())?)
        .arg("--exact")
        .arg("rfc023_external_writer_process")
        .arg("--ignored")
        .arg("--nocapture")
        .env(RFC023_EXTERNAL_WRITER_ENV, "1")
        .env(RFC023_EXTERNAL_URI_ENV, uri)
        .env(RFC023_EXTERNAL_MODE_ENV, mode)
        .env(RFC023_EXTERNAL_PAYLOAD_ENV, payload)
        .env(RFC023_EXTERNAL_ACTION_ENV, action)
        .stdout(stdout.reopen().map_err(|error| error.to_string())?)
        .stderr(stderr.reopen().map_err(|error| error.to_string())?)
        .spawn()
        .map_err(|error| error.to_string())?;
    let deadline = std::time::Instant::now()
        + std::time::Duration::from_secs(if action == "schema_apply_company" {
            15
        } else {
            45
        });
    loop {
        if child
            .try_wait()
            .map_err(|error| error.to_string())?
            .is_some()
        {
            break;
        }
        if std::time::Instant::now() >= deadline {
            child.kill().map_err(|error| error.to_string())?;
            child.wait().map_err(|error| error.to_string())?;
            return Err(format!(
                "external writer timed out: {}",
                std::fs::read_to_string(stderr.path()).unwrap_or_default()
            ));
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let status = child.wait().map_err(|error| error.to_string())?;
    if status.success() {
        return Ok(());
    }
    Err(format!(
        "external writer failed with {}\nstdout:\n{}\nstderr:\n{}",
        status,
        std::fs::read_to_string(stdout.path()).unwrap_or_default(),
        std::fs::read_to_string(stderr.path()).unwrap_or_default(),
    ))
}

/// Subprocess-only half of the RFC-023 foreign-writer tests below.
///
/// It is ignored during ordinary test enumeration. The parent starts it by
/// exact name and supplies all state through environment variables. Keep this
/// helper non-`serial`: a child must not contend on serial_test's interprocess
/// lock with the parent that is deliberately waiting for it.
#[test]
#[ignore = "subprocess helper; exercised by RFC-023 failpoint tests"]
fn rfc023_external_writer_process() {
    if std::env::var_os(RFC023_EXTERNAL_WRITER_ENV).is_none() {
        return;
    }
    let uri = std::env::var(RFC023_EXTERNAL_URI_ENV).expect("external writer URI");
    let payload = std::env::var(RFC023_EXTERNAL_PAYLOAD_ENV).expect("external writer payload");
    let mode = std::env::var(RFC023_EXTERNAL_MODE_ENV)
        .expect("external writer mode")
        .parse::<LoadMode>()
        .expect("known load mode");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move {
            let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
            let action =
                std::env::var(RFC023_EXTERNAL_ACTION_ENV).unwrap_or_else(|_| "load".to_string());
            match action.as_str() {
                "load" => {
                    db.load("main", &payload, mode).await.unwrap();
                }
                "load_feature" => {
                    db.load("feature", &payload, mode).await.unwrap();
                }
                "schema_apply_company" => {
                    db.apply_schema(&payload).await.unwrap();
                    let data = if payload.contains("slug: String") {
                        r#"{"type":"Company","data":{"slug":"winner"}}"#
                    } else {
                        r#"{"type":"Company","data":{"name":"winner"}}"#
                    };
                    db.load_jsonl(data, LoadMode::Append).await.unwrap();
                }
                "collector_late_live" | "collector_late_retired" => {
                    db.branch_create("collector-late").await.unwrap();
                    db.load("collector-late", &payload, mode).await.unwrap();
                    if action == "collector_late_retired" {
                        db.branch_merge("collector-late", "main").await.unwrap();
                        db.branch_delete("collector-late").await.unwrap();
                    }
                }
                "collector_late_stranded" => {
                    db.branch_create("collector-late").await.unwrap();
                    let _scenario = FailScenario::setup();
                    {
                        let _fp = catalog::MUTATION_POST_TABLE_COMMIT.fail_once_at(1);
                        let outcome = db
                            .mutate(
                                "collector-late",
                                MUTATION_QUERIES,
                                "insert_person",
                                &mixed_params(&[("$name", "collector-stranded")], &[("$age", 40)]),
                            )
                            .await;
                        assert!(outcome.is_err(), "the staged write must not publish");
                    }
                    db.branch_delete("collector-late").await.unwrap();
                }
                "collector_late_base_carrier" => {
                    db.branch_create("carrier").await.unwrap();
                    db.load("carrier", &payload, LoadMode::Replace)
                        .await
                        .unwrap();
                    db.branch_merge("carrier", "source").await.unwrap();
                    db.branch_merge("carrier", "target").await.unwrap();
                    db.branch_delete("carrier").await.unwrap();
                }
                "collector_advance_merge_source" => {
                    db.load("source", &payload, mode).await.unwrap();
                    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
                    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
                }
                "collector_retired" => {
                    db.branch_delete("collector-existing").await.unwrap();
                }
                "collector_mixed" => {
                    db.load("main", &payload, mode).await.unwrap();
                    db.branch_merge("main", "collector-existing").await.unwrap();
                    db.load(
                        "collector-existing",
                        r#"{"type":"Person","data":{"name":"collector-follow-up","age":41}}"#,
                        LoadMode::Append,
                    )
                    .await
                    .unwrap();
                }
                "merge_target_recreated" => {
                    db.branch_delete("t").await.unwrap();
                    db.branch_create("t").await.unwrap();
                    db.load("t", &payload, mode).await.unwrap();
                }
                "branch_claim" => {
                    let (branch, epoch) = payload.split_once('=').expect("<branch>=<epoch>");
                    assert_eq!(
                        db.claim_branch_writer(branch).await.unwrap(),
                        epoch.parse::<u64>().unwrap()
                    );
                }
                "branch_claim_then_load" => {
                    let (epoch, row) = payload.split_once('=').expect("<epoch>=<row>");
                    assert_eq!(
                        db.claim_branch_writer("main").await.unwrap(),
                        epoch.parse::<u64>().unwrap()
                    );
                    db.load("main", row, mode).await.unwrap();
                }
                "branch_delete" | "branch_recreate" | "branch_recreate_and_claim" => {
                    db.branch_delete(&payload).await.unwrap();
                    if action != "branch_delete" {
                        db.branch_create(&payload).await.unwrap();
                    }
                    if action == "branch_recreate_and_claim" {
                        assert_eq!(db.claim_branch_writer(&payload).await.unwrap(), 1);
                    }
                }
                "branch_create" => {
                    db.branch_create(&payload).await.unwrap();
                }
                "branch_delete_tombstone_only" => {
                    let _scenario = FailScenario::setup();
                    let _fp = catalog::BRANCH_DELETE_POST_TOMBSTONE.fire_always();
                    db.branch_delete(&payload)
                        .await
                        .expect_err("the fault after the tombstone is the delete's error");
                }
                "crash_during_cleanup" => {
                    struct ExitProcess;
                    impl omnigraph::seams::Behavior for ExitProcess {}
                    impl omnigraph::seams::Decide for ExitProcess {
                        fn decide(&self, _: &'static str) -> omnigraph::seams::Decision {
                            std::process::exit(0)
                        }
                    }
                    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 2);
                    let seam = catalog::decide(&payload).expect("cleanup crash boundary");
                    let _crash = seam.install(Arc::new(ExitProcess));
                    let outcome = db.cleanup_as(keep_one(), None).await;
                    panic!("cleanup missed {payload}: {outcome:?}");
                }
                "branch_create_from" => {
                    let (source, name) = payload.split_once('=').expect("<source>=<name>");
                    db.branch_create_from(ReadTarget::branch(source), name)
                        .await
                        .unwrap();
                }
                other => panic!("unknown external writer action '{other}'"),
            }
        });
}

fn collect_i32_column(batches: &[RecordBatch], column: &str) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column_by_name(column)
                .unwrap_or_else(|| panic!("missing column '{column}'"))
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap_or_else(|| panic!("column '{column}' is not Int32"));
            (0..values.len()).map(|row| values.value(row))
        })
        .collect()
}

/// The one node dataset directory the live manifest does not register: the
/// leftover of an abandoned add-type create (ADR 0067).
async fn unregistered_node_table_uri(db: &Omnigraph) -> String {
    let registered: std::collections::BTreeSet<String> = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap()
        .datasets()
        .map(|entry| entry.dataset_path.trim_start_matches('/').to_string())
        .collect();
    let root = db.uri().trim_end_matches('/').to_string();
    let mut orphans: Vec<String> = std::fs::read_dir(format!("{root}/nodes"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| !registered.contains(&format!("nodes/{name}")))
        .collect();
    orphans.sort();
    assert_eq!(
        orphans.len(),
        1,
        "expected exactly one unregistered node dataset, got {orphans:?}"
    );
    format!("{root}/nodes/{}", orphans[0])
}

/// ADR "Branch existence in the catalog": a create failing after its row leaves
/// a listed, not-ready branch; a delete failing after its tombstone leaves it
/// listed and refusing reads as deleted; after its retired row it has deleted.
#[tokio::test]
#[serial]
async fn branch_row_faults_leave_the_rows_as_the_truth() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    let before_commits = db.list_commits(Some("main")).await.unwrap().len();

    for interrupt in [
        || catalog::BRANCH_CREATE_POST_ROW.fire_always(),
        || catalog::BRANCH_CREATE_POST_REF.fire_always(),
    ] {
        {
            let _fp = interrupt();
            db.branch_create("feature")
                .await
                .expect_err("a fault before the tree is the create's error");
        }
        assert_eq!(db.branch_list().await.unwrap(), vec!["main", "feature"]);
        let again = db.branch_create("feature").await.unwrap_err();
        assert!(again.to_string().contains("already exists"), "{again}");
        let read = helpers::snapshot_branch(&db, "feature").await.unwrap_err();
        assert!(read.to_string().contains("is not ready"), "{read}");
        db.branch_delete("feature").await.unwrap();
        assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);
    }

    let after_a_publication = Some(CompletionEvidence::PartlyPublished {
        step_unpublished: false,
    });
    {
        let _fp = catalog::BRANCH_CREATE_POST_ROW.fire_always();
        db.branch_create("feature")
            .await
            .expect_err("a fault before the tree is the create's error");
    }
    {
        let _fp = catalog::BRANCH_DELETE_POST_RETIRED_ROW.fire_always();
        let failed = db
            .branch_delete("feature")
            .await
            .expect_err("a fault after the retired row is the delete's error");
        assert_eq!(
            failed.completion_evidence(),
            after_a_publication,
            "the retired row of a row with no tree was published: {failed}"
        );
    }
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);

    {
        let _fp = catalog::BRANCH_CREATE_POST_TREE.fire_always();
        db.branch_create("feature")
            .await
            .expect_err("a fault after the tree is the create's error");
    }
    assert_eq!(
        count_rows_branch(&db, "feature", "node:Person").await,
        4,
        "the row and the tree both landed"
    );

    {
        let _fp = catalog::BRANCH_DELETE_POST_TOMBSTONE.fire_always();
        let failed = db
            .branch_delete("feature")
            .await
            .expect_err("a fault after the tombstone is the delete's error");
        assert_eq!(failed.completion_evidence(), after_a_publication);
    }
    assert_eq!(db.branch_list().await.unwrap(), vec!["main", "feature"]);
    let read = helpers::snapshot_branch(&db, "feature").await.unwrap_err();
    assert!(read.to_string().contains("was deleted"), "{read}");
    db.branch_delete("feature").await.unwrap();
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);

    db.branch_create("feature").await.unwrap();
    {
        let _fp = catalog::BRANCH_DELETE_POST_RETIRED_ROW.fire_always();
        let failed = db
            .branch_delete("feature")
            .await
            .expect_err("a fault after the retired row is the delete's error");
        assert_eq!(failed.completion_evidence(), after_a_publication);
    }
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);
    assert_eq!(
        db.list_commits(Some("main")).await.unwrap().len(),
        before_commits,
        "branch controls record no graph lineage"
    );

    let loaded = db.list_commits(Some("main")).await.unwrap()[0]
        .graph_commit_id
        .clone();
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();
    let at_load = ReadTarget::snapshot(SnapshotId::new(loaded.clone()));
    {
        let _fp = catalog::BRANCH_CREATE_POST_ROW.fire_always();
        db.branch_create_from(at_load.clone(), "at-load")
            .await
            .expect_err("a fault after the row is the start's error");
    }
    assert_eq!(db.branch_list().await.unwrap(), vec!["main", "at-load"]);
    db.branch_delete("at-load").await.unwrap();
    let created = db.branch_create_from(at_load, "at-load").await.unwrap();
    assert_eq!(created.from_commit_id, loaded);
    assert_eq!(
        count_rows_branch(&db, "at-load", "node:Person").await,
        4,
        "the branch holds the commit's rows, not main's head"
    );

    db.mutate(
        "at-load",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Frank")], &[("$age", 30)]),
    )
    .await
    .unwrap();
    let extents = ["blocks", "singletons"].map(|kind| dir.path().join("__history").join(kind));
    let aside = |extent: &std::path::Path| extent.with_extension("aside");
    std::fs::create_dir_all(dir.path().join("__history")).unwrap();
    for extent in &extents {
        if extent.exists() {
            std::fs::rename(extent, aside(extent)).unwrap();
        }
        std::fs::write(extent, b"").unwrap();
    }
    let failed = db
        .branch_delete("at-load")
        .await
        .expect_err("history that cannot be written is the delete's error");
    assert_eq!(
        failed.completion_evidence(),
        Some(CompletionEvidence::PartlyPublished {
            step_unpublished: true
        }),
        "settling the branch's history publishes nothing: {failed}"
    );
    for extent in &extents {
        std::fs::remove_file(extent).unwrap();
        if aside(extent).exists() {
            std::fs::rename(aside(extent), extent).unwrap();
        }
    }
    assert_eq!(db.branch_list().await.unwrap(), vec!["main", "at-load"]);
    db.branch_delete("at-load").await.unwrap();
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);
}

/// A fork after cleanup has removed the manifest but before it has removed
/// any files gets the same refusal as a fork after the retry.
#[tokio::test]
#[serial]
async fn branch_start_refuses_a_released_commit_before_its_files_are_deleted() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    for name in ["Eve", "Frank"] {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", 40)]),
        )
        .await
        .unwrap();
    }
    let commits = db.list_commits(Some("main")).await.unwrap();
    let eve = commits[1].graph_commit_id.clone();
    let frank = commits[0].graph_commit_id.clone();
    let at_eve = ReadTarget::snapshot(SnapshotId::new(eve.clone()));
    let eve_person = db
        .snapshot_of(at_eve.clone())
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .version_metadata
        .staged_version()
        .expect("Eve's insert pins a detached Person version");
    let person_uri = node_table_uri(&db, "Person").await;

    let interrupted = {
        let _fp = catalog::CLEANUP_SWEEP_PRE_FILE_DELETE.fire_always();
        db.cleanup_as(keep_one(), None).await.unwrap()
    };
    assert!(interrupted.iter().any(|row| {
        row.type_key == "node:Person"
            && row
                .error
                .as_deref()
                .is_some_and(|error| error.contains("cleanup.sweep_pre_file_delete"))
    }));
    assert!(
        !detached_versions(&person_uri).await.contains(&eve_person),
        "the interrupted sweep removed Eve's Person manifest"
    );
    let main_version = version_main(&db).await.unwrap();
    let assert_not_retained = |refused: OmniError| {
        assert_eq!(
            refused.completion_evidence(),
            Some(CompletionEvidence::BeforeEffect),
            "{refused}"
        );
        assert!(
            matches!(
                refused.into_completion_evidence().0,
                OmniError::SnapshotReleased { graph_commit_id } if graph_commit_id == eve
            ),
            "the refusal names the released commit"
        );
    };
    assert_not_retained(
        db.branch_create_from(at_eve.clone(), "at-eve")
            .await
            .expect_err("the release already forbids the fork"),
    );
    assert_eq!(db.branch_list().await.unwrap(), vec!["main".to_string()]);
    assert_eq!(version_main(&db).await.unwrap(), main_version);

    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    let person = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(person.error.is_none(), "the retry converges: {person:?}");
    assert!(
        !detached_versions(&person_uri).await.contains(&eve_person),
        "the released manifest stays gone on retry"
    );
    assert_not_retained(
        db.branch_create_from(at_eve, "at-eve")
            .await
            .expect_err("a reclaimed version starts no branch"),
    );
    assert_eq!(db.branch_list().await.unwrap(), vec!["main".to_string()]);

    let created = db
        .branch_create_from(
            ReadTarget::snapshot(SnapshotId::new(frank.clone())),
            "at-frank",
        )
        .await
        .expect("the retained head starts a branch");
    assert_eq!(created.from_commit_id, frank);
    assert_eq!(
        helpers::count_rows_branch(&db, "at-frank", "node:Person").await,
        helpers::count_rows_branch(&db, "main", "node:Person").await,
    );
}

/// Branch delete leaves the deleted branch's detached staging for `cleanup`:
/// a failed collection keeps it and the retry reclaims it.
#[tokio::test]
#[serial]
async fn branch_delete_cleanup_failure_converges_on_retry() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let main = helpers::init_and_load(&dir).await;

    main.branch_create("feature").await.unwrap();
    let person_uri = node_table_uri(&main, "Person").await;
    let before = detached_versions(&person_uri).await;
    let feature = helpers::session(Omnigraph::open(&uri).await.unwrap());
    helpers::mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();
    drop(feature);

    let former_staging = staged_since(&person_uri, &before).await;
    assert!(
        helpers::snapshot_branch(&main, "feature")
            .await
            .unwrap()
            .dataset("node:Person")
            .unwrap()
            .native_dataset_branch
            .is_none(),
        "the branch write keeps main's registration: it never forks"
    );
    main.branch_delete("feature").await.unwrap();
    assert_eq!(main.branch_list().await.unwrap(), vec!["main".to_string()]);
    assert!(
        detached_versions(&person_uri)
            .await
            .contains(&former_staging),
        "delete leaves the branch's staging for cleanup"
    );
    {
        let _fp = catalog::CLEANUP_TABLE_GC.fire_always();
        main.cleanup_as(keep_one(), None).await.unwrap();
    }
    assert!(
        detached_versions(&person_uri)
            .await
            .contains(&former_staging),
        "failed cleanup preserves the deleted branch's staging"
    );
    main.cleanup_as(keep_one(), None).await.unwrap();
    assert!(
        !detached_versions(&person_uri)
            .await
            .contains(&former_staging),
        "cleanup retry reclaims the deleted branch's staging"
    );

    main.branch_create("feature").await.unwrap();
    let feature2 = helpers::session(Omnigraph::open(&uri).await.unwrap());
    helpers::mutate_branch(
        &feature2,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Frank")], &[("$age", 41)]),
    )
    .await
    .unwrap();
}

/// A recreated branch writes while the deleted incarnation's staging awaits
/// `cleanup`; the collector then reclaims the old staging and keeps the pin.
#[tokio::test]
#[serial]
async fn recreate_over_a_deleted_branch_writes_without_cleanup() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let main = helpers::init_and_load(&dir).await;

    main.branch_create("feature").await.unwrap();
    let person_uri = node_table_uri(&main, "Person").await;
    let before = detached_versions(&person_uri).await;
    let feature = helpers::session(Omnigraph::open(&uri).await.unwrap());
    helpers::mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();
    drop(feature);

    let first_staging = staged_since(&person_uri, &before).await;
    main.branch_delete("feature").await.unwrap();
    assert!(
        detached_versions(&person_uri)
            .await
            .contains(&first_staging)
    );
    main.branch_create("feature").await.unwrap();
    let before_second = detached_versions(&person_uri).await;
    let feature2 = helpers::session(Omnigraph::open(&uri).await.unwrap());
    helpers::mutate_branch(
        &feature2,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Frank")], &[("$age", 41)]),
    )
    .await
    .expect("a new branch writes while the former staging awaits cleanup");
    assert_eq!(
        helpers::count_rows_branch(&feature2, "feature", "node:Person").await,
        helpers::count_rows(&main, "node:Person").await + 1,
    );
    let second_staging = staged_since(&person_uri, &before_second).await;
    assert_ne!(first_staging, second_staging);
    assert_eq!(
        pinned_version(&feature2, "feature", "node:Person").await,
        second_staging,
        "the recreated branch pins its own staging"
    );
    assert!(
        helpers::snapshot_branch(&feature2, "feature")
            .await
            .unwrap()
            .dataset("node:Person")
            .unwrap()
            .native_dataset_branch
            .is_none(),
        "the recreated branch keeps main's registration: it never forks"
    );
    let remaining = detached_versions(&person_uri).await;
    assert!(
        remaining.contains(&first_staging),
        "writes do not collect the former staging"
    );
    assert!(remaining.contains(&second_staging));
    main.cleanup_as(keep_one(), None).await.unwrap();
    let remaining = detached_versions(&person_uri).await;
    assert!(!remaining.contains(&first_staging));
    assert!(
        remaining.contains(&second_staging),
        "cleanup preserves the live pin"
    );
    drop(feature2);
    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&reopened, "feature", "node:Person").await,
        5
    );
}

/// Branch delete acknowledges without collecting: the deleted branch's
/// staging survives delete and reopen, and only `cleanup` reclaims it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn branch_delete_acknowledges_with_staging_awaiting_cleanup() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let main = helpers::init_and_load(&dir).await;

    main.branch_create("feature").await.unwrap();
    let person_uri = node_table_uri(&main, "Person").await;
    let before = detached_versions(&person_uri).await;
    let feature = helpers::session(Omnigraph::open(&uri).await.unwrap());
    helpers::mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();
    drop(feature);

    let former_staging = staged_since(&person_uri, &before).await;
    {
        let _fp = catalog::CLEANUP_PRE_GATES.panic_at();
        main.branch_delete("feature").await.unwrap();
        assert_eq!(main.branch_list().await.unwrap(), vec!["main".to_string()]);
    }
    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        reopened.branch_list().await.unwrap(),
        vec!["main".to_string()]
    );
    assert!(
        detached_versions(&person_uri)
            .await
            .contains(&former_staging),
        "delete and reopen defer collection of the branch's staging"
    );
    main.cleanup_as(keep_one(), None).await.unwrap();
    assert!(
        !detached_versions(&person_uri)
            .await
            .contains(&former_staging)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[serial]
async fn branch_recreate_completes_while_old_staging_awaits_cleanup() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let main = helpers::init_and_load(&dir).await;

    main.branch_create("feature").await.unwrap();
    let person_uri = node_table_uri(&main, "Person").await;
    let before = detached_versions(&person_uri).await;
    let feature = helpers::session(Omnigraph::open(&uri).await.unwrap());
    helpers::mutate_branch(
        &feature,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap();
    drop(feature);

    let first_staging = staged_since(&person_uri, &before).await;
    let racer = helpers::session(Omnigraph::open(&uri).await.unwrap());
    main.branch_delete("feature").await.unwrap();
    let racer = {
        let _fp = catalog::CLEANUP_PRE_GATES.panic_at();
        let create =
            tokio::spawn(async move { racer.branch_create("feature").await.map(|()| racer) });
        tokio::time::timeout(std::time::Duration::from_secs(30), create)
            .await
            .expect("recreate must complete without waiting for cleanup")
            .expect("recreate task must not panic")
            .unwrap()
    };
    assert!(
        detached_versions(&person_uri)
            .await
            .contains(&first_staging)
    );
    let before_second = detached_versions(&person_uri).await;
    helpers::mutate_branch(
        &racer,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Frank")], &[("$age", 41)]),
    )
    .await
    .unwrap();
    let second_staging = staged_since(&person_uri, &before_second).await;
    assert_ne!(first_staging, second_staging);
    assert_eq!(
        pinned_version(&racer, "feature", "node:Person").await,
        second_staging
    );
    let remaining = detached_versions(&person_uri).await;
    assert!(remaining.contains(&first_staging));
    assert!(remaining.contains(&second_staging));
    main.cleanup_as(keep_one(), None).await.unwrap();
    let remaining = detached_versions(&person_uri).await;
    assert!(!remaining.contains(&first_staging));
    assert!(remaining.contains(&second_staging));
    assert_eq!(
        helpers::count_rows_branch(&racer, "feature", "node:Person").await,
        5
    );
}

/// Writes and cleanup leave a native table ref alone even when it exactly
/// matches the graph branch's physical name.
#[tokio::test]
#[serial]
async fn branch_write_and_cleanup_preserve_the_native_table_ref() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();

    let person_uri = node_table_uri(&db, "Person").await;
    let feature_native = helpers::graph_native_ref(&uri, "feature").await;
    {
        let mut ds = lance::Dataset::open(&person_uri).await.unwrap();
        let base = ds.version().version;
        ds.create_branch(&feature_native, base, None).await.unwrap();
    }

    let orphan_identifier = lance::Dataset::open(&person_uri)
        .await
        .unwrap()
        .checkout_branch(&feature_native)
        .await
        .unwrap()
        .branch_identifier()
        .await
        .unwrap();
    let row = r#"{"type":"Person","data":{"name":"Grace","age":37}}"#;
    {
        let _fp = catalog::CLEANUP_PRE_GATES.panic_at();
        db.load_as("feature", None, row, LoadMode::Replace, None)
            .await
            .expect("the write is independent of cleanup");
    }
    assert!(helpers::recovery::sidecar_operation_ids(dir.path()).is_empty());
    let published = helpers::snapshot_branch(&db, "feature").await.unwrap();
    assert!(
        published
            .dataset("node:Person")
            .unwrap()
            .native_dataset_branch
            .is_none(),
        "the branch write keeps main's registration: it never forks"
    );
    assert!(is_detached_version(
        pinned_version(&db, "feature", "node:Person").await
    ));
    let root_dataset = lance::Dataset::open(&person_uri).await.unwrap();
    assert_eq!(
        root_dataset
            .checkout_branch(&feature_native)
            .await
            .unwrap()
            .branch_identifier()
            .await
            .unwrap(),
        orphan_identifier
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "feature", "node:Person").await,
        5
    );
    db.cleanup_as(
        omnigraph::db::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();
    let branches = lance::Dataset::open(&person_uri)
        .await
        .unwrap()
        .list_branches()
        .await
        .unwrap();
    assert!(
        branches[&feature_native].identifier == orphan_identifier,
        "cleanup must preserve the native ref identity"
    );
    drop(db);
    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&reopened, "feature", "node:Person").await,
        5
    );
}

// One table's transient failure must not abort the sweep or interfere
// with reclamation of an independently retired graph branch.
#[tokio::test]
#[serial]
async fn cleanup_isolates_single_table_failure() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;

    db.branch_create("retired").await.unwrap();
    db.branch_delete("retired").await.unwrap();

    // One table's version GC fails once; the sweep must isolate it.
    let _fp = catalog::CLEANUP_TABLE_GC.fire_once_at(1);
    let stats = db
        .cleanup_as(
            omnigraph::db::CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            },
            None,
        )
        .await
        .expect("a single table's GC failure must not abort cleanup");

    let errored = stats.iter().filter(|s| s.error.is_some()).count();
    assert_eq!(
        errored, 1,
        "exactly one table's GC failure should be surfaced in stats, got {errored}"
    );
    assert!(
        stats.len() >= 4,
        "every node+edge table should still appear in the stats"
    );

    assert!(
        stats.iter().any(|row| row.type_key == "__manifest"
            && row.manifest_trees_removed == 1
            && row.ref_files_unlinked == 1),
        "independent retired graph branch should still be reclaimed: {stats:?}"
    );
}

/// A fork collision is classified by the manifest authority, not by Lance
/// branch versions: the first write that loses the fork race sees a changed
/// read set and reprepares against the live fork instead of cleaning it up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn fork_collision_with_live_concurrent_fork_reprepares() {
    let _scenario = FailScenario::setup();

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let main = helpers::init_and_load(&dir).await;
    main.branch_create("feature").await.unwrap();

    let rv = helpers::failpoint::Rendezvous::park_first(&catalog::FORK_BEFORE_CLASSIFY);
    let probes = QueryIoProbes::default();

    let uri_a = uri.clone();
    let writer_probes = probes.clone();
    let writer_a = tokio::spawn(async move {
        let a = helpers::session(Omnigraph::open(&uri_a).await.unwrap());
        with_query_io_probes(
            writer_probes,
            helpers::mutate_branch(
                &a,
                "feature",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
            ),
        )
        .await
    });

    rv.wait_until_reached().await;

    let external_uri = uri.clone();
    let external = tokio::task::spawn_blocking(move || {
        run_rfc023_external_writer_action(
            external_uri,
            LoadMode::Append,
            r#"{"type":"Person","data":{"name":"Frank","age":41}}"#.to_string(),
            "load_feature",
        )
    })
    .await;

    rv.release();
    let writer_result = writer_a.await;
    external.unwrap().expect("B must publish while A is parked");
    assert!(!rv.timed_out(), "A must stay parked until B publishes");
    writer_result
        .unwrap()
        .expect("A's retryable insert must reprepare after B wins the fork");
    assert_eq!(
        probes.mutation_reprepares.load(Ordering::Relaxed),
        1,
        "A must discard its stale attempt after the foreign writer publishes"
    );

    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&db, "feature", "node:Person").await,
        6,
        "feature must preserve four inherited rows plus both concurrent inserts"
    );
    assert_eq!(
        helpers::count_rows(&db, "node:Person").await,
        4,
        "feature fork retries must not change main"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn graph_publish_failpoint_triggers_before_commit_append() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), helpers::TEST_SCHEMA)
            .await
            .unwrap(),
    );
    let _failpoint = catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND.fire_always();

    let err = mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("injected failpoint triggered: graph_publish.before_commit_append")
    );
}

/// RFC-023's key fence is allowed to return an ordinary conflict or reprepare
/// only after exact recovery classification proves that this attempt moved no
/// table HEAD and retires its Armed sidecar.
///
/// The independent writer wins after A's final authority check but before A
/// writes its sidecar. For strict Append, A must return typed `KeyConflict`
/// without retrying. For Merge/upsert, the same effect-free substrate conflict
/// becomes `ReadSetChanged` internally and the public load contract must replay
/// the whole operation against the winner. Both outcomes leave no recovery
/// intent; a generic `RecoveryRequired` would be unnecessarily sticky, while a
/// same-transaction rebase would weaken the prepared plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn rfc023_effect_free_conflict_is_typed_or_fully_reprepared() {
    let _scenario = FailScenario::setup();

    for (case, mode, expected_attempts, expected_score) in [
        ("strict", LoadMode::Append, 1_u64, 1_i32),
        ("replace", LoadMode::Replace, 2_u64, 2_i32),
        ("upsert", LoadMode::Upsert, 2_u64, 2_i32),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let db = Arc::new(helpers::session(
            Omnigraph::init(
                &uri,
                "node Person { name: String @key\n score: I32\n sibling: I32?\n }",
            )
            .await
            .unwrap(),
        ));
        let probes = MergeWriteProbes::default();

        let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::FORK_BEFORE_CLASSIFY);
        let writer_db = Arc::clone(&db);
        let writer_probes = probes.clone();
        let writer = tokio::spawn(async move {
            with_merge_write_probes(
                writer_probes,
                writer_db.load(
                    "main",
                    r#"{"type":"Person","data":{"name":"racer","score":2}}"#,
                    mode,
                ),
            )
            .await
        });

        rendezvous.wait_until_reached().await;
        let external_uri = uri.clone();
        let external = tokio::task::spawn_blocking(move || {
            run_rfc023_external_writer(
                external_uri,
                mode,
                r#"{"type":"Person","data":{"name":"racer","score":1,"sibling":17}}"#.to_string(),
            )
        })
        .await
        .unwrap();
        // Always release A before asserting the subprocess result so a useful
        // child failure cannot strand the parked writer until its timeout.
        rendezvous.release();
        external.unwrap_or_else(|error| panic!("{case}: {error}"));

        let outcome = writer.await.unwrap();
        if mode == LoadMode::Append {
            let err = outcome.expect_err("strict insert must reject the foreign key winner");
            assert!(
                matches!(
                    err,
                    OmniError::KeyConflict {
                        ref type_key,
                        entity_id: Some(ref entity_id),
                    } if type_key == "node:Person" && entity_id == "racer"
                ),
                "strict conflict must remain typed and report the freshly visible exact key: {err:?}"
            );
            // The strict error exits before the normal outer refresh. Refresh
            // explicitly so the result assertion uses the foreign writer's
            // manifest-published snapshot, not this handle's old warm view.
            db.refresh().await.unwrap();
        } else {
            outcome.expect("upsert must fully reprepare and publish after the winner");
        }

        if mode == LoadMode::Append {
            assert_eq!(probes.stage_merge_insert_calls(), 0);
            assert_eq!(
                probes.stage_fenced_insert_calls(),
                expected_attempts,
                "{case}: strict must stage exactly one join-free fenced attempt"
            );
        } else {
            assert_eq!(
                probes.stage_merge_insert_calls(),
                expected_attempts,
                "{case}: upsert must stage a fresh second attempt"
            );
            assert_eq!(probes.stage_fenced_insert_calls(), 0);
        }
        assert!(
            helpers::recovery::sidecar_operation_ids(dir.path()).is_empty(),
            "{case}: an exact effect-free conflict must retire its Armed sidecar"
        );
        assert_eq!(count_rows(&db, "node:Person").await, 1);
        if mode == LoadMode::Upsert {
            // The first attempt saw a miss. The retry must read the winner
            // rather than reuse the nulls of that earlier new-row image.
            assert_eq!(
                collect_i32_column(&read_table(&db, "node:Person").await, "sibling"),
                vec![17]
            );
        }
        assert_eq!(
            collect_i32_column(&read_table(&db, "node:Person").await, "score"),
            vec![expected_score],
            "{case}: final data must identify whether the foreign winner or A's fresh replay won"
        );

        drop(rendezvous);
    }
}

/// Lance's retryable conflict class is wider than an exact-key collision. A
/// disjoint raw Append committed after strict staging still makes the prepared
/// filtered transaction stale, but fresh manifest authority proves that none
/// of the strict source ids exists. The public load must therefore reprepare;
/// it must never fabricate `KeyConflict` from the substrate error alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn rfc023_disjoint_retryable_strict_conflict_reprepares_without_key_conflict() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(helpers::session(
        Omnigraph::init(&uri, RFC023_KEY_SCHEMA).await.unwrap(),
    ));
    // Open the publisher before manufacturing physical drift. A normal open
    // after the raw append would correctly refuse the uncovered HEAD.
    let publisher = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let person_uri = node_table_uri(&db, "Person").await;
    let probes = MergeWriteProbes::default();

    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::FORK_BEFORE_CLASSIFY);
    let writer_db = Arc::clone(&db);
    let writer_probes = probes.clone();
    let writer = tokio::spawn(async move {
        with_merge_write_probes(
            writer_probes,
            writer_db.load(
                "main",
                r#"{"type":"Person","data":{"name":"strict-a","score":2}}"#,
                LoadMode::Append,
            ),
        )
        .await
    });

    rendezvous.wait_until_reached().await;
    let mut raw_person = Dataset::open(&person_uri).await.unwrap();
    let schema = Arc::new(Schema::from(raw_person.schema()));
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["__id", "name", "score"],
        "raw disjoint-conflict injector is schema-specific"
    );
    let foreign = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["foreign-disjoint"])),
            Arc::new(StringArray::from(vec!["foreign-disjoint"])),
            Arc::new(Int32Array::from(vec![1])),
        ],
    )
    .unwrap();
    helpers::lance_append_inline(&mut raw_person, foreign).await;
    publisher
        .failpoint_publish_table_head_without_index_rebuild_for_test("main", "node:Person", None)
        .await
        .unwrap();
    rendezvous.release();

    let outcome = writer.await.unwrap();
    outcome.expect(
        "a disjoint retryable substrate conflict must reprepare instead of becoming KeyConflict",
    );
    assert_eq!(
        probes.stage_fenced_insert_calls(),
        2,
        "the stale strict attempt must be abandoned and staged again from fresh authority"
    );
    assert_eq!(probes.stage_merge_insert_calls(), 0);
    assert!(helpers::recovery::sidecar_operation_ids(dir.path()).is_empty());

    let observer = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let mut names = collect_column_strings(&read_table(&observer, "node:Person").await, "name");
    names.sort();
    assert_eq!(names, ["foreign-disjoint", "strict-a"]);
}

/// RFC-022 coarse OCC must protect the *validated plan*, not only the table
/// version handed to Lance. Writer A validates that an email is free and parks
/// after staging but before the branch effect gate. Writer B then commits the
/// same `@unique` email under a different key. Releasing A must discard the
/// stale attempt and rerun validation against B's commit; merely refreshing
/// A's expected table version would publish an invalid duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn mutation_revalidates_unique_after_pre_effect_authority_change() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = std::sync::Arc::new(helpers::session(
        Omnigraph::init(uri, OCC_UNIQUE_SCHEMA).await.unwrap(),
    ));

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer_a_db = std::sync::Arc::clone(&db);
    let writer_a = tokio::spawn(async move {
        writer_a_db
            .mutate(
                "main",
                OCC_UNIQUE_MUTATIONS,
                "insert_user",
                &params(&[("$name", "stale-plan"), ("$email", "winner@example.com")]),
            )
            .await
    });

    rendezvous.wait_until_reached().await;
    db.mutate(
        "main",
        OCC_UNIQUE_MUTATIONS,
        "insert_user",
        &params(&[("$name", "winner"), ("$email", "winner@example.com")]),
    )
    .await
    .expect("the second writer commits while the first attempt is parked pre-effect");
    let winner_manifest_pin = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:User")
        .unwrap()
        .published_dataset_version;
    let user_uri = node_table_uri(&db, "User").await;
    let winner_lance_head = lance::Dataset::open(&user_uri)
        .await
        .unwrap()
        .latest_version_id()
        .await
        .unwrap();
    rendezvous.release();

    let err = writer_a
        .await
        .unwrap()
        .expect_err("the stale attempt must be replanned and fail @unique validation");
    assert!(
        err.to_string().contains("@unique violation on User.email"),
        "expected fresh @unique validation, got: {err}"
    );

    let final_manifest_pin = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:User")
        .unwrap()
        .published_dataset_version;
    let final_lance_head = lance::Dataset::open(&user_uri)
        .await
        .unwrap()
        .latest_version_id()
        .await
        .unwrap();
    assert_eq!(
        (final_manifest_pin, final_lance_head),
        (winner_manifest_pin, winner_lance_head),
        "the rejected stale attempt must not move either manifest pin or Lance HEAD"
    );

    assert_eq!(count_rows(&db, "node:User").await, 1);
    let users = read_table(&db, "node:User").await;
    assert_eq!(collect_column_strings(&users, "name"), vec!["winner"]);
}

const ISSUE_1331_COMPANY_INSERT: &str = r#"
query insert_company($name: String) {
    insert Company { name: $name }
}
"#;

/// Give `node:Company` three fragments, so the next `optimize` compacts it and
/// no other graph table (each holds the one fragment its load wrote).
async fn issue_1331_fragment_company(db: &Session, prefix: &str) {
    for n in 0..2 {
        mutate_main(
            db,
            ISSUE_1331_COMPANY_INSERT,
            "insert_company",
            &params(&[("$name", &format!("{prefix}-{n}"))]),
        )
        .await
        .unwrap();
    }
}

const LINK_RACE_SCHEMA: &str = r#"
node Person { slug: String @key  team: String? }
node Service { slug: String @key }
edge OwnedBy: Service -> Person @card(1..1) { @key(@src, @dst) }
edge DependsOn: Service -> Service { reason: String }
"#;

const LINK_RACE_SEED: &str = r#"{"type":"Person","data":{"slug":"ann","team":"a"}}
{"type":"Person","data":{"slug":"bob","team":"b"}}
{"type":"Person","data":{"slug":"cy","team":"b"}}
{"type":"Service","data":{"slug":"billing"}}
{"type":"Service","data":{"slug":"ledger"}}
{"edge":"OwnedBy","from":"billing","to":"ann","data":{}}
{"edge":"OwnedBy","from":"ledger","to":"ann","data":{}}"#;

async fn seed_link_race_graph(dir: &tempfile::TempDir) -> Arc<Session> {
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, LINK_RACE_SCHEMA).await.unwrap());
    // Two loads give each table two fragments for `optimize` to compact.
    db.load("main", LINK_RACE_SEED, LoadMode::Append)
        .await
        .unwrap();
    for (slug, owner) in [("s1", "ann"), ("s2", "ann"), ("s3", "ann")] {
        let more = format!(
            "{{\"type\":\"Service\",\"data\":{{\"slug\":\"{slug}\"}}}}\n{{\"edge\":\"OwnedBy\",\"from\":\"{slug}\",\"to\":\"{owner}\",\"data\":{{}}}}"
        );
        db.load("main", &more, LoadMode::Append).await.unwrap();
    }
    Arc::new(db)
}

async fn edge_pairs(db: &Session, edge: &str) -> Vec<(String, String)> {
    let batches = read_table(db, &format!("edge:{edge}")).await;
    let column = |name| collect_column_strings(&batches, name);
    let mut pairs: Vec<_> = column("__src").into_iter().zip(column("__dst")).collect();
    pairs.sort();
    pairs
}

/// Two writers ensure one unkeyed edge. The one that staged its own edge
/// before the other published looks again on the new head and finds it.
// contract: write:10
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn racing_links_of_one_unkeyed_pair_leave_one_edge() {
    use helpers::statements::{link, run, set, text};
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = seed_link_race_graph(&dir).await;
    let ensure = |reason: &str| {
        vec![link(
            "DependsOn",
            "billing",
            "ledger",
            vec![set("reason", text(reason))],
        )]
    };

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let parked = {
        let db = Arc::clone(&db);
        let statements = ensure("parked");
        tokio::spawn(async move { run(&db, statements).await })
    };
    rendezvous.wait_until_reached().await;
    let winner = run(&db, ensure("winner")).await.unwrap();
    assert!(winner.commit.is_some());
    rendezvous.release();
    let parked = parked.await.unwrap().unwrap();
    assert!(!rendezvous.timed_out());
    assert_eq!(
        (parked.commit.is_some(), parked.result.affected_edges),
        (false, 0),
        "the loser finds the winner's edge and changes nothing"
    );
    assert_eq!(
        collect_column_strings(&read_table(&db, "edge:DependsOn").await, "reason"),
        ["winner"]
    );
}

/// A statement's row count holds for the view the mutation publishes on: a
/// second match that lands after the first attempt counted one refuses it.
// contract: write:9
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_match_that_lands_during_the_write_is_counted() {
    use helpers::statements::{details, expecting, gq, run};
    use omnigraph::error::ManifestConflictDetails;
    use omnigraph_compiler::query::ast::RowCount;
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = seed_link_race_graph(&dir).await;

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let parked = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            let statement = gq("update Person set { team: \"c\" } where team = \"a\"").remove(0);
            run(&db, vec![expecting(statement, RowCount::One)]).await
        })
    };
    rendezvous.wait_until_reached().await;
    run(&db, gq("insert Person { slug: \"dee\", team: \"a\" }"))
        .await
        .unwrap();
    let head = version_main(&db).await.unwrap();
    rendezvous.release();
    let error = parked.await.unwrap().unwrap_err();
    assert!(!rendezvous.timed_out());
    assert!(matches!(
        details(&error),
        ManifestConflictDetails::RowExpectationFailed { selected: 2, .. }
    ));
    assert_eq!(version_main(&db).await.unwrap(), head);
}

/// A keyed relink commits the removal of the old identity and then the new
/// one, both under the writer's gates. A failure between the two leaves the
/// graph as it was, on the writer's handle and on a fresh one, and the next
/// relink applies.
// contract: E2, write:11
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_failure_between_a_keyed_relinks_two_commits_changes_nothing() {
    use helpers::statements::{relink, run};
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = seed_link_race_graph(&dir).await;
    let before = (
        version_main(&db).await.unwrap(),
        edge_pairs(&db, "OwnedBy").await,
    );
    for seam in [
        &catalog::MUTATION_POST_REMOVAL_PRE_REPLACEMENT,
        &catalog::MUTATION_POST_TABLE_COMMIT,
        &catalog::MUTATION_POST_FINALIZE_PRE_PUBLISHER,
    ] {
        let _failure = seam.fail_once_at(1);
        let error = run(&db, vec![relink("OwnedBy", "billing", None, "bob")])
            .await
            .unwrap_err();
        assert!(error.to_string().contains(seam.name()), "{error:?}");
        let fresh = helpers::session(Omnigraph::open(uri).await.unwrap());
        for db in [&*db, &fresh] {
            assert_eq!(
                before,
                (
                    version_main(db).await.unwrap(),
                    edge_pairs(db, "OwnedBy").await
                )
            );
        }
    }
    run(&db, vec![relink("OwnedBy", "billing", None, "bob")])
        .await
        .unwrap();
    let mut expected = before.1;
    expected[0].1 = "bob".to_string();
    assert_eq!(edge_pairs(&db, "OwnedBy").await, expected);
}

/// A keyed relink's removal deletes from a fragment that an optimize replaced,
/// so Lance refuses to carry it over the compaction: the write prepares again.
// contract: write:11
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_keyed_relink_overtaken_by_optimize_prepares_again() {
    use helpers::statements::{relink, run};
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = seed_link_race_graph(&dir).await;
    let probes = QueryIoProbes::default();
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let parked = {
        let db = Arc::clone(&db);
        let probes = probes.clone();
        tokio::spawn(async move {
            with_query_io_probes(
                probes,
                run(&db, vec![relink("OwnedBy", "billing", None, "bob")]),
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    let compacted = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets
        .into_iter()
        .any(|table| table.type_key == "edge:OwnedBy" && table.committed());
    assert!(compacted, "optimize must move the edge table's pin");
    rendezvous.release();
    parked.await.unwrap().unwrap();
    assert!(!rendezvous.timed_out());
    assert_eq!(probes.mutation_reprepares.load(Ordering::Relaxed), 1);
    let pairs = edge_pairs(&db, "OwnedBy").await;
    assert_eq!(pairs.len(), 5);
    assert_eq!(pairs[0], ("billing".to_string(), "bob".to_string()));
}

/// Nothing of a keyed relink is committed before its gates, so a head moved by
/// maintenance of another table, and the `cleanup` that follows, leave it
/// nothing to prepare again: it is carried over that publication and commits on
/// files that remain.
// contract: write:11, reclaim:1
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_keyed_relink_beside_maintenance_of_another_table_is_carried_not_prepared_again() {
    use helpers::statements::{relink, run};
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = seed_link_race_graph(&dir).await;
    // With its indexes current, `optimize` moves a table by one commit, whose
    // chain a `cleanup` leaves readable, so the write could be carried.
    db.ensure_indices_as(None).await.unwrap();
    let probes = QueryIoProbes::default();
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let parked = {
        let db = Arc::clone(&db);
        let probes = probes.clone();
        tokio::spawn(async move {
            with_query_io_probes(
                probes,
                run(&db, vec![relink("OwnedBy", "billing", None, "bob")]),
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    let edges = pinned_version(&db, "main", "edge:OwnedBy").await;
    let request = omnigraph::db::OptimizeRequest::default().with_datasets(["node:Service"]);
    let tables = db.optimize_as(None, request).await.unwrap().datasets;
    assert!(tables.iter().any(|table| table.committed()));
    assert_eq!(pinned_version(&db, "main", "edge:OwnedBy").await, edges);
    db.cleanup_as(keep_one(), None).await.unwrap();
    rendezvous.release();
    parked.await.unwrap().unwrap();
    assert!(!rendezvous.timed_out());
    let fresh = helpers::session(Omnigraph::open(uri).await.unwrap());
    let pairs = edge_pairs(&fresh, "OwnedBy").await;
    assert_eq!(pairs.len(), 5);
    assert_eq!(pairs[0], ("billing".to_string(), "bob".to_string()));
    assert_eq!(probes.mutation_reprepares.load(Ordering::Relaxed), 0);
    assert_eq!(
        probes
            .writes_carried_over_row_preserving
            .load(Ordering::Relaxed),
        1
    );
}

/// A keyed relink's removal stages its deletion file before the gates and
/// commits it under them, so the file a `cleanup` collected meanwhile as an
/// orphan is refused with the rest of the added objects, and nothing publishes.
// contract: write:11, reclaim:1
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_keyed_relink_whose_deletion_file_cleanup_collected_is_refused() {
    use helpers::statements::{relink, run};
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = seed_link_race_graph(&dir).await;
    let edge_path = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("edge:OwnedBy")
        .unwrap()
        .dataset_path
        .clone();
    let deletions = std::path::Path::new(uri)
        .join(edge_path.trim_start_matches('/'))
        .join("_deletions");
    let files = || {
        std::fs::read_dir(&deletions)
            .map(|entries| {
                entries
                    .map(|entry| entry.unwrap().path())
                    .collect::<std::collections::BTreeSet<_>>()
            })
            .unwrap_or_default()
    };
    let before_files = files();
    let before = (
        branch_head_commit_id(dir.path(), "main").await.unwrap(),
        edge_pairs(&db, "OwnedBy").await,
    );

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let parked = {
        let db = Arc::clone(&db);
        tokio::spawn(async move { run(&db, vec![relink("OwnedBy", "billing", None, "bob")]).await })
    };
    rendezvous.wait_until_reached().await;
    let staged: Vec<_> = (&files() - &before_files).into_iter().collect();
    assert_eq!(staged.len(), 1, "the parked write staged its deletion file");
    let eight_days_ago =
        std::time::SystemTime::now() - std::time::Duration::from_secs(8 * 24 * 3600);
    std::fs::File::options()
        .write(true)
        .open(&staged[0])
        .unwrap()
        .set_modified(eight_days_ago)
        .unwrap();
    db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(
        !staged[0].exists(),
        "cleanup collects the unnamed, store-dated-old deletion file as an orphan"
    );

    rendezvous.release();
    let error = parked
        .await
        .unwrap()
        .expect_err("a write whose deletion file cleanup collected must refuse, not publish");
    assert!(!rendezvous.timed_out());
    assert!(
        format!("{error:?}").contains("StagedObjectExpired"),
        "the refusal is the typed staged-object conflict: {error:?}"
    );
    let fresh = helpers::session(Omnigraph::open(uri).await.unwrap());
    for db in [&*db, &fresh] {
        assert_eq!(
            before,
            (
                branch_head_commit_id(dir.path(), "main").await.unwrap(),
                edge_pairs(db, "OwnedBy").await
            )
        );
    }
}

/// Run `optimize` while a write is parked after staging, and prove it
/// published a compaction of `node:Company` only.
async fn issue_1331_optimize_company_only(db: &Session) {
    let before = helpers::snapshot_main(db).await.unwrap();
    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    let after = helpers::snapshot_main(db).await.unwrap();
    let company = stats
        .iter()
        .find(|s| s.type_key == "node:Company")
        .expect("optimize reports node:Company");
    assert!(
        company.committed() && company.fragments_removed > 1,
        "optimize must compact node:Company: {company:?}"
    );
    for key in ["node:Person", "edge:Knows", "edge:WorksAt"] {
        assert_eq!(
            before.dataset(key).map(|e| e.published_dataset_version),
            after.dataset(key).map(|e| e.published_dataset_version),
            "optimize must leave {key} untouched, so the parked write overlaps no compaction"
        );
    }
}

/// Issue #1331: an insert prepared before an `optimize` publication must not
/// prepare again. Optimize compacts only `node:Company`, a table the insert
/// neither stages nor validates against, and compaction changes no row; yet
/// the whole-branch authority token (`revalidate_write_txn`) sees a new graph
/// head and table pin and throws the staged attempt away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn insert_overlapping_an_optimize_publication_does_not_reprepare_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    issue_1331_fragment_company(&db, "acme").await;

    let probes = QueryIoProbes::default();
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer = {
        let db = Arc::clone(&db);
        let probes = probes.clone();
        tokio::spawn(async move {
            with_query_io_probes(
                probes,
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
                ),
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    issue_1331_optimize_company_only(&db).await;
    rendezvous.release();

    writer
        .await
        .unwrap()
        .expect("the insert commits after the optimize publication");
    assert!(
        !rendezvous.timed_out(),
        "the insert stayed parked through optimize"
    );
    assert_eq!(count_rows(&db, "node:Person").await, 5);
    assert_eq!(
        probes.mutation_reprepares.load(Ordering::Relaxed),
        0,
        "an optimize publication that compacted only another table made the insert prepare again"
    );
}

/// Issue #1331: an update prepared before an `optimize` publication that
/// compacted only another table must commit, not return `ReadSetChanged`
/// (HTTP 409) to the caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn update_overlapping_an_optimize_publication_on_another_table_succeeds_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    issue_1331_fragment_company(&db, "acme").await;

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            mutate_main(
                &db,
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Alice")], &[("$age", 31)]),
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    issue_1331_optimize_company_only(&db).await;
    rendezvous.release();

    let outcome = writer.await.unwrap();
    assert!(
        !rendezvous.timed_out(),
        "the update stayed parked through optimize"
    );
    if let Err(error) = &outcome {
        panic!(
            "an optimize publication that compacted only node:Company refused the update \
             (read_set_changed = {}): {error}",
            error.is_read_set_changed()
        );
    }
}

/// Give `node:Person` three fragments, so the next `optimize` compacts it
/// and no other graph table.
async fn issue_1331_fragment_person(db: &Session, prefix: &str) {
    for n in 0..2 {
        mutate_main(
            db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", &format!("{prefix}-{n}"))], &[("$age", 40)]),
        )
        .await
        .unwrap();
    }
}

/// Run `optimize` while a write is parked after staging, prove it compacted
/// `node:Person` and no other table, and return the Lance version it pinned.
async fn issue_1331_optimize_person_only(db: &Session) -> u64 {
    let before = helpers::snapshot_main(db).await.unwrap();
    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    let after = helpers::snapshot_main(db).await.unwrap();
    let person = stats
        .iter()
        .find(|s| s.type_key == "node:Person")
        .expect("optimize reports node:Person");
    assert!(
        person.committed() && person.fragments_removed > 1,
        "optimize must compact node:Person: {person:?}"
    );
    for key in ["node:Company", "edge:Knows", "edge:WorksAt"] {
        assert_eq!(
            before.dataset(key).map(|e| e.published_dataset_version),
            after.dataset(key).map(|e| e.published_dataset_version),
            "optimize must leave {key} untouched"
        );
    }
    helpers::pinned_version(db, "main", "node:Person").await
}

/// Park a write after staging, run `during` while it waits, release it, and
/// return its outcome with the re-preparations and carries it took.
async fn issue_1331_park_write<W, D>(
    db: &Arc<Session>,
    write: W,
    during: D,
) -> (omnigraph::error::Result<()>, u64, u64)
where
    W: std::future::Future<Output = omnigraph::error::Result<()>> + Send + 'static,
    D: std::future::Future<Output = ()>,
{
    let _ = db;
    let (outcome, probes) = park_write_while(write, during).await;
    (
        outcome,
        probes.mutation_reprepares.load(Ordering::Relaxed),
        probes
            .writes_carried_over_row_preserving
            .load(Ordering::Relaxed),
    )
}

/// Park `write` after its staging, before its gates, run `during`, then let
/// the write finish; returns its outcome and the probes it ran under.
async fn park_write_while<W, D>(
    write: W,
    during: D,
) -> (omnigraph::error::Result<()>, QueryIoProbes)
where
    W: std::future::Future<Output = omnigraph::error::Result<()>> + Send + 'static,
    D: std::future::Future<Output = ()>,
{
    let probes = QueryIoProbes::default();
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer = {
        let probes = probes.clone();
        tokio::spawn(async move { with_query_io_probes(probes, write).await })
    };
    rendezvous.wait_until_reached().await;
    during.await;
    rendezvous.release();
    let outcome = writer.await.unwrap();
    assert!(!rendezvous.timed_out(), "the write stayed parked");
    (outcome, probes)
}

/// Issue #1331: an insert into the very table an `optimize` publication
/// compacted while the insert was staged commits without preparing again,
/// and keeps the compaction: Lance's conflict resolver carries the staged
/// insert over the rewrite, so the insert's detached commit reads the
/// compacted version and the table's history stays one chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn insert_into_a_table_optimize_compacted_meanwhile_keeps_the_compaction_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    issue_1331_fragment_person(&db, "early").await;

    let compacted = std::sync::Arc::new(std::sync::Mutex::new(None));
    let write = {
        let db = Arc::clone(&db);
        async move {
            mutate_main(
                &db,
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
            )
            .await
            .map(|_| ())
        }
    };
    let during = {
        let db = Arc::clone(&db);
        let compacted = std::sync::Arc::clone(&compacted);
        async move {
            *compacted.lock().unwrap() = Some(issue_1331_optimize_person_only(&db).await);
        }
    };
    let (outcome, reprepares, carried) = issue_1331_park_write(&db, write, during).await;
    outcome.expect("the insert commits over the compaction");
    assert_eq!(reprepares, 0, "the insert prepared again");
    assert_eq!(
        carried, 1,
        "the insert was carried over the compaction once"
    );
    assert_eq!(count_rows(&db, "node:Person").await, 7);

    let compacted = compacted.lock().unwrap().expect("optimize ran");
    let compacted_fragments = pinned_fragments_at(&db, "node:Person", compacted).await;
    let pinned = helpers::open_pinned_dataset_for_test(&db, "main", "node:Person").await;
    let transaction = pinned.read_transaction().await.unwrap().unwrap();
    assert_eq!(
        transaction.read_version, compacted,
        "the insert's detached commit must read the compacted version"
    );
    assert_eq!(
        pinned.get_fragments().len(),
        compacted_fragments + 1,
        "the compacted fragments plus the insert's own: the compaction stays"
    );
    let names = collect_column_strings(&read_table(&db, "node:Person").await, "name");
    assert!(names.iter().any(|name| name == "Eve"));
}

/// An insert staged before an `optimize` publication cannot be carried once
/// `cleanup` has collected a link of the run's chain: the links before the
/// pinned tip are named by no `__manifest` version, so the collector deletes
/// their manifests and the chain can no longer be read down to the insert's
/// captured pin. The insert then treats
/// the table as changed and prepares again from the current pin, as it did
/// before a chain was read, instead of failing with the missing link's
/// storage error. A sweep interrupted before it deleted the manifests leaves
/// each link's manifest, which holds the link's transaction, so that chain
/// still reads and the insert is carried.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn insert_prepares_again_when_cleanup_collected_a_link_of_the_optimize_chain() {
    for (sweep, expected_reprepares, expected_carried) in [
        ("complete", 1, 0),
        ("interrupted before its manifests", 0, 1),
    ] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(init_and_load(&dir).await);
        issue_1331_fragment_person(&db, "early").await;
        // On a branch its process holds, the insert sees another handle's
        // publication under the gates and tries to carry over it. That handle
        // runs the maintenance, so the writer's own holds no cached copy of
        // the chain and reads it from storage.
        db.claim_branch_writer("main").await.unwrap();
        let other = Arc::new(helpers::session(
            Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap(),
        ));
        let captured = helpers::pinned_version(&db, "main", "node:Person").await;

        let write = {
            let db = Arc::clone(&db);
            async move {
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
                )
                .await
                .map(|_| ())
            }
        };
        let during = {
            let other = Arc::clone(&other);
            async move {
                issue_1331_optimize_person_only(&other).await;
                let tip =
                    helpers::open_pinned_dataset_for_test(&other, "main", "node:Person").await;
                let link = tip.read_transaction().await.unwrap().unwrap().read_version;
                assert_ne!(
                    link, captured,
                    "optimize must chain a link between the captured pin and its tip"
                );
                let person_uri = node_table_uri(&other, "Person").await;
                let swept = if sweep == "complete" {
                    other.cleanup_as(keep_one(), None).await.unwrap()
                } else {
                    let _fp = catalog::CLEANUP_SWEEP_PRE_MANIFEST_DELETE.fire_always();
                    other.cleanup_as(keep_one(), None).await.unwrap()
                };
                let person = swept
                    .iter()
                    .find(|stat| stat.type_key == "node:Person")
                    .expect("cleanup reports node:Person");
                let link_present = detached_versions(&person_uri).await.contains(&link);
                if sweep == "complete" {
                    assert!(
                        person.error.is_none() && !link_present,
                        "cleanup must collect the chain's unpinned link: {person:?}"
                    );
                } else {
                    assert!(
                        person.error.is_some() && link_present,
                        "the interrupted sweep must leave the link's manifest: {person:?}"
                    );
                }
            }
        };
        let (outcome, reprepares, carried) = issue_1331_park_write(&db, write, during).await;
        outcome.unwrap_or_else(|error| panic!("{sweep} sweep: the insert failed: {error}"));
        assert_eq!(reprepares, expected_reprepares, "{sweep} sweep");
        assert_eq!(carried, expected_carried, "{sweep} sweep");
        assert_eq!(count_rows(&db, "node:Person").await, 7, "{sweep} sweep");
        let names = collect_column_strings(&read_table(&db, "node:Person").await, "name");
        assert!(names.iter().any(|name| name == "Eve"), "{sweep} sweep");
    }
}

/// The fragment count of `table_key`'s Lance dataset at `version`.
async fn pinned_fragments_at(db: &Session, table_key: &str, version: u64) -> usize {
    helpers::open_pinned_dataset_for_test(db, "main", table_key)
        .await
        .checkout_version(version)
        .await
        .unwrap()
        .get_fragments()
        .len()
}

/// The ages of every `node:Person` row named `name`.
async fn person_ages(db: &Session, name: &str) -> Vec<i32> {
    person_ages_on(db, "main", name).await
}

async fn person_ages_on(db: &Session, branch: &str, name: &str) -> Vec<i32> {
    helpers::read_table_branch(db, branch, "node:Person")
        .await
        .iter()
        .flat_map(|batch| {
            let names = batch
                .column_by_name("name")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone();
            let ages = batch
                .column_by_name("age")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .clone();
            (0..batch.num_rows())
                .filter(|row| names.value(*row) == name)
                .map(|row| ages.value(row))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Issue #1331: an update of a row in a fragment the `optimize` compaction
/// left alone commits over the compaction: the seed load's fragment holds
/// Alice and the run merges only the two one-row insert fragments.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn update_beside_the_fragments_optimize_rewrote_commits_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    issue_1331_fragment_person(&db, "early").await;

    let write = {
        let db = Arc::clone(&db);
        async move {
            mutate_main(
                &db,
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "Alice")], &[("$age", 99)]),
            )
            .await
            .map(|_| ())
        }
    };
    let during = {
        let db = Arc::clone(&db);
        async move {
            issue_1331_optimize_person_only(&db).await;
        }
    };
    let (outcome, reprepares, carried) = issue_1331_park_write(&db, write, during).await;
    outcome.expect("the update touches no rewritten fragment");
    assert_eq!(reprepares, 0);
    assert_eq!(carried, 1, "the update was carried over the compaction");
    assert_eq!(person_ages(&db, "Alice").await, vec![99]);
    assert_eq!(count_rows(&db, "node:Person").await, 6);
}

/// Issue #1331: an update of a row whose fragment an `optimize` publication
/// rewrote meanwhile cannot be carried (Lance's conflict rules refuse an
/// `Update` over an overlapping `Rewrite`), but every publication in between
/// changed no row, so the rows the update read still hold: it prepares again,
/// once, under the writer gates, and commits instead of returning
/// `ReadSetChanged` to the caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn update_of_a_fragment_optimize_rewrote_meanwhile_prepares_again_under_the_gates_issue_1331()
{
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    issue_1331_fragment_person(&db, "early").await;

    let write = {
        let db = Arc::clone(&db);
        async move {
            mutate_main(
                &db,
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "early-0")], &[("$age", 99)]),
            )
            .await
            .map(|_| ())
        }
    };
    let during = {
        let db = Arc::clone(&db);
        async move {
            issue_1331_optimize_person_only(&db).await;
        }
    };
    let (outcome, reprepares, carried) = issue_1331_park_write(&db, write, during).await;
    outcome.expect("the update commits after preparing again over the rewrite");
    assert_eq!(
        reprepares, 1,
        "the refused carry sends the update back once"
    );
    assert_eq!(carried, 0, "a refused carry is not counted as a carry");
    assert_eq!(person_ages(&db, "early-0").await, vec![99]);
    assert_eq!(count_rows(&db, "node:Person").await, 6);
}

/// Issue #1331: an upsert of a row in a fragment the `optimize` publication
/// rewrote, a keyed upsert or a replacement load, cannot be
/// carried either; it prepares again once, under the writer gates, and
/// commits the new value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn upsert_of_a_row_optimize_rewrote_meanwhile_prepares_again_once_issue_1331() {
    for kind in ["keyed upsert", "load replace"] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(init_and_load(&dir).await);
        issue_1331_fragment_person(&db, "early").await;

        let write = {
            let db = Arc::clone(&db);
            async move {
                if kind == "keyed upsert" {
                    mutate_main(
                        &db,
                        "query amend($name: String, $age: I32) { upsert Person { name: $name, age: $age } }",
                        "amend",
                        &mixed_params(&[("$name", "early-0")], &[("$age", 77)]),
                    )
                    .await
                    .map(|_| ())
                } else {
                    db.load(
                        "main",
                        r#"{"type":"Person","data":{"name":"early-0","age":77}}"#,
                        LoadMode::Replace,
                    )
                    .await
                    .map(|_| ())
                }
            }
        };
        let during = {
            let db = Arc::clone(&db);
            async move {
                issue_1331_optimize_person_only(&db).await;
            }
        };
        let (outcome, reprepares, carried) = issue_1331_park_write(&db, write, during).await;
        outcome.unwrap_or_else(|error| panic!("{kind} refused: {error}"));
        assert_eq!(
            reprepares, 1,
            "{kind}: one send-back, then the gated attempt"
        );
        assert_eq!(carried, 0, "{kind}");
        assert_eq!(person_ages(&db, "early-0").await, vec![77], "{kind}");
        assert_eq!(count_rows(&db, "node:Person").await, 6, "{kind}");
    }
}

/// Issue #1369: a write sent back prepares again holding its branch's writer
/// gates, which are not reentrant, so its preparation must take no writer
/// gate. The engine checks that: every attempt prepares inside a preparation
/// scope, where a writer-gate acquisition refuses instead of waiting on the
/// attempt's own gates (`write_queue::tests`). Each writer, a mutation, a load
/// and a Blob write, is sent back once here, and its gated second attempt
/// prepares inside that scope and commits. That it committed is the proof:
/// `WriteAttempt::admit` refuses an attempt prepared outside the scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn each_writers_gated_attempt_prepares_with_the_gate_check_issue_1369() {
    for kind in ["mutation", "load", "Blob write"] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let (outcome, probes) = if kind == "Blob write" {
            // A note update between the put's staging and its gates sends
            // the put back.
            let db = Arc::new(seed_blob_write_graph(dir.path().to_str().unwrap()).await);
            let write = {
                let db = Arc::clone(&db);
                async move {
                    db.put_blob_at_as(
                        "main",
                        readme("content"),
                        Bytes::from_static(b"gated"),
                        None,
                        None,
                    )
                    .await
                    .map(|_| ())
                }
            };
            let during = {
                let db = Arc::clone(&db);
                async move { set_readme_note(&db, "n1").await }
            };
            let parked = park_write_while(write, during).await;
            assert_eq!(
                read_managed_blob_bytes(&db, ReadTarget::branch("main"), readme("content")).await,
                b"gated"
            );
            parked
        } else {
            // An optimize that rewrites the row's fragment sends the update
            // or the merge back: Lance refuses to carry it over the rewrite.
            let db = Arc::new(init_and_load(&dir).await);
            issue_1331_fragment_person(&db, "early").await;
            let write = {
                let db = Arc::clone(&db);
                async move {
                    if kind == "mutation" {
                        mutate_main(
                            &db,
                            MUTATION_QUERIES,
                            "set_age",
                            &mixed_params(&[("$name", "early-0")], &[("$age", 77)]),
                        )
                        .await
                        .map(|_| ())
                    } else {
                        db.load(
                            "main",
                            r#"{"type":"Person","data":{"name":"early-0","age":77}}"#,
                            LoadMode::Replace,
                        )
                        .await
                        .map(|_| ())
                    }
                }
            };
            let during = {
                let db = Arc::clone(&db);
                async move {
                    issue_1331_optimize_person_only(&db).await;
                }
            };
            let parked = park_write_while(write, during).await;
            assert_eq!(person_ages(&db, "early-0").await, vec![77], "{kind}");
            parked
        };
        outcome.unwrap_or_else(|error| panic!("{kind} refused: {error}"));
        assert_eq!(
            probes.mutation_reprepares.load(Ordering::Relaxed),
            1,
            "{kind}: one send-back, then the gated attempt"
        );
    }
}

/// Run `optimize` on `db` over `table_key` alone, as a server runs it (its
/// authority captured again under the gates when a writer moved main while it
/// waited), and prove it compacted the table.
async fn issue_1331_optimize_only(db: &Session, table_key: &str) {
    let stats = db
        .optimize_as(
            None,
            omnigraph::db::OptimizeRequest::default()
                .with_datasets([table_key])
                .with_authority(omnigraph::db::AuthorityCapture::UnderGates),
        )
        .await
        .unwrap()
        .datasets;
    let stat = stats
        .iter()
        .find(|s| s.type_key == table_key)
        .unwrap_or_else(|| panic!("optimize reports {table_key}"));
    assert!(
        stat.committed() && stat.fragments_removed > 1,
        "optimize must compact {table_key}: {stat:?}"
    );
}

/// Issue #1331: a write that an optimize on another handle of an unheld
/// branch sent back (the publisher's CAS refuses it: its revalidation trusted
/// the head probe it took beside its staging) prepares again under the writer
/// gates, so the next optimize run, on that other handle, waits for it
/// instead of publishing over the second attempt too. The write prepares
/// again once, however many runs follow.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[serial]
async fn a_write_another_handles_optimize_sent_back_holds_off_the_next_run_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    issue_1331_fragment_company(&db, "acme").await;
    issue_1331_fragment_person(&db, "early").await;
    let other = Arc::new(helpers::session(
        Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap(),
    ));

    let parked = helpers::failpoint::ParkedCrossings::new(
        &catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE,
        &[1, 2],
    );
    let probes = QueryIoProbes::default();
    let writer = {
        let db = Arc::clone(&db);
        let probes = probes.clone();
        tokio::spawn(async move {
            with_query_io_probes(
                probes,
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
                ),
            )
            .await
        })
    };
    parked.wait_until_reached(1).await;
    issue_1331_optimize_only(&other, "node:Company").await;
    parked.release(1);

    // The second attempt is parked after its staging, holding main's gates.
    parked.wait_until_reached(2).await;
    let next_run = {
        let other = Arc::clone(&other);
        tokio::spawn(async move { issue_1331_optimize_only(&other, "node:Person").await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !next_run.is_finished(),
        "the next run published over the write's gated attempt"
    );
    parked.release(2);

    writer
        .await
        .unwrap()
        .expect("the write commits on its gated attempt");
    next_run.await.unwrap();
    assert_eq!(
        probes.mutation_reprepares.load(Ordering::Relaxed),
        1,
        "one send-back by the first run, none by the second"
    );
    assert_eq!(
        probes
            .writes_carried_over_row_preserving
            .load(Ordering::Relaxed),
        0
    );
    let fresh = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    assert_eq!(count_rows(&fresh, "node:Person").await, 7);
}

/// Issue #1331: on a branch its process holds, a write takes no head probe
/// beside its staging, and a publication by any handle of the process is
/// seen under the gates: an insert overtaken by an optimize, on its own handle
/// or another, is carried without preparing again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_write_on_a_held_branch_is_carried_over_any_handles_optimize_issue_1331() {
    for optimizer in ["the writer's handle", "another handle"] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(init_and_load(&dir).await);
        issue_1331_fragment_person(&db, "early").await;
        db.claim_branch_writer("main").await.unwrap();
        let other = Arc::new(helpers::session(
            Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap(),
        ));

        let write = {
            let db = Arc::clone(&db);
            async move {
                mutate_main(
                    &db,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
                )
                .await
                .map(|_| ())
            }
        };
        let during = {
            let runner = if optimizer == "another handle" {
                Arc::clone(&other)
            } else {
                Arc::clone(&db)
            };
            async move {
                issue_1331_optimize_only(&runner, "node:Person").await;
            }
        };
        let (outcome, reprepares, carried) = issue_1331_park_write(&db, write, during).await;
        outcome.unwrap_or_else(|error| panic!("optimize on {optimizer}: {error}"));
        assert_eq!(reprepares, 0, "optimize on {optimizer}");
        assert_eq!(carried, 1, "optimize on {optimizer}");
        assert_eq!(count_rows(&db, "node:Person").await, 7, "{optimizer}");
    }
}

/// Issue #1331: a row change between a write's capture and its gates still
/// sends an insert back to prepare again, even after an optimize
/// publication: the carry crosses only commits that change no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn insert_still_reprepares_over_a_row_change_after_optimize_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    issue_1331_fragment_company(&db, "acme").await;

    let write = {
        let db = Arc::clone(&db);
        async move {
            mutate_main(
                &db,
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
            )
            .await
            .map(|_| ())
        }
    };
    let during = {
        let db = Arc::clone(&db);
        async move {
            issue_1331_optimize_company_only(&db).await;
            mutate_main(
                &db,
                ISSUE_1331_COMPANY_INSERT,
                "insert_company",
                &params(&[("$name", "late")]),
            )
            .await
            .unwrap();
        }
    };
    let (outcome, reprepares, carried) = issue_1331_park_write(&db, write, during).await;
    outcome.expect("the insert commits after preparing again");
    assert_eq!(
        reprepares, 1,
        "a row change in between sends the insert back"
    );
    assert_eq!(carried, 0);
    assert_eq!(count_rows(&db, "node:Person").await, 5);
    assert_eq!(count_rows(&db, "node:Company").await, 5);
}

/// Issue #1331: a load staged before an `optimize` publication that
/// compacted its own table commits without preparing again, in both the
/// append and the overwrite modes; the overwrite used to return
/// `ReadSetChanged` to the caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn load_overlapping_an_optimize_publication_does_not_start_over_issue_1331() {
    let appended = r#"{"type":"Person","data":{"name":"Loaded","age":50}}"#;
    for (mode, data, expected_rows) in [
        (LoadMode::Append, appended, 7),
        (LoadMode::Overwrite, helpers::TEST_DATA, 4),
    ] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(init_and_load(&dir).await);
        issue_1331_fragment_person(&db, "early").await;

        let write = {
            let db = Arc::clone(&db);
            async move { db.load("main", data, mode).await.map(|_| ()) }
        };
        let during = {
            let db = Arc::clone(&db);
            async move {
                issue_1331_optimize_person_only(&db).await;
            }
        };
        let (outcome, reprepares, carried) = issue_1331_park_write(&db, write, during).await;
        outcome.unwrap_or_else(|error| panic!("{mode:?} load refused: {error}"));
        assert_eq!(reprepares, 0, "{mode:?} load prepared again");
        assert_eq!(carried, 1, "{mode:?} load was carried once");
        assert_eq!(
            count_rows(&db, "node:Person").await,
            expected_rows,
            "{mode:?} load rows"
        );
    }
}

/// A Blob write re-prepared after a competing write evaluates its
/// precondition against the fresh base, and an unconditional write carries
/// the row's other cells from that fresh base, never from the stale one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn blob_put_reevaluates_its_precondition_and_recarries_the_row_after_a_competing_write() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(seed_blob_write_graph(dir.path().to_str().unwrap()).await);

    // The competing write changes only the note, yet it moves the content
    // cell's validator: the parked put's If-Match no longer holds.
    let stale = blob_etag(&db, "main", readme("content")).await;
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer = {
        let db = Arc::clone(&db);
        let stale = stale.clone();
        tokio::spawn(async move {
            db.put_blob_at_as(
                "main",
                readme("content"),
                Bytes::from_static(b"stale"),
                Some(BlobPrecondition::Tags(vec![stale])),
                None,
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    set_readme_note(&db, "n1").await;
    let competing_commits = main_commit_count(&db).await;
    rendezvous.release();
    let error = writer
        .await
        .unwrap()
        .expect_err("the stale If-Match fails against the fresh base");
    let fresh = blob_etag(&db, "main", readme("content")).await;
    assert_ne!(fresh, stale, "the competing write moved the validator");
    assert!(
        matches!(&error, OmniError::BlobWritePreconditionFailed { current_etag: Some(current) }
            if current == fresh.as_str()),
        "the refusal names the fresh validator: {error:?}"
    );
    assert_eq!(
        main_commit_count(&db).await,
        competing_commits,
        "the refused put published nothing"
    );
    assert_eq!(
        read_managed_blob_bytes(&db, ReadTarget::branch("main"), readme("content")).await,
        b"Hello"
    );
    drop(rendezvous);

    // Park a one-shot body after staging. Both the old preview and the
    // replacement content need sidecars. Collect just the expired staging
    // while the committed row changes under the writer.
    db.put_blob_at_as(
        "main",
        readme("preview"),
        Bytes::from(vec![b'p'; 120 * 1024]),
        None,
        None,
    )
    .await
    .unwrap();
    let uri = table_uri(&db, "Document").await;
    let data = std::path::Path::new(&uri).join("data");
    let before = helpers::files_under(&data);
    let payload = Bytes::from([vec![b'a'; 60 * 1024], vec![b'b'; 60 * 1024]].concat());
    let body = omnigraph::BlobBody::from_stream(
        None,
        futures::stream::iter([
            Ok(payload.slice(..60 * 1024)),
            Ok(payload.slice(60 * 1024..)),
        ]),
    );
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            db.put_blob_body_at_as("main", readme("content"), body, None, None)
                .await
        })
    };
    rendezvous.wait_until_reached().await;
    let staged = &helpers::files_under(&data) - &before;
    let sidecars: Vec<_> = staged
        .iter()
        .filter(|p| p.extension().is_some_and(|ext| ext == "blob"))
        .collect();
    for path in &sidecars {
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(std::time::SystemTime::UNIX_EPOCH)
            .unwrap();
    }
    db.put_blob_at_as(
        "main",
        readme("preview"),
        Bytes::from_static(b"P1"),
        None,
        None,
    )
    .await
    .unwrap();
    set_readme_note(&db, "n2").await;
    let cleanup = db.cleanup_as(keep_one_at_any_age(), None).await;
    let collected = !sidecars.is_empty() && sidecars.iter().all(|path| !path.exists());
    let competing_commits = main_commit_count(&db).await;
    rendezvous.release();
    let outcome = writer.await.unwrap();
    assert!(!rendezvous.timed_out());
    assert!(cleanup.unwrap().iter().all(|row| row.error.is_none()));
    assert!(
        collected,
        "cleanup must remove the first attempt's sidecars"
    );
    let BlobWriteOutcome::Managed { etag, .. } = outcome.unwrap() else {
        panic!("a put stores a managed value");
    };
    let db = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
    assert_eq!(main_commit_count(&db).await, competing_commits + 1);
    assert_eq!(etag, blob_etag(&db, "main", readme("content")).await);
    assert_eq!(
        read_managed_blob_bytes(&db, ReadTarget::branch("main"), readme("content")).await,
        payload.as_ref()
    );
    assert_eq!(
        read_managed_blob_bytes(&db, ReadTarget::branch("main"), readme("preview")).await,
        b"P1",
        "the retry carried the competing preview, not the stale one"
    );
    let documents = read_table(&db, "node:Document").await;
    assert_eq!(collect_column_strings(&documents, "note"), ["n2"]);
}

/// A Blob write that re-prepares across an accepted-schema change or a
/// delete-and-recreate of its branch fails closed with `ReadSetChanged` for
/// the member that changed, without effect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn blob_put_fails_closed_when_schema_or_branch_incarnation_changes_between_attempts() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(seed_blob_write_graph(dir.path().to_str().unwrap()).await);
    let refused = |error: &OmniError, member: &str| {
        matches!(error, OmniError::Manifest(manifest)
        if matches!(
            &manifest.details,
            Some(omnigraph::error::ManifestConflictDetails::ReadSetChanged {
                member: changed,
                ..
            }) if changed == member
        ))
    };
    let parked_put = |branch: &'static str| {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            db.put_blob_at_as(
                branch,
                readme("content"),
                Bytes::from_static(b"lost"),
                None,
                None,
            )
            .await
        })
    };

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer = parked_put("main");
    rendezvous.wait_until_reached().await;
    db.apply_schema(&BLOB_WRITE_SCHEMA.replace("note: String?", "note: String?\n    tag: String?"))
        .await
        .unwrap();
    let schema_commits = main_commit_count(&db).await;
    rendezvous.release();
    let error = writer
        .await
        .unwrap()
        .expect_err("a schema change refuses the retry");
    assert!(refused(&error, "schema_ir_hash"), "{error:?}");
    assert_eq!(main_commit_count(&db).await, schema_commits);
    assert_eq!(
        read_managed_blob_bytes(&db, ReadTarget::branch("main"), readme("content")).await,
        b"Hello"
    );
    drop(rendezvous);

    db.branch_create("feature").await.unwrap();
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer = parked_put("feature");
    rendezvous.wait_until_reached().await;
    db.branch_delete("feature").await.unwrap();
    db.branch_create("feature").await.unwrap();
    rendezvous.release();
    let error = writer
        .await
        .unwrap()
        .expect_err("a recreated branch refuses the retry");
    assert!(refused(&error, "branch_identifier:feature"), "{error:?}");
    for branch in ["feature", "main"] {
        assert_eq!(
            read_managed_blob_bytes(&db, ReadTarget::branch(branch), readme("content")).await,
            b"Hello"
        );
    }
}

/// The receipt of a Blob put is evidence from its own detached commit: a
/// write by another process that lands between the put's manifest commit and
/// its return does not change the ETag the put reports.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_write_after_publication_cannot_change_a_blob_put_receipt() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(seed_blob_write_graph(&uri).await);

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT);
    let writer = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            db.put_blob_at_as(
                "main",
                readme("content"),
                Bytes::from_static(b"mine"),
                None,
                None,
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    // "Zm9yZWlnbg==" is "foreign".
    let foreign = r#"{"type":"Document","data":{"title":"readme","content":"base64:Zm9yZWlnbg==","preview":"base64:UDA=","note":"n0"}}"#;
    let external_uri = uri.clone();
    tokio::task::spawn_blocking(move || {
        run_rfc023_external_writer(external_uri, LoadMode::Replace, foreign.to_string())
    })
    .await
    .unwrap()
    .expect("the foreign write publishes after the parked put's manifest commit");
    rendezvous.release();
    let BlobWriteOutcome::Managed {
        length,
        etag,
        commit,
    } = writer.await.unwrap().unwrap()
    else {
        panic!("a put stores a managed value");
    };
    assert_eq!(length, 4);

    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let at_commit = ReadTarget::snapshot(SnapshotId::new(commit.graph_commit_id.clone()));
    let BlobContent::Managed {
        etag: committed, ..
    } = fresh
        .read_blob_at(at_commit.clone(), readme("content"))
        .await
        .unwrap()
        .content
    else {
        panic!("the put's commit holds a managed value");
    };
    assert_eq!(etag, committed, "the receipt names the put's own commit");
    assert_eq!(
        read_managed_blob_bytes(&fresh, at_commit, readme("content")).await,
        b"mine"
    );
    assert_ne!(
        etag,
        blob_etag(&fresh, "main", readme("content")).await,
        "the head now holds the foreign write"
    );
    assert_eq!(
        read_managed_blob_bytes(&fresh, ReadTarget::branch("main"), readme("content")).await,
        b"foreign"
    );
}

/// The coarse token is branch-wide: a commit to a table that the prepared
/// mutation does not write can still invalidate schema/cardinality/RI inputs.
/// A strict update overtaken by a disjoint Company commit during preparation
/// is therefore sent back before moving its Person table, and reruns on the
/// new head under the writer gates instead of returning `ReadSetChanged`, so
/// strict writes are not starved by writers that prepare again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn strict_update_overtaken_by_a_disjoint_write_reruns_on_the_new_head_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(helpers::init_and_load(&dir).await);
    assert_strict_update_reruns_over_head_change(db, "main").await;
}

/// The same rerun on a branch other than the handle's bound one, where
/// revalidation trusts the captured manifest probe.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn named_branch_strict_update_overtaken_reruns_on_the_new_head_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(helpers::init_and_load(&dir).await);
    db.branch_create("feature").await.unwrap();
    db.mutate(
        "feature",
        OCC_DISJOINT_MUTATIONS,
        "insert_company",
        &params(&[("$name", "OldFeatureCo")]),
    )
    .await
    .unwrap();
    assert_strict_update_reruns_over_head_change(db, "feature").await;
}

/// Parks a strict Person update on `branch`, commits a disjoint Company insert
/// on the same branch, and requires the update to commit after preparing
/// again once, over the insert.
async fn assert_strict_update_reruns_over_head_change(
    db: Arc<omnigraph::Session>,
    branch: &'static str,
) {
    let companies_before = helpers::count_rows_branch(&db, branch, "node:Company").await;
    let write = {
        let db = Arc::clone(&db);
        async move {
            db.mutate(
                branch,
                OCC_DISJOINT_MUTATIONS,
                "set_age",
                &helpers::mixed_params(&[("$name", "Alice")], &[("$age", 99)]),
            )
            .await
            .map(|_| ())
        }
    };
    let during = {
        let db = Arc::clone(&db);
        async move {
            db.mutate(
                branch,
                OCC_DISJOINT_MUTATIONS,
                "insert_company",
                &params(&[("$name", "ConcurrentCo")]),
            )
            .await
            .expect("the disjoint Company insert commits while Person update is parked");
        }
    };
    let (outcome, reprepares, _) = issue_1331_park_write(&db, write, during).await;
    outcome.expect("the overtaken strict update commits on the new head");
    assert_eq!(reprepares, 1, "the update prepared again once");
    assert_eq!(
        helpers::count_rows_branch(&db, branch, "node:Company").await,
        companies_before + 1,
        "the overtaking insert stays"
    );
    let ages = person_ages_on(&db, branch, "Alice").await;
    assert_eq!(ages, vec![99], "the update applied on the new head");
}

/// With `MUTATION_POST_TABLE_COMMIT` armed, a write that reached a table effect
/// carries the injected error, which has no conflict details.
fn assert_refused_before_effects(err: OmniError, member: &str) {
    let refusal = err.to_string();
    let OmniError::Manifest(manifest_err) = err else {
        panic!("expected a typed manifest conflict, got {refusal}");
    };
    assert!(
        matches!(
            manifest_err.details,
            Some(omnigraph::error::ManifestConflictDetails::ReadSetChanged {
                member: ref changed,
                ..
            }) if changed == member
        ),
        "the write must be refused with {member} before a table effect, got {refusal}"
    );
}

/// A write on a branch other than the handle's bound one keeps its captured
/// authority only while the branch's version and identifier are unchanged. A
/// delete and recreate of that name while the write is parked must refuse it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn named_branch_write_refuses_delete_recreate_before_effects() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = std::sync::Arc::new(helpers::init_and_load(&dir).await);
    db.branch_create("feature").await.unwrap();
    db.mutate(
        "feature",
        OCC_DISJOINT_MUTATIONS,
        "insert_company",
        &params(&[("$name", "OldFeatureCo")]),
    )
    .await
    .unwrap();
    let old_ref = helpers::graph_native_ref(&uri, "feature").await;

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let _no_table_effect = catalog::MUTATION_POST_TABLE_COMMIT.fire_always();
    let writer_db = std::sync::Arc::clone(&db);
    let writer = tokio::spawn(async move {
        writer_db
            .mutate(
                "feature",
                OCC_DISJOINT_MUTATIONS,
                "set_age",
                &helpers::mixed_params(&[("$name", "Alice")], &[("$age", 99)]),
            )
            .await
    });

    rendezvous.wait_until_reached().await;
    let recreated = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        db.branch_delete("feature").await?;
        db.branch_create("feature").await
    })
    .await;
    rendezvous.release();
    recreated
        .expect("delete and recreate must not wait for the parked write")
        .unwrap();
    let new_ref = helpers::graph_native_ref(&uri, "feature").await;
    assert_ne!(new_ref, old_ref, "recreate must mint a new incarnation");

    let err = writer
        .await
        .unwrap()
        .expect_err("a write captured on the deleted incarnation must be refused");
    assert_refused_before_effects(err, "branch_identifier:feature");

    assert_eq!(
        helpers::count_rows_branch(&db, "feature", "node:Company").await,
        helpers::count_rows_branch(&db, "main", "node:Company").await,
        "the recreated branch must hold main's rows only"
    );
    assert_eq!(helpers::graph_native_ref(&uri, "feature").await, new_ref);
}

/// An overtaken write that selects existing rows prepares again only on the
/// schema its first attempt was compiled against: an update and an overwrite
/// load whose later attempt sees an accepted schema change are refused with
/// `ReadSetChanged` for `schema_ir_hash`, without effect, while an insert
/// overtaken the same way crosses the change and commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn rerun_across_a_schema_change_refuses_updates_and_overwrites_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    let company = "node Company {\n    name: String @key\n}";
    assert!(helpers::TEST_SCHEMA.contains(company));
    let with = |properties: &str| {
        helpers::TEST_SCHEMA.replace(
            company,
            &format!("node Company {{\n    name: String @key\n{properties}}}"),
        )
    };
    let ages_before = person_ages_on(&db, "main", "Alice").await;

    let update = {
        let db = Arc::clone(&db);
        async move {
            db.mutate(
                "main",
                OCC_DISJOINT_MUTATIONS,
                "set_age",
                &mixed_params(&[("$name", "Alice")], &[("$age", 99)]),
            )
            .await
            .map(|_| ())
        }
    };
    let schema_commits = std::sync::Arc::new(std::sync::Mutex::new(0));
    let during = {
        let db = Arc::clone(&db);
        let schema_commits = std::sync::Arc::clone(&schema_commits);
        let schema = with("    tag: String?\n");
        async move {
            db.apply_schema(&schema).await.unwrap();
            *schema_commits.lock().unwrap() = main_commit_count(&db).await;
        }
    };
    let (outcome, reprepares, _) = issue_1331_park_write(&db, update, during).await;
    let error = outcome.expect_err("a schema change refuses the update's rerun");
    assert_refused_before_effects(error, "schema_ir_hash");
    assert_eq!(
        reprepares, 1,
        "the update prepared again once, then refused"
    );
    assert_eq!(
        main_commit_count(&db).await,
        *schema_commits.lock().unwrap(),
        "the refused update published nothing"
    );
    assert_eq!(person_ages_on(&db, "main", "Alice").await, ages_before);

    let people_before = count_rows(&db, "node:Person").await;
    let overwrite = {
        let db = Arc::clone(&db);
        async move {
            db.load(
                "main",
                r#"{"type":"Person","data":{"name":"Alice","age":31}}
{"type":"Person","data":{"name":"Bob","age":25}}
{"type":"Person","data":{"name":"Charlie","age":35}}
{"type":"Person","data":{"name":"Diana","age":28}}"#,
                LoadMode::Overwrite,
            )
            .await
            .map(|_| ())
        }
    };
    let during = {
        let db = Arc::clone(&db);
        let schema_commits = std::sync::Arc::clone(&schema_commits);
        let schema = with("    tag: String?\n    region: String?\n");
        async move {
            db.apply_schema(&schema).await.unwrap();
            *schema_commits.lock().unwrap() = main_commit_count(&db).await;
        }
    };
    let (outcome, reprepares, _) = issue_1331_park_write(&db, overwrite, during).await;
    let error = outcome.expect_err("a schema change refuses the overwrite's rerun");
    assert_refused_before_effects(error, "schema_ir_hash");
    assert_eq!(
        reprepares, 1,
        "the overwrite prepared again once, then refused"
    );
    assert_eq!(
        main_commit_count(&db).await,
        *schema_commits.lock().unwrap(),
        "the refused overwrite published nothing"
    );
    assert_eq!(count_rows(&db, "node:Person").await, people_before);
    assert_eq!(person_ages_on(&db, "main", "Alice").await, ages_before);

    let companies_before = count_rows(&db, "node:Company").await;
    let insert = {
        let db = Arc::clone(&db);
        async move {
            db.mutate(
                "main",
                OCC_DISJOINT_MUTATIONS,
                "insert_company",
                &params(&[("$name", "AfterSchemaCo")]),
            )
            .await
            .map(|_| ())
        }
    };
    let during = {
        let db = Arc::clone(&db);
        let schema = with("    tag: String?\n    region: String?\n    size: I32?\n");
        async move {
            db.apply_schema(&schema).await.unwrap();
        }
    };
    let (outcome, reprepares, _) = issue_1331_park_write(&db, insert, during).await;
    outcome.expect("an insert crosses a schema change on its rerun");
    assert_eq!(reprepares, 1, "the insert prepared again once");
    assert_eq!(count_rows(&db, "node:Company").await, companies_before + 1);
}

/// A caller graph-head precondition is terminal even when the race occurs
/// after the initial capture. The under-gate check maps a moved head to
/// `PreconditionFailed` for a conditional update and a conditional delete,
/// which never prepare again, rather than leaking the engine's internal
/// `ReadSetChanged` classification.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn conditional_update_and_delete_races_return_precondition_failed_before_effects() {
    let _scenario = FailScenario::setup();

    for (query_name, winner_opens_second_handle) in [
        ("set_age", false),
        ("remove_person", false),
        ("set_age", true),
        ("remove_person", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = std::sync::Arc::new(helpers::init_and_load(&dir).await);
        let winner = if winner_opens_second_handle {
            std::sync::Arc::new(helpers::session(
                Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap(),
            ))
        } else {
            std::sync::Arc::clone(&db)
        };
        let expected = branch_head_commit_id(dir.path(), "main").await.unwrap();
        let mutation_params = if query_name == "set_age" {
            helpers::mixed_params(&[("$name", "Alice")], &[("$age", 99)])
        } else {
            helpers::mixed_params(&[("$name", "Alice")], &[])
        };

        let rendezvous = helpers::failpoint::Rendezvous::park_first(
            &catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE,
        );
        let writer_a_db = std::sync::Arc::clone(&db);
        let expected_for_writer = expected.clone();
        let writer_a = tokio::spawn(async move {
            writer_a_db
                .mutate_as_with_expected_head(
                    "main",
                    MUTATION_QUERIES,
                    query_name,
                    &mutation_params,
                    None,
                    Some(&expected_for_writer),
                )
                .await
        });

        rendezvous.wait_until_reached().await;
        winner
            .mutate(
                "main",
                OCC_DISJOINT_MUTATIONS,
                "insert_company",
                &params(&[("$name", "ConcurrentCo")]),
            )
            .await
            .expect("the disjoint winner commits while the conditional mutation is parked");
        let winner_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
        let winner_person_pin = helpers::snapshot_main(&winner)
            .await
            .unwrap()
            .dataset("node:Person")
            .unwrap()
            .published_dataset_version;
        let person_uri = node_table_uri(&winner, "Person").await;
        let winner_person_head = lance::Dataset::open(&person_uri)
            .await
            .unwrap()
            .latest_version_id()
            .await
            .unwrap();
        rendezvous.release();

        let err = writer_a
            .await
            .unwrap()
            .expect_err("the raced caller precondition must fail");
        match err {
            OmniError::PreconditionFailed {
                branch,
                expected: actual_expected,
                actual,
            } => {
                assert_eq!(branch, "main");
                assert_eq!(actual_expected, expected);
                assert_eq!(actual.as_deref(), Some(winner_head.as_str()));
            }
            other => {
                panic!(
                    "conditional {query_name} race (winner on a second handle: {winner_opens_second_handle}) must be PreconditionFailed, got: {other}"
                )
            }
        }

        let final_person_pin = helpers::snapshot_main(&db)
            .await
            .unwrap()
            .dataset("node:Person")
            .unwrap()
            .published_dataset_version;
        let final_person_head = lance::Dataset::open(&person_uri)
            .await
            .unwrap()
            .latest_version_id()
            .await
            .unwrap();
        assert_eq!(
            (final_person_pin, final_person_head),
            (winner_person_pin, winner_person_head),
            "conditional {query_name} must fail before any Person effect"
        );
        assert_eq!(
            count_rows(&db, "node:Person").await,
            4,
            "conditional {query_name} must preserve the fixture rows"
        );
    }

    // A zero-match update has no staged table transaction and therefore uses
    // the no-effect branch-gated linearization path instead of `commit_all`.
    // It must not acknowledge a stale caller token merely because there is no
    // payload effect to publish.
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(helpers::init_and_load(&dir).await);
    let expected = branch_head_commit_id(dir.path(), "main").await.unwrap();
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_NO_EFFECT_PRE_GATE);
    let writer_a_db = std::sync::Arc::clone(&db);
    let expected_for_writer = expected.clone();
    let writer_a = tokio::spawn(async move {
        writer_a_db
            .mutate_as_with_expected_head(
                "main",
                MUTATION_QUERIES,
                "set_age",
                &helpers::mixed_params(&[("$name", "Missing")], &[("$age", 99)]),
                None,
                Some(&expected_for_writer),
            )
            .await
    });

    rendezvous.wait_until_reached().await;
    db.mutate(
        "main",
        OCC_DISJOINT_MUTATIONS,
        "insert_company",
        &params(&[("$name", "NoOpRaceWinner")]),
    )
    .await
    .expect("the winner commits while the conditional no-op is parked");
    let winner_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
    rendezvous.release();

    let err = writer_a
        .await
        .unwrap()
        .expect_err("a raced conditional no-op must fail its caller precondition");
    match err {
        OmniError::PreconditionFailed {
            branch,
            expected: actual_expected,
            actual,
        } => {
            assert_eq!(branch, "main");
            assert_eq!(actual_expected, expected);
            assert_eq!(actual.as_deref(), Some(winner_head.as_str()));
        }
        other => panic!("conditional no-op race must be PreconditionFailed, got: {other}"),
    }
    assert_eq!(
        branch_head_commit_id(dir.path(), "main").await.unwrap(),
        winner_head,
        "the losing no-op must not publish a second graph commit"
    );
}

const CARD_RACE_SCHEMA: &str = r#"
node Task { name: String @key }
node Agent { name: String @key }
edge HeldBy: Task -> Agent @card(0..1)
"#;

const CARD_RACE_SEED: &str = r#"{"type":"Task","data":{"name":"task-0"}}
{"type":"Agent","data":{"name":"a"}}
{"type":"Agent","data":{"name":"b"}}"#;

const CARD_RACE_MUTATIONS: &str = r#"
query hold($task: String, $agent: String) {
    insert HeldBy { from: $task, to: $agent }
}
"#;

/// Issue #1424: two conditional writers read the same head and each insert
/// the one edge a `@card(0..1)` allows. The loser passed its precondition
/// before the winner published, so its live `@card` count sees the winner's
/// edge; that read is past the caller's head, and the loser must report its
/// failed precondition (412 on the server), not a `@card` violation.
///
/// One row on `main` and one on a named branch forked from it and never
/// written: there the gate and the live read both take the head the fork
/// inherits, and the winner (itself a conditional `@card` insert) is the
/// fork's first write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn conditional_edge_insert_that_loses_the_race_fails_its_precondition_issue_1424() {
    for branch in ["main", "review"] {
        conditional_edge_insert_loses_the_race(branch).await;
    }
}

async fn conditional_edge_insert_loses_the_race(branch: &str) {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), CARD_RACE_SCHEMA)
            .await
            .unwrap(),
    ));
    db.load_jsonl(CARD_RACE_SEED, LoadMode::Overwrite)
        .await
        .unwrap();
    let main_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
    if branch != "main" {
        db.branch_create(branch).await.unwrap();
    }
    let read_head = branch_head_commit_id(dir.path(), branch).await.unwrap();

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_EXECUTE_PRE_VALIDATE);
    let loser = {
        let db = Arc::clone(&db);
        let read_head = read_head.clone();
        let branch = branch.to_string();
        tokio::spawn(async move {
            db.mutate_as_with_expected_head(
                &branch,
                CARD_RACE_MUTATIONS,
                "hold",
                &params(&[("$task", "task-0"), ("$agent", "a")]),
                None,
                Some(&read_head),
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    db.mutate_as_with_expected_head(
        branch,
        CARD_RACE_MUTATIONS,
        "hold",
        &params(&[("$task", "task-0"), ("$agent", "b")]),
        None,
        Some(&read_head),
    )
    .await
    .unwrap_or_else(|err| panic!("{branch}: the winner's precondition holds: {err}"));
    let winner_head = branch_head_commit_id(dir.path(), branch).await.unwrap();
    rendezvous.release();

    let err = loser
        .await
        .unwrap()
        .expect_err("the loser's precondition must fail");
    assert!(!rendezvous.timed_out(), "{branch}: the loser stayed parked");
    match err {
        OmniError::PreconditionFailed {
            branch: refused,
            expected,
            actual,
        } => {
            assert_eq!(refused, branch);
            assert_eq!(expected, read_head);
            assert_eq!(actual.as_deref(), Some(winner_head.as_str()));
        }
        other => panic!(
            "{branch}: the losing conditional write must be PreconditionFailed, got: {other}"
        ),
    }
    assert_eq!(
        branch_head_commit_id(dir.path(), branch).await.unwrap(),
        winner_head,
        "{branch}: the loser must not commit"
    );
    assert_eq!(count_rows_branch(&db, branch, "edge:HeldBy").await, 1);
    if branch != "main" {
        assert_eq!(
            branch_head_commit_id(dir.path(), "main").await.unwrap(),
            main_head,
            "neither write reaches main"
        );
        assert_eq!(count_rows(&db, "edge:HeldBy").await, 0);
    }
}

/// One insert on the branch `review` that names `main` as its base.
async fn insert_on_review_from_main(
    db: &omnigraph::Session,
    name: &str,
    expected_head: Option<&str>,
) -> omnigraph::error::Result<omnigraph::MutationReceipt> {
    db.mutate_as_with_base_receipt(
        Some("review"),
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &helpers::mixed_params(&[("$name", name)], &[("$age", 30)]),
        None,
        expected_head,
    )
    .await
}

/// Two mutations name one missing branch, one base and one commit. The one
/// that creates the branch is held before its first attempt on it, the other
/// lands, and the creator's failed named head reports the create before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_mutation_that_created_its_branch_can_lose_it_to_a_second_writer() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(helpers::init_and_load(&dir).await);
    let main_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
    let people = count_rows(&db, "node:Person").await;

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_BRANCH_CREATE_PRE_STAGE);
    let creator = {
        let db = Arc::clone(&db);
        let main_head = main_head.clone();
        tokio::spawn(
            async move { insert_on_review_from_main(&db, "creator", Some(&main_head)).await },
        )
    };
    rendezvous.wait_until_reached().await;
    let winner = insert_on_review_from_main(&db, "winner", Some(&main_head))
        .await
        .expect("the branch exists at the named head, so the second write lands");
    assert_eq!(winner.base_branch.as_deref(), Some("main"));
    assert!(!winner.branch_created, "the held mutation created it");
    let winner_head = branch_head_commit_id(dir.path(), "review").await.unwrap();
    rendezvous.release();

    let error = creator
        .await
        .unwrap()
        .expect_err("the creator's named head no longer holds on its branch");
    assert!(!rendezvous.timed_out(), "the creator stayed parked");
    let (cause, evidence) = error.into_completion_evidence();
    assert!(
        matches!(evidence, Some(CompletionEvidence::PartlyPublished { .. })),
        "the failure follows the create: {evidence:?}"
    );
    match cause {
        OmniError::PreconditionFailed {
            branch,
            expected,
            actual,
        } => {
            assert_eq!(branch, "review");
            assert_eq!(expected, main_head);
            assert_eq!(actual.as_deref(), Some(winner_head.as_str()));
        }
        other => panic!("the creator must fail its named head, got: {other}"),
    }
    assert_eq!(
        branch_head_commit_id(dir.path(), "review").await.unwrap(),
        winner_head,
        "one write landed"
    );
    assert_eq!(
        count_rows_branch(&db, "review", "node:Person").await,
        people + 1
    );
    assert_eq!(
        branch_head_commit_id(dir.path(), "main").await.unwrap(),
        main_head
    );
}

/// A mutation held on its way into the create loses the name to another
/// creator and goes on as a write to a branch that exists: a named head then
/// decides, with no effect left, and with the base alone both writes land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_mutation_whose_create_loses_the_name_goes_on_as_a_write() {
    for named_head in [true, false] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(helpers::init_and_load(&dir).await);
        let main_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
        let expected = named_head.then(|| main_head.clone());
        let people = count_rows(&db, "node:Person").await;

        let rendezvous =
            helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_CONTROL_PRE_GATES);
        let late = {
            let db = Arc::clone(&db);
            let expected = expected.clone();
            tokio::spawn(async move {
                insert_on_review_from_main(&db, "late", expected.as_deref()).await
            })
        };
        rendezvous.wait_until_reached().await;
        let first = insert_on_review_from_main(&db, "first", expected.as_deref())
            .await
            .unwrap_or_else(|err| panic!("named_head={named_head}: the first write lands: {err}"));
        assert!(first.branch_created, "named_head={named_head}");
        let first_head = branch_head_commit_id(dir.path(), "review").await.unwrap();
        rendezvous.release();

        let outcome = late.await.unwrap();
        assert!(!rendezvous.timed_out(), "named_head={named_head}");
        if named_head {
            let error = outcome.expect_err("the branch moved past the named head");
            assert_eq!(
                error.completion_evidence(),
                None,
                "a mutation that created nothing left no effect"
            );
            assert!(
                matches!(
                    &error,
                    OmniError::PreconditionFailed { branch, actual, .. }
                        if branch == "review" && actual.as_deref() == Some(first_head.as_str())
                ),
                "{error}"
            );
            assert_eq!(
                count_rows_branch(&db, "review", "node:Person").await,
                people + 1
            );
        } else {
            let receipt = outcome.expect("with the base alone the branch is one that exists");
            assert!(!receipt.branch_created);
            assert_eq!(receipt.base_branch.as_deref(), Some("main"));
            assert_eq!(
                count_rows_branch(&db, "review", "node:Person").await,
                people + 2
            );
        }
    }
}

/// A mutation held on its way into the create loses the name to another
/// creator while its base also moves. The create compares the base first, so
/// the refusal names the base and leaves no effect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_mutation_that_loses_the_name_beside_a_moved_base_answers_the_base() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(helpers::init_and_load(&dir).await);
    let main_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
    let people = count_rows(&db, "node:Person").await;

    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_CONTROL_PRE_GATES);
    let late = {
        let db = Arc::clone(&db);
        let main_head = main_head.clone();
        tokio::spawn(async move { insert_on_review_from_main(&db, "late", Some(&main_head)).await })
    };
    rendezvous.wait_until_reached().await;
    insert_on_review_from_main(&db, "first", Some(&main_head))
        .await
        .expect("the first write creates the branch and lands");
    db.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &helpers::mixed_params(&[("$name", "moved")], &[("$age", 30)]),
    )
    .await
    .unwrap();
    let moved_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
    rendezvous.release();

    let error = late
        .await
        .unwrap()
        .expect_err("the base moved past the named head");
    assert!(!rendezvous.timed_out(), "the late mutation stayed parked");
    assert_eq!(
        error.completion_evidence(),
        Some(CompletionEvidence::BeforeEffect),
        "a create refused for its base's head left no effect"
    );
    let (cause, _) = error.into_completion_evidence();
    assert!(
        matches!(
            &cause,
            OmniError::PreconditionFailed { branch, expected, actual }
                if branch == "main"
                    && expected == &main_head
                    && actual.as_deref() == Some(moved_head.as_str())
        ),
        "{cause}"
    );
    assert_eq!(
        count_rows_branch(&db, "review", "node:Person").await,
        people + 1,
        "the first write alone is on the branch"
    );
}

/// A branch deleted between a mutation's create and its restart is not
/// created again: the request answers what the second open answers, marked
/// as following its create.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_branch_deleted_after_a_mutation_created_it_is_not_created_again() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(helpers::init_and_load(&dir).await);

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_BRANCH_CREATE_PRE_STAGE);
    let creator = {
        let db = Arc::clone(&db);
        tokio::spawn(async move { insert_on_review_from_main(&db, "creator", None).await })
    };
    rendezvous.wait_until_reached().await;
    db.branch_delete("review").await.unwrap();
    rendezvous.release();

    let error = creator
        .await
        .unwrap()
        .expect_err("the branch is gone when the attempts restart");
    assert!(!rendezvous.timed_out(), "the creator stayed parked");
    assert_eq!(error.missing_branch(), Some("review"), "{error}");
    assert!(
        matches!(
            error.completion_evidence(),
            Some(CompletionEvidence::PartlyPublished { .. })
        ),
        "the failure follows the create: {:?}",
        error.completion_evidence()
    );
    assert_eq!(db.branch_list().await.unwrap(), vec!["main".to_string()]);
}

/// A branch deleted under a mutation that had opened it is not created again
/// from the mutation's base: only the first open of a request can find the
/// branch missing with no effect behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_branch_deleted_under_a_mutation_that_had_opened_it_is_not_created_again() {
    for (written, named_head) in [(false, false), (false, true), (true, true)] {
        let case = format!("written={written} named_head={named_head}");
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(helpers::init_and_load(&dir).await);
        let head = if written {
            insert_on_review_from_main(&db, "seed", None).await.unwrap();
            branch_head_commit_id(dir.path(), "review").await.unwrap()
        } else {
            db.branch_create("review").await.unwrap();
            branch_head_commit_id(dir.path(), "main").await.unwrap()
        };
        let expected = named_head.then_some(head);

        let rendezvous = helpers::failpoint::Rendezvous::park_first(
            &catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE,
        );
        let held = {
            let db = Arc::clone(&db);
            tokio::spawn(async move {
                insert_on_review_from_main(&db, "held", expected.as_deref()).await
            })
        };
        rendezvous.wait_until_reached().await;
        db.branch_delete("review").await.unwrap();
        rendezvous.release();

        let error = match held.await.unwrap() {
            Ok(receipt) => panic!(
                "{case}: the write landed, branch_created={} commit={}",
                receipt.branch_created,
                receipt.commit.is_some()
            ),
            Err(error) => error,
        };
        assert!(
            !rendezvous.timed_out(),
            "{case}: the mutation stayed parked"
        );
        assert_eq!(
            error.missing_branch(),
            Some("review"),
            "{case}: {error} ({:?})",
            error.completion_evidence()
        );
        assert_ne!(
            error.completion_evidence(),
            Some(CompletionEvidence::BeforeEffect),
            "{case}: a later open cannot say the request had no effect"
        );
        assert_eq!(
            db.branch_list().await.unwrap(),
            vec!["main".to_string()],
            "{case}: {error}"
        );
    }
}

/// A fresh named branch needs its inherited lineage fallback because it has no
/// exact branch-head row. If that second read fails after opening the
/// replacement manifest, the warm handle must keep its previous manifest and
/// lineage paired so the next request retries the coherent refresh instead of
/// serving replacement rows with the deleted branch's private head.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn live_read_refresh_failure_keeps_manifest_and_lineage_coherent() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let writer = helpers::init_and_load(&dir).await;
    let reader = helpers::session(Omnigraph::open(uri).await.unwrap());

    writer.branch_create("feature").await.unwrap();
    helpers::mutate_branch(
        &writer,
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "OldFeature")], &[("$age", 21)]),
    )
    .await
    .unwrap();
    reader.sync_branch("feature").await.unwrap();
    let (_, old_head) = reader
        .query_with_head(
            omnigraph::db::ReadTarget::branch("feature"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "OldFeature")]),
        )
        .await
        .unwrap();
    let old_head = old_head.expect("old feature owns a private head");

    writer.branch_delete("feature").await.unwrap();
    helpers::mutate_main(
        &writer,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "ReplacementMain")], &[("$age", 22)]),
    )
    .await
    .unwrap();
    let replacement_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
    writer.branch_create("feature").await.unwrap();

    {
        let _failpoint = catalog::READ_REFRESH_POST_STATE_PRE_LINEAGE.fire_always();
        reader
            .query_with_head(
                omnigraph::db::ReadTarget::branch("feature"),
                TEST_QUERIES,
                "get_person",
                &params(&[("$name", "ReplacementMain")]),
            )
            .await
            .expect_err("the injected lineage-refresh failure must surface");
    }

    let (rows, served_head) = reader
        .query_with_head(
            omnigraph::db::ReadTarget::branch("feature"),
            TEST_QUERIES,
            "get_person",
            &params(&[("$name", "ReplacementMain")]),
        )
        .await
        .expect("the next read must retry one coherent refresh");
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(served_head.as_deref(), Some(replacement_head.as_str()));
    assert_ne!(served_head.as_deref(), Some(old_head.as_str()));
}

/// The load adapter shares the same prepared-write boundary as mutations.
/// Append is retryable, but a retry means rebuilding and revalidating the
/// whole attempt; it must never mean rebasing an already-validated batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn append_load_revalidates_unique_after_pre_effect_authority_change() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = std::sync::Arc::new(helpers::session(
        Omnigraph::init(uri, OCC_UNIQUE_SCHEMA).await.unwrap(),
    ));

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer_a_db = std::sync::Arc::clone(&db);
    let writer_a = tokio::spawn(async move {
        writer_a_db
            .load(
                "main",
                r#"{"type":"User","data":{"name":"stale-plan","email":"winner@example.com"}}"#,
                LoadMode::Append,
            )
            .await
    });

    rendezvous.wait_until_reached().await;
    db.load(
        "main",
        r#"{"type":"User","data":{"name":"winner","email":"winner@example.com"}}"#,
        LoadMode::Append,
    )
    .await
    .expect("the second load commits while the first attempt is parked pre-effect");
    let winner_manifest_pin = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:User")
        .unwrap()
        .published_dataset_version;
    let user_uri = node_table_uri(&db, "User").await;
    let winner_lance_head = lance::Dataset::open(&user_uri)
        .await
        .unwrap()
        .latest_version_id()
        .await
        .unwrap();
    rendezvous.release();

    let err = writer_a
        .await
        .unwrap()
        .expect_err("the stale append must be rebuilt and fail @unique validation");
    assert!(
        err.to_string().contains("@unique violation on User.email"),
        "expected fresh @unique validation, got: {err}"
    );

    let final_manifest_pin = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:User")
        .unwrap()
        .published_dataset_version;
    let final_lance_head = lance::Dataset::open(&user_uri)
        .await
        .unwrap()
        .latest_version_id()
        .await
        .unwrap();
    assert_eq!(
        (final_manifest_pin, final_lance_head),
        (winner_manifest_pin, winner_lance_head),
        "the rejected stale load must not move either manifest pin or Lance HEAD"
    );

    assert_eq!(count_rows(&db, "node:User").await, 1);
    let users = read_table(&db, "node:User").await;
    assert_eq!(collect_column_strings(&users, "name"), vec!["winner"]);
}

/// An overwrite load overtaken by a disjoint graph commit during preparation
/// is sent back before the overwritten table moves, and reruns on the new
/// head: the replacement image is the load's input, so the rerun replaces
/// the table with the same rows, and the overtaking commit stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn overwrite_load_overtaken_by_a_disjoint_write_reruns_on_the_new_head_issue_1331() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(helpers::init_and_load(&dir).await);
    let companies_before = count_rows(&db, "node:Company").await;

    let write = {
        let db = std::sync::Arc::clone(&db);
        async move {
            db.load(
                "main",
                r#"{"type":"Person","data":{"name":"Alice","age":31}}
{"type":"Person","data":{"name":"Bob","age":25}}
{"type":"Person","data":{"name":"Charlie","age":35}}
{"type":"Person","data":{"name":"Diana","age":28}}"#,
                LoadMode::Overwrite,
            )
            .await
            .map(|_| ())
        }
    };
    let winner_pin = std::sync::Arc::new(std::sync::Mutex::new(None));
    let during = {
        let db = std::sync::Arc::clone(&db);
        let winner_pin = std::sync::Arc::clone(&winner_pin);
        async move {
            db.mutate(
                "main",
                OCC_DISJOINT_MUTATIONS,
                "insert_company",
                &params(&[("$name", "ConcurrentCo")]),
            )
            .await
            .expect("the disjoint Company insert commits while overwrite is parked");
            *winner_pin.lock().unwrap() = Some(
                helpers::snapshot_main(&db)
                    .await
                    .unwrap()
                    .dataset("node:Person")
                    .unwrap()
                    .published_dataset_version,
            );
        }
    };
    let (outcome, reprepares, _) = issue_1331_park_write(&db, write, during).await;
    outcome.expect("the overtaken overwrite commits on the new head");
    assert_eq!(reprepares, 1, "the overwrite prepared again once");
    assert_eq!(person_ages(&db, "Alice").await, vec![31]);
    assert_eq!(count_rows(&db, "node:Person").await, 4);
    assert_eq!(
        count_rows(&db, "node:Company").await,
        companies_before + 1,
        "the overtaking insert stays"
    );
    let final_pin = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    assert_ne!(
        Some(final_pin),
        *winner_pin.lock().unwrap(),
        "the rerun published the Person table once more"
    );
}

/// Separately-opened handles share the root-scoped branch gate. Once A's exact
/// Lance effect is durable, a disjoint B write on the same graph branch must
/// wait through A's manifest publish instead of moving graph_head and forcing
/// A into post-effect recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cross_handle_branch_gate_serializes_post_effect_publish() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    drop(db);

    let db_a = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let db_b = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));

    // B prepares first but pauses before effects. A then commits its Person
    // table effect and pauses before visibility. Releasing B makes it contend
    // for the shared branch gate, which A still holds until it has published.
    let before_effect =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let after_effect =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_FINALIZE_PRE_PUBLISHER);

    let writer_b_db = std::sync::Arc::clone(&db_b);
    let mut writer_b = tokio::spawn(async move {
        writer_b_db
            .mutate(
                "main",
                OCC_DISJOINT_MUTATIONS,
                "insert_company",
                &params(&[("$name", "VisibleCo")]),
            )
            .await
    });
    before_effect.wait_until_reached().await;

    let writer_a_db = std::sync::Arc::clone(&db_a);
    let writer_a = tokio::spawn(async move {
        writer_a_db
            .mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "Doomed")], &[("$age", 55)]),
            )
            .await
    });
    after_effect.wait_until_reached().await;

    before_effect.release();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut writer_b)
            .await
            .is_err(),
        "B must wait while A holds the shared branch gate after its table effect"
    );
    after_effect.release();

    writer_a
        .await
        .unwrap()
        .expect("A must publish normally while B waits");
    writer_b
        .await
        .unwrap()
        .expect("B must reprepare against A's published authority and then commit");

    assert_eq!(
        count_rows(&db_a, "node:Person").await,
        5,
        "A's Person insert must remain visible"
    );
    assert_eq!(
        count_rows(&db_b, "node:Company").await,
        3,
        "B's disjoint Company insert must publish after A"
    );
    assert!(
        !std::path::Path::new(&uri).join("__recovery").exists()
            || std::fs::read_dir(std::path::Path::new(&uri).join("__recovery"))
                .unwrap()
                .next()
                .is_none(),
        "both successful writers must delete their recovery intents"
    );
}

/// The shared schema gate's headline behavior (RFC
/// 2026-09-18-shared-schema-gate): writers on DISJOINT branches overlap
/// inside the schema gate. Writer A parks inside its full write envelope
/// (shared schema permit + b1 branch gate + table gates, detached commits
/// done, publish pending); writer B on b2 must run to completion while A is
/// parked — impossible under the former exclusive schema mutex, where B
/// would queue behind A's publish hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cross_branch_writers_overlap_inside_schema_gate() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    db.branch_create("b1").await.unwrap();
    db.branch_create("b2").await.unwrap();
    let db = std::sync::Arc::new(db);

    let in_envelope =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_FINALIZE_PRE_PUBLISHER);

    let writer_a_db = std::sync::Arc::clone(&db);
    let writer_a = tokio::spawn(async move {
        writer_a_db
            .mutate(
                "b1",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "OnBranchOne")], &[("$age", 41)]),
            )
            .await
    });
    in_envelope.wait_until_reached().await;

    let writer_b_db = std::sync::Arc::clone(&db);
    let writer_b = tokio::spawn(async move {
        writer_b_db
            .mutate(
                "b2",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "OnBranchTwo")], &[("$age", 42)]),
            )
            .await
    });
    let b_result = tokio::time::timeout(std::time::Duration::from_secs(10), writer_b)
        .await
        .expect("B on a disjoint branch must complete while A holds its envelope parked")
        .unwrap()
        .expect("B's insert must publish");
    assert_eq!(b_result.affected_nodes, 1);
    assert!(
        !writer_a.is_finished(),
        "A must still be parked inside its envelope while B published"
    );

    in_envelope.release();
    writer_a
        .await
        .unwrap()
        .expect("A must publish normally after release");
    assert_eq!(
        helpers::count_rows_branch(&db, "b1", "node:Person").await,
        5
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "b2", "node:Person").await,
        5
    );
}

/// Create `source` and `target` from main and give each its own insert, so a
/// merge between them is three-way and reaches its manifest commit.
async fn diverged_merge_pair(db: &helpers::Session, source: &str, target: &str) {
    db.branch_create(source).await.unwrap();
    db.branch_create(target).await.unwrap();
    for (branch, age) in [(source, 51), (target, 52)] {
        db.mutate(
            branch,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", &format!("On-{branch}"))], &[("$age", age)]),
        )
        .await
        .unwrap();
    }
}

/// Issue 643: merges into independent targets overlap. Merge A parks after
/// its table effects, before its manifest commit, holding the shared schema
/// permit and its own source and target branch gates; merge B between two
/// other branches must run to completion meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn independent_target_merges_overlap_issue_643() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    diverged_merge_pair(&db, "s1", "t1").await;
    diverged_merge_pair(&db, "s2", "t2").await;
    let db = std::sync::Arc::new(db);

    let parked = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    );
    let merge_a_db = std::sync::Arc::clone(&db);
    let merge_a = tokio::spawn(async move { merge_a_db.branch_merge("s1", "t1").await });
    parked.wait_until_reached().await;

    let merge_b_db = std::sync::Arc::clone(&db);
    let merge_b = tokio::spawn(async move { merge_b_db.branch_merge("s2", "t2").await });
    let merged_b = tokio::time::timeout(std::time::Duration::from_secs(10), merge_b)
        .await
        .expect("a merge into another target must complete while A is parked")
        .unwrap()
        .expect("B must merge");
    assert_eq!(merged_b.outcome, omnigraph::db::MergeOutcome::Merged);
    assert!(
        !merge_a.is_finished(),
        "A must still be parked before its manifest commit while B published"
    );

    parked.release();
    assert_eq!(
        merge_a
            .await
            .unwrap()
            .expect("A must merge after release")
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    for target in ["t1", "t2"] {
        assert_eq!(
            helpers::count_rows_branch(&db, target, "node:Person").await,
            6,
            "{target} holds the seed rows, its own insert and its source's"
        );
    }
}

/// Issue 643: merges into the same target stay serialized. With merge A
/// parked before its manifest commit, holding the target's branch gate, a
/// second merge into that target must wait; once A publishes, B merges on
/// top of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn same_target_merges_serialize_issue_643() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    diverged_merge_pair(&db, "s1", "t").await;
    db.branch_create("s2").await.unwrap();
    db.mutate(
        "s2",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "On-s2")], &[("$age", 53)]),
    )
    .await
    .unwrap();
    let db = std::sync::Arc::new(db);

    let parked = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    );
    let merge_a_db = std::sync::Arc::clone(&db);
    let merge_a = tokio::spawn(async move { merge_a_db.branch_merge("s1", "t").await });
    parked.wait_until_reached().await;

    let merge_b_db = std::sync::Arc::clone(&db);
    let mut merge_b = tokio::spawn(async move { merge_b_db.branch_merge("s2", "t").await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), &mut merge_b)
            .await
            .is_err(),
        "a merge into the same target must wait while A holds that target's gate"
    );

    parked.release();
    assert_eq!(
        merge_a
            .await
            .unwrap()
            .expect("A must merge after release")
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    assert_eq!(
        merge_b
            .await
            .unwrap()
            .expect("B must merge after A")
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "t", "node:Person").await,
        7,
        "t holds the seed rows, its own insert and both sources' inserts"
    );
}

/// Issue 643, delete boundary. Deleting a merge's target while the merge is
/// parked before its manifest commit waits on the target's gate; the merge
/// publishes, then the delete succeeds. Deleting its source does not wait:
/// the merge released the source's gate once its tagged source snapshot was
/// captured. The merge still publishes that snapshot, and the target keeps
/// reading the merged row after cleanup reclaims what the deletion retired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn merge_target_delete_waits_and_source_delete_does_not_issue_643() {
    for victim in ["t", "s"] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = helpers::init_and_load(&dir).await;
        diverged_merge_pair(&db, "s", "t").await;
        // An edge only the source adds: the merge adopts the source's
        // `edge:Knows` pin as the target's, the case a reclaimed source would
        // break.
        db.mutate(
            "s",
            MUTATION_QUERIES,
            "add_friend",
            &params(&[("$from", "Diana"), ("$to", "Alice")]),
        )
        .await
        .unwrap();
        let db = std::sync::Arc::new(db);

        let parked = helpers::failpoint::Rendezvous::park_first(
            &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
        );
        let merge_db = std::sync::Arc::clone(&db);
        let merge = tokio::spawn(async move { merge_db.branch_merge("s", "t").await });
        parked.wait_until_reached().await;

        let delete_db = std::sync::Arc::clone(&db);
        let mut delete = tokio::spawn(async move { delete_db.branch_delete(victim).await });
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut delete).await;
        if victim == "t" {
            assert!(
                early.is_err(),
                "deleting the target must wait while the merge holds its gate"
            );
        } else {
            early
                .expect("deleting the source must not wait for the merge")
                .unwrap()
                .unwrap_or_else(|error| panic!("deleting the source during the merge: {error}"));
        }

        parked.release();
        assert_eq!(
            merge
                .await
                .unwrap()
                .expect("the merge must publish after release")
                .outcome,
            omnigraph::db::MergeOutcome::Merged,
            "deleting {victim}"
        );
        if victim == "t" {
            delete
                .await
                .unwrap()
                .unwrap_or_else(|error| panic!("deleting the target after the merge: {error}"));
        } else {
            let rows = db.cleanup_as(keep_one(), None).await.unwrap();
            assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
            assert_eq!(
                helpers::count_rows_branch(&db, "t", "node:Person").await,
                6,
                "t holds the seed rows, its own insert and the deleted source's"
            );
            assert_eq!(
                helpers::count_rows_branch(&db, "t", "edge:Knows").await,
                4,
                "t reads the edge adopted from the deleted source after cleanup"
            );
        }
        assert!(
            !db.branch_list().await.unwrap().iter().any(|b| b == victim),
            "{victim} is gone"
        );
    }
}

/// Issue 643, same-source case: with a merge from `s` into `t1` parked
/// before its manifest commit, a merge from `s` into `t2` runs to
/// completion, because a merge holds its source's gate only through
/// capture. Both land, and each target gets the source's row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn same_source_merges_overlap_issue_643() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    diverged_merge_pair(&db, "s", "t1").await;
    db.branch_create("t2").await.unwrap();
    db.mutate(
        "t2",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "On-t2")], &[("$age", 54)]),
    )
    .await
    .unwrap();
    let db = std::sync::Arc::new(db);

    let parked = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    );
    let first_db = std::sync::Arc::clone(&db);
    let first = tokio::spawn(async move { first_db.branch_merge("s", "t1").await });
    parked.wait_until_reached().await;

    let second_db = std::sync::Arc::clone(&db);
    let second = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tokio::spawn(async move { second_db.branch_merge("s", "t2").await }),
    )
    .await
    .expect("a second merge from the same source must complete while the first is parked")
    .unwrap()
    .expect("the second merge must land");
    assert_eq!(second.outcome, omnigraph::db::MergeOutcome::Merged);
    assert!(!first.is_finished(), "the first merge is still parked");

    parked.release();
    assert_eq!(
        first
            .await
            .unwrap()
            .expect("the first merge must land")
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    for target in ["t1", "t2"] {
        assert_eq!(
            helpers::count_rows_branch(&db, target, "node:Person").await,
            6,
            "{target} holds the seed rows, its own insert and the source's"
        );
    }
}

/// Issue 643, writes on a merge's source: with a merge from `s` into `t`
/// parked before its manifest commit, an insert on `s` completes. The merge
/// publishes the source snapshot it captured, so the concurrent insert is not
/// in `t` until a second merge carries it. The second half parks earlier, at
/// candidate validation, on a merge whose `Person` change is proven
/// insert-only: the source table moving past the proven version must not
/// refuse a merge whose input is the captured, tagged version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn source_write_proceeds_during_merge_issue_643() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    diverged_merge_pair(&db, "s", "t").await;
    let db = std::sync::Arc::new(db);

    let parked = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    );
    let merge_db = std::sync::Arc::clone(&db);
    let merge = tokio::spawn(async move { merge_db.branch_merge("s", "t").await });
    parked.wait_until_reached().await;

    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        db.mutate(
            "s",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "During-merge")], &[("$age", 63)]),
        ),
    )
    .await
    .expect("an insert on the merge's source must not wait for the merge")
    .expect("the insert on the source must land");
    assert!(!merge.is_finished(), "the merge is still parked");

    parked.release();
    assert_eq!(
        merge
            .await
            .unwrap()
            .expect("the merge must publish after release")
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "s", "node:Person").await,
        6,
        "s holds the seed rows, its own insert and the concurrent one"
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "t", "node:Person").await,
        6,
        "t holds the seed rows, its own insert and the source as captured"
    );
    assert_eq!(
        db.branch_merge("s", "t").await.unwrap().outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "t", "node:Person").await,
        7,
        "a second merge carries the concurrent insert"
    );

    // The target diverges on `edge:Knows` only, so its `Person` equals the
    // base and the source's `Person` inserts take the proven pure-insert path.
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    db.branch_create("s").await.unwrap();
    db.branch_create("t").await.unwrap();
    db.mutate(
        "s",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "On-s")], &[("$age", 51)]),
    )
    .await
    .unwrap();
    db.mutate(
        "t",
        MUTATION_QUERIES,
        "add_friend",
        &params(&[("$from", "Diana"), ("$to", "Alice")]),
    )
    .await
    .unwrap();
    let db = std::sync::Arc::new(db);

    let parked = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_CANDIDATE_VALIDATION,
    );
    let probes = MergeWriteProbes::default();
    let merge_db = std::sync::Arc::clone(&db);
    let merge = tokio::spawn(with_merge_write_probes(probes.clone(), async move {
        merge_db.branch_merge("s", "t").await
    }));
    parked.wait_until_reached().await;
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        db.mutate(
            "s",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "During-validation")], &[("$age", 64)]),
        ),
    )
    .await
    .expect("an insert on the merge's source must not wait for candidate validation")
    .expect("the insert on the source must land");

    parked.release();
    assert_eq!(
        merge
            .await
            .unwrap()
            .expect("the source moving past the proven version must not refuse the merge")
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    assert!(
        probes.proven_insert_history_read_calls() >= 1,
        "the merge must have certified the source's Person insertions"
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "t", "node:Person").await,
        5,
        "t holds the seed rows and the source's Person as captured"
    );
    assert_eq!(
        db.branch_merge("s", "t").await.unwrap().outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "t", "node:Person").await,
        6,
        "a second merge carries the insert made during validation"
    );
}

/// Issue 643, failure boundary: merge A fails after its table effects,
/// before its manifest commit, while merge B into an independent target is
/// parked mid-merge holding its gates and the shared schema permit. A's
/// target does not move, B still publishes, and A's gates are released: the
/// same handle retries A to completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn failed_merge_beside_an_independent_merge_issue_643() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    diverged_merge_pair(&db, "s1", "t1").await;
    diverged_merge_pair(&db, "s2", "t2").await;
    let db = std::sync::Arc::new(db);
    let t1_head = branch_head_commit_id(dir.path(), "t1").await.unwrap();
    let t1_person = helpers::snapshot_branch(&db, "t1")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;

    let parked =
        helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE);
    let merge_b_db = std::sync::Arc::clone(&db);
    let merge_b = tokio::spawn(async move { merge_b_db.branch_merge("s2", "t2").await });
    parked.wait_until_reached().await;

    {
        let _failpoint = catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT.fire_always();
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            db.branch_merge("s1", "t1"),
        )
        .await
        .expect("A must not wait on B's gates")
        .expect_err("A must fail at its injected fault");
        assert!(
            error.to_string().contains(
                "injected failpoint triggered: branch_merge.post_phase_b_pre_manifest_commit"
            ),
            "A must fail at the injected fault, not earlier: {error}"
        );
    }
    assert_eq!(
        branch_head_commit_id(dir.path(), "t1").await.unwrap(),
        t1_head,
        "the failed merge must not move its target's graph head"
    );
    assert_eq!(
        helpers::snapshot_branch(&db, "t1")
            .await
            .unwrap()
            .dataset("node:Person")
            .unwrap()
            .published_dataset_version,
        t1_person,
        "the failed merge's table effects must stay unpublished"
    );
    assert!(
        !merge_b.is_finished(),
        "B must still be parked after A failed"
    );

    parked.release();
    assert_eq!(
        merge_b
            .await
            .unwrap()
            .expect("B must merge after release")
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    assert_eq!(
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            db.branch_merge("s1", "t1"),
        )
        .await
        .expect("the failed merge must have released its gates")
        .expect("the same handle must retry A once the fault stops")
        .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    for target in ["t1", "t2"] {
        assert_eq!(
            helpers::count_rows_branch(&db, target, "node:Person").await,
            6,
            "{target} holds the seed rows, its own insert and its source's"
        );
    }
}

/// Issue 643, cancellation: a merge whose task is aborted while it is parked
/// at a seam stops at its first await after the release. On a local store
/// that falls before its manifest commit, after its table effects at the
/// later seam; the assertions also accept a merge that published before the
/// cancel took effect. Either way the target is whole (untouched, or merged
/// with a new head), the handle stays live (the retry completes and another
/// write lands), and cleanup succeeds afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cancelled_merge_leaves_the_target_whole_issue_643() {
    for seam in [
        &catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE,
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    ] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = helpers::init_and_load(&dir).await;
        diverged_merge_pair(&db, "s", "t").await;
        let db = std::sync::Arc::new(db);
        let head_before = branch_head_commit_id(dir.path(), "t").await.unwrap();

        let parked = helpers::failpoint::Rendezvous::park_first(seam);
        let merge_db = std::sync::Arc::clone(&db);
        let merge = tokio::spawn(async move { merge_db.branch_merge("s", "t").await });
        parked.wait_until_reached().await;
        merge.abort();
        parked.release();
        let outcome = merge.await;
        drop(parked);

        let merged = branch_head_commit_id(dir.path(), "t").await.unwrap() != head_before;
        let rows = helpers::count_rows_branch(&db, "t", "node:Person").await;
        let seam = seam.name();
        match &outcome {
            Ok(result) => assert_eq!(
                &result
                    .as_ref()
                    .expect("an uncancelled merge must land")
                    .outcome,
                &omnigraph::db::MergeOutcome::Merged,
                "{seam}"
            ),
            Err(join) => assert!(join.is_cancelled(), "{seam}: {join}"),
        }
        if outcome.is_ok() {
            assert!(
                merged,
                "{seam}: an acknowledged merge moves the target head"
            );
        }
        assert_eq!(
            rows,
            if merged { 6 } else { 5 },
            "{seam}: the target is merged whole or untouched"
        );

        let retried = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            db.branch_merge("s", "t"),
        )
        .await
        .unwrap_or_else(|_| panic!("{seam}: the cancelled merge must have released its gates"))
        .unwrap_or_else(|error| panic!("{seam}: the retry must merge: {error}"));
        assert_eq!(
            retried.outcome,
            if merged {
                omnigraph::db::MergeOutcome::AlreadyUpToDate
            } else {
                omnigraph::db::MergeOutcome::Merged
            },
            "{seam}"
        );
        db.mutate(
            "t",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "After-cancel")], &[("$age", 56)]),
        )
        .await
        .unwrap_or_else(|error| panic!("{seam}: a later write on the target: {error}"));
        let rows = db.cleanup_as(keep_one(), None).await.unwrap();
        assert!(
            rows.iter().all(|row| row.error.is_none()),
            "{seam}: {rows:?}"
        );
        assert_eq!(
            helpers::count_rows_branch(&db, "t", "node:Person").await,
            7,
            "{seam}: seed rows, both inserts, the merged row and the later write"
        );
    }
}

/// Issue 643, branch recreation: another process deletes a merge's target
/// and creates a branch of the same name while the merge is parked after its
/// table effects, before its manifest commit. The name now denotes a new
/// branch lifetime, so the merge must refuse rather than publish into it,
/// and the recreated target keeps exactly what its own writer put there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn merge_refuses_a_target_recreated_by_another_process_issue_643() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    diverged_merge_pair(&db, "s", "t").await;
    let db = std::sync::Arc::new(db);

    let parked = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    );
    let merge_db = std::sync::Arc::clone(&db);
    let merge = tokio::spawn(async move { merge_db.branch_merge("s", "t").await });
    parked.wait_until_reached().await;

    let child_uri = uri.clone();
    tokio::task::spawn_blocking(move || {
        run_rfc023_external_writer_action(
            child_uri,
            LoadMode::Append,
            r#"{"type":"Person","data":{"name":"On-t-recreated","age":55}}"#.to_string(),
            "merge_target_recreated",
        )
    })
    .await
    .unwrap()
    .expect("the other process recreates the target");
    let recreated_head = branch_head_commit_id(dir.path(), "t").await.unwrap();

    parked.release();
    let error = merge
        .await
        .unwrap()
        .expect_err("the merge must refuse a target recreated under its name");
    assert!(
        matches!(
            &error,
            OmniError::Manifest(manifest)
                if manifest.publication_in_doubt.is_none()
                    && matches!(
                        &manifest.details,
                        Some(omnigraph::error::ManifestConflictDetails::ReadSetChanged { member, .. })
                            if member == "branch_identifier:t"
                    )
        ),
        "the refusal must name the target's changed branch identity: {error:?}"
    );
    assert_eq!(
        branch_head_commit_id(dir.path(), "t").await.unwrap(),
        recreated_head,
        "the refused merge must not move the recreated target"
    );
    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&reader, "t", "node:Person").await,
        5,
        "the recreated target holds the seed rows and its own writer's row only"
    );
}

/// Branch create takes the schema gate's EXCLUSIVE side: no CAS covers its
/// namespace inventory, so a sibling create with disjoint branch gates must
/// wait at the gate, then refuse on the collision the first leaves behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn sibling_branch_creates_exclude_at_the_schema_gate() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    db.branch_create("b").await.unwrap();
    let db = std::sync::Arc::new(db);

    let after_row = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_CREATE_POST_ROW);
    let first_db = std::sync::Arc::clone(&db);
    let first = tokio::spawn(async move { first_db.branch_create("feature").await });
    after_row.wait_until_reached().await;

    let queued = helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_GATE_EXCLUSIVE_QUEUED);
    let second_db = std::sync::Arc::clone(&db);
    let second = tokio::spawn(async move {
        second_db
            .branch_create_from(ReadTarget::branch("b"), "feature/x")
            .await
    });
    queued.wait_until_reached().await;
    assert!(
        !second.is_finished(),
        "a sibling create must wait at the schema gate while the first create sits \
         between its row and its tree"
    );
    queued.release();

    after_row.release();
    first
        .await
        .unwrap()
        .expect("the first create must land after release");
    let err = second
        .await
        .unwrap()
        .expect_err("the sibling create must refuse on the collision the first create left");
    assert!(
        err.to_string().contains("shares its physical Lance path"),
        "unexpected refusal: {err}"
    );
    let branches = db.branch_list().await.unwrap();
    assert!(
        branches.iter().any(|name| name == "feature"),
        "{branches:?}"
    );
    assert!(
        !branches.iter().any(|name| name == "feature/x"),
        "{branches:?}"
    );
}

/// Reads capture their catalog under a SHARED schema permit, so a read on
/// another handle no longer waits for a writer's publish hold (RFC
/// 2026-09-18-shared-schema-gate). Park a writer inside its envelope; a
/// read on a second handle must complete while the writer is parked —
/// under the former exclusive mutex this read would block until the
/// writer's guards dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn read_capture_proceeds_while_writer_parked() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    drop(db);

    let db_a = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let db_b = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));

    let in_envelope =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_FINALIZE_PRE_PUBLISHER);
    let writer_db = std::sync::Arc::clone(&db_a);
    let writer = tokio::spawn(async move {
        writer_db
            .mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "HoldsEnvelope")], &[("$age", 61)]),
            )
            .await
    });
    in_envelope.wait_until_reached().await;

    let rows = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        count_rows(&db_b, "node:Person"),
    )
    .await
    .expect("a read must capture its catalog while the writer's envelope is held");
    assert_eq!(rows, 4, "the parked write must not be visible yet");

    in_envelope.release();
    writer
        .await
        .unwrap()
        .expect("the parked writer must publish after release");
    assert_eq!(count_rows(&db_b, "node:Person").await, 5);
}

#[tokio::test]
#[serial]
async fn schema_apply_pre_commit_crash_preserves_published_contract() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    {
        let db = helpers::session(Omnigraph::init(&uri, SCHEMA_V1).await.unwrap());
        let _failpoint = catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND.fire_always();
        let err = db.apply_schema(SCHEMA_V2_ADDED_TYPE).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("injected failpoint triggered: graph_publish.before_commit_append"),
            "got: {}",
            err
        );
        assert!(
            !matches!(err, OmniError::RecoveryRequired { .. }),
            "a failure before publication needs no recovery: {err}"
        );
    }
    assert_no_staging_files(dir.path());
    assert_no_recovery_sidecars(dir.path());

    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(db.schema_source().as_str(), SCHEMA_V1);
    assert_no_staging_files(dir.path());
    assert!(
        db.snapshot_of(omnigraph::db::ReadTarget::branch("main"))
            .await
            .unwrap()
            .dataset("node:Company")
            .is_none(),
        "nothing registers an unpublished apply's table"
    );
    let company_uri = unregistered_node_table_uri(&db).await;
    assert!(
        std::path::Path::new(&company_uri).exists(),
        "the abandoned create remains available for a non-destructive retry"
    );

    db.apply_schema(SCHEMA_V2_ADDED_TYPE)
        .await
        .expect("the retry reuses the leftover and publishes");
    assert_eq!(helpers::count_rows(&db, "node:Company").await, 0);
    assert_eq!(node_table_uri(&db, "Company").await, company_uri);
    assert_no_staging_files(dir.path());
    assert_no_recovery_sidecars(dir.path());
}

/// A published contract needs neither root schema files nor recovery sidecars.
async fn assert_no_schema_apply_residue(uri: &str) {
    let storage = omnigraph_storage::storage_for_uri(uri).unwrap();
    for name in [
        "_schema.pg",
        "_schema.ir.json",
        "__schema_state.json",
        "_schema.pg.staging",
        "_schema.ir.json.staging",
        "__schema_state.json.staging",
    ] {
        let path = omnigraph_storage::join_uri(uri, name);
        assert!(
            !storage.exists(&path).await.unwrap(),
            "atomic schema publication must not leave {path}"
        );
    }
    let recovery = omnigraph_storage::join_uri(uri, "__recovery");
    assert!(
        storage.list_dir(&recovery).await.unwrap().is_empty(),
        "atomic schema publication must not leave recovery sidecars"
    );
}

/// Both backend wrappers exercise publication, fresh admission and live-handle progress.
async fn assert_schema_apply_post_commit_failure_leaves_readable_contract(uri: &str) {
    let db = helpers::session(Omnigraph::init(uri, SCHEMA_V1).await.unwrap());
    {
        let _failpoint = catalog::SCHEMA_APPLY_AFTER_MANIFEST_COMMIT.fire_always();
        let err = db.apply_schema(SCHEMA_V2_ADDED_TYPE).await.unwrap_err();
        assert!(
            matches!(err, OmniError::RecoveryRequired { .. }),
            "a failure after publication identifies the committed operation: {err}"
        );
        assert!(
            err.to_string()
                .contains("injected failpoint triggered: schema_apply.after_manifest_commit"),
            "got: {}",
            err
        );
    }
    assert_no_schema_apply_residue(uri).await;

    let read_only = Omnigraph::open_read_only(uri).await.unwrap();
    assert_eq!(read_only.schema_source().as_str(), SCHEMA_V2_ADDED_TYPE);
    assert!(
        read_only
            .snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .dataset("node:Company")
            .is_some()
    );
    assert_eq!(helpers::count_rows(&read_only, "node:Company").await, 0);
    let fresh = helpers::session(Omnigraph::open(uri).await.unwrap());
    assert_eq!(fresh.schema_source().as_str(), SCHEMA_V2_ADDED_TYPE);
    assert_eq!(helpers::count_rows(&fresh, "node:Company").await, 0);
    assert_no_schema_apply_residue(uri).await;

    db.load_jsonl(
        r#"{"type":"Company","data":{"name":"SameHandle"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("the same handle writes the published new type after the fault clears");
    fresh
        .load_jsonl(
            r#"{"type":"Company","data":{"name":"FreshHandle"}}"#,
            LoadMode::Replace,
        )
        .await
        .expect("a fresh handle writes the published new type after the fault clears");
    let mut names = collect_column_strings(&read_table(&read_only, "node:Company").await, "name");
    names.sort();
    assert_eq!(names, vec!["FreshHandle", "SameHandle"]);
    fresh
        .apply_schema(SCHEMA_V2_ADDED_TYPE)
        .await
        .expect("the next apply recognizes the published contract");
    assert_no_schema_apply_residue(uri).await;
}

#[tokio::test]
#[serial]
async fn schema_apply_post_commit_failure_leaves_readable_contract() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    assert_schema_apply_post_commit_failure_leaves_readable_contract(dir.path().to_str().unwrap())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn schema_apply_live_query_waits_for_coherent_schema_publication() {
    const SCHEMA_V2_WITH_EDGE: &str = r#"
node Person { name: String @key }
node Company { name: String @key }
edge WorksAt: Person -> Company
"#;
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = std::sync::Arc::new(helpers::session(
        Omnigraph::init(&uri, SCHEMA_V1).await.unwrap(),
    ));
    let stale_reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_APPLY_AFTER_MANIFEST_COMMIT);

    let apply_db = std::sync::Arc::clone(&db);
    let apply_task = tokio::spawn(async move { apply_db.apply_schema(SCHEMA_V2_WITH_EDGE).await });
    rendezvous.wait_until_reached().await;

    let query_db = std::sync::Arc::clone(&db);
    let mut query_task = tokio::spawn(async move {
        query_db
            .query(
                omnigraph::db::ReadTarget::branch("main"),
                "query people() { match { $p: Person } return { $p.name } }",
                "people",
                &helpers::params(&[]),
            )
            .await
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut query_task)
            .await
            .is_err(),
        "query must remain queued while manifest and catalog publication are split"
    );

    rendezvous.release();
    apply_task
        .await
        .unwrap()
        .expect("SchemaApply should finish after publication is released");
    let result = query_task
        .await
        .unwrap()
        .expect("queued query should capture the fully promoted schema view");
    assert_eq!(result.num_rows(), 0);
    assert!(
        db.snapshot_of(omnigraph::db::ReadTarget::branch("main"))
            .await
            .unwrap()
            .dataset("node:Company")
            .is_some()
    );
    let companies = stale_reader
        .query(
            omnigraph::db::ReadTarget::branch("main"),
            "query companies() { match { $c: Company } return { $c.name } }",
            "companies",
            &helpers::params(&[]),
        )
        .await
        .expect("a pre-apply handle must rebuild its operation-local read catalog");
    assert_eq!(companies.num_rows(), 0);
    assert_eq!(
        stale_reader
            .export_jsonl("main", &["Company".to_string()])
            .await
            .expect("export must use the same operation-local accepted catalog"),
        ""
    );
    assert!(
        stale_reader
            .graph_index()
            .await
            .expect("whole-graph index must enumerate edges from the accepted catalog")
            .csr("WorksAt")
            .is_some(),
        "a pre-apply handle must include the newly accepted edge type"
    );
}

#[tokio::test]
#[serial]
async fn schema_apply_retries_after_unpublished_effects_without_reopen() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_rows = helpers::count_rows(&db, "node:Person").await;
    let desired = format!(
        "{}\nnode Tag {{ name: String @key }}\n",
        helpers::TEST_SCHEMA
    );
    {
        let _failpoint = catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND.fire_always();
        let err = db.apply_schema(&desired).await.unwrap_err();
        assert!(
            !matches!(err, OmniError::RecoveryRequired { .. }),
            "a failure before publication is a plain error: {err}"
        );
    }
    assert_no_recovery_sidecars(dir.path());
    assert_no_staging_files(dir.path());

    db.apply_schema(&desired)
        .await
        .expect("the retry restages over its own unpublished staging in-process");

    assert_eq!(helpers::count_rows(&db, "node:Person").await, person_rows);
    assert_eq!(helpers::count_rows(&db, "node:Tag").await, 0);
    assert_no_staging_files(dir.path());
    assert_no_recovery_sidecars(dir.path());
}

#[tokio::test]
#[serial]
async fn load_after_schema_apply_pre_publish_failure_keeps_the_accepted_catalog() {
    use omnigraph::loader::LoadMode;

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"Person\",\"data\":{\"name\":\"alice\",\"age\":30}}\n",
        LoadMode::Append,
    )
    .await
    .unwrap();

    let v2_schema = format!(
        "{}\nnode Tag {{ label: String @key }}\n",
        schema_with_person_city()
    );
    {
        let _failpoint = catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND.fire_always();
        let err = db.apply_schema(&v2_schema).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("injected failpoint triggered: graph_publish.before_commit_append"),
            "unexpected error: {err}"
        );
    }
    assert_no_recovery_sidecars(dir.path());

    // Same handle: the entry heal leaves an unpublished staging alone and the
    // accepted catalog stays authoritative, so the new type is unknown.
    db.load_jsonl(
        "{\"type\":\"Tag\",\"data\":{\"label\":\"t1\"}}\n",
        LoadMode::Replace,
    )
    .await
    .expect_err("an unpublished apply's type must not be loadable");
    db.load_jsonl(
        "{\"type\":\"Person\",\"data\":{\"name\":\"bob\",\"age\":31}}\n",
        LoadMode::Replace,
    )
    .await
    .expect("the accepted schema keeps accepting rows");
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 2);
    drop(db);

    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_no_staging_files(dir.path());
    assert!(!reopened.schema_source().contains("node Tag"));
    assert_eq!(helpers::count_rows(&reopened, "node:Person").await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn load_waits_for_schema_apply_publication() {
    use omnigraph::loader::LoadMode;
    use std::sync::Arc;

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    let db = Arc::new(helpers::session(
        Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap(),
    ));

    let rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND);

    let apply_db = Arc::clone(&db);
    let desired = format!(
        "{}\nnode Tag {{ name: String @key }}\n",
        helpers::TEST_SCHEMA
    );
    let apply = tokio::spawn(async move { apply_db.apply_schema(&desired).await });

    rv.wait_until_reached().await;
    assert_no_staging_files(dir.path());

    let load_db = Arc::clone(&db);
    let load = tokio::spawn(async move {
        load_db
            .load_as(
                "main",
                None,
                "{\"type\":\"Person\",\"data\":{\"name\":\"Alice\",\"age\":30}}\n",
                LoadMode::Replace,
                None,
            )
            .await
    });

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!load.is_finished(), "load waits for the schema gate");
    rv.release();

    let apply_result = apply.await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), load)
        .await
        .expect("load must complete once the apply releases its guards")
        .unwrap()
        .unwrap();
    apply_result.expect("the apply publishes while the load waits for its schema gate");

    // The migration landed and nothing recovery-shaped remains.
    assert_eq!(helpers::count_rows(&db, "node:Tag").await, 0);
    let recovery_dir = dir.path().join("__recovery");
    if recovery_dir.exists() {
        assert_eq!(std::fs::read_dir(&recovery_dir).unwrap().count(), 0);
    }
}

/// Companion to the above — confirms that a finalize→publisher failure
/// on one table leaves OTHER tables untouched. Subsequent writes to
/// non-drifted tables proceed normally; the drift is contained.
#[tokio::test]
#[serial]
async fn finalize_publisher_residual_does_not_drift_untouched_tables() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), helpers::TEST_SCHEMA)
            .await
            .unwrap(),
    );

    {
        let _failpoint = catalog::MUTATION_POST_FINALIZE_PRE_PUBLISHER.fire_always();
        let _ = mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
        )
        .await
        .expect_err("synthetic failpoint must fire");
    }

    // node:Person drifted. node:Company didn't — try a Company write.
    use omnigraph::loader::LoadMode;
    db.load_jsonl(
        r#"{"type": "Company", "data": {"name": "Acme"}}"#,
        LoadMode::Append,
    )
    .await
    .expect("Company write on a non-drifted table should succeed");
}

/// Expensive index artifact construction happens before the RFC-022 gates and
/// before the v8 recovery intent is armed. While A is parked after staging its
/// immutable files, B can publish a disjoint graph write. A then loses final
/// authority revalidation, abandons its uncommitted artifacts, and leaves no
/// table movement or recovery sidecar behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn ensure_indices_stage_btree_failure_leaves_existing_tables_writable() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());

    // Seed a Person row. The enrolled mutation publishes only its logical data
    // effect; physical index construction remains reconciler-owned.
    mutate_main(
        &db,
        helpers::MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Alice")], &[("$age", 30)]),
    )
    .await
    .expect("seed Person");

    // Add `@index` on `age`: schema apply records the intent but defers the
    // physical build, so the BTREE on `age` is unbuilt.
    let indexed_schema = helpers::TEST_SCHEMA.replace("age: I32?", "age: I32? @index");
    db.apply_schema(&indexed_schema)
        .await
        .expect("adding an @index is metadata-only and succeeds");
    let person_uri = node_table_uri(&db, "Person").await;
    let person_pin_before = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    let person_head_before = lance::Dataset::open(&person_uri)
        .await
        .unwrap()
        .version()
        .version;
    let db = std::sync::Arc::new(db);

    let rendezvous = helpers::failpoint::Rendezvous::park_first(
        &catalog::ENSURE_INDICES_POST_STAGE_PRE_COMMIT_BTREE,
    );
    let writer_a_db = std::sync::Arc::clone(&db);
    let writer_a = tokio::spawn(async move { writer_a_db.ensure_indices_as(None).await });
    rendezvous.wait_until_reached().await;

    db.load(
        "main",
        r#"{"type":"Company","data":{"name":"Acme"}}"#,
        LoadMode::Append,
    )
    .await
    .expect("disjoint writer must publish while index artifacts are staged pre-gate");
    rendezvous.release();

    let err = writer_a
        .await
        .unwrap()
        .expect_err("stale index plan must fail final authority revalidation");
    let OmniError::Manifest(manifest_err) = err else {
        panic!("expected a typed read-set change, got {err}");
    };
    assert!(matches!(
        manifest_err.details,
        Some(omnigraph::error::ManifestConflictDetails::ReadSetChanged {
            ref member,
            ..
        }) if member == "graph_head:main"
    ));
    assert!(
        helpers::recovery::sidecar_operation_ids(dir.path()).is_empty(),
        "pre-gate stale preparation must not arm recovery"
    );
    let person_pin_after = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    let person_head_after = lance::Dataset::open(&person_uri)
        .await
        .unwrap()
        .version()
        .version;
    assert_eq!(person_pin_after, person_pin_before);
    assert_eq!(person_head_after, person_head_before);
}

fn assert_no_recovery_sidecars(root: &std::path::Path) {
    let recovery_dir = root.join("__recovery");
    assert!(
        !recovery_dir.exists() || std::fs::read_dir(&recovery_dir).unwrap().next().is_none(),
        "no recovery sidecar may exist"
    );
}

fn assert_no_staging_files(graph: &std::path::Path) {
    for name in [
        "_schema.pg.staging",
        "_schema.ir.json.staging",
        "__schema_state.json.staging",
    ] {
        let path = graph.join(name);
        assert!(
            !path.exists(),
            "staging file {} still exists after recovery",
            path.display()
        );
    }
}

fn schema_with_person_city() -> String {
    helpers::TEST_SCHEMA.replace("    age: I32?\n}", "    age: I32?\n    city: String?\n}")
}

// =====================================================================
// A writer that fails between its table effects and its publication
// =====================================================================

#[tokio::test]
#[serial]
async fn schema_apply_pre_staging_failure_leaves_no_residue() {
    use omnigraph::loader::LoadMode;

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    {
        let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
        db.load_jsonl(
            r#"{"type":"Person","data":{"name":"alice","age":30}}
"#,
            LoadMode::Append,
        )
        .await
        .unwrap();
    }

    let (pre_failure_version, person_before, person_head_before) = {
        let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
        let person_before = helpers::snapshot_main(&db)
            .await
            .unwrap()
            .dataset("node:Person")
            .unwrap()
            .clone();
        let (head, _) = person_head_and_published(&db, "main").await;
        (version_main(&db).await.unwrap(), person_before, head)
    };
    let v2_schema = format!(
        "{}\nnode Tag {{ label: String @key }}\n",
        schema_with_person_city()
    );
    {
        let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
        let _failpoint = catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND.fire_always();
        let err = db.apply_schema(&v2_schema).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("injected failpoint triggered: graph_publish.before_commit_append"),
            "unexpected error: {err}"
        );
    }
    assert_no_recovery_sidecars(dir.path());
    assert_no_staging_files(dir.path());

    // The Person column add is a detached version and the Tag create is an
    // unregistered dataset: nothing moved the manifest or any linear HEAD,
    // so reopening has nothing to roll back.
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        version_main(&db).await.unwrap(),
        pre_failure_version,
        "an unpublished apply publishes nothing, not even a rollback"
    );
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 1);
    let snapshot = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    let person_entry = snapshot.dataset("node:Person").unwrap();
    assert!(
        person_entry.same_registration(&person_before),
        "an unpublished apply leaves the Person registration as it was"
    );
    let person_uri = node_table_uri(&db, "Person").await;
    let person_head = lance::Dataset::open(&person_uri).await.unwrap();
    assert_eq!(
        person_head.version().version,
        person_head_before,
        "a detached schema evolution never moves the linear HEAD"
    );
    assert!(snapshot.dataset("node:Tag").is_none());
    let live_schema = db.schema_source();
    assert!(!live_schema.contains("city: String?"), "{live_schema}");
    assert!(!live_schema.contains("node Tag"), "{live_schema}");

    db.apply_schema(&v2_schema)
        .await
        .expect("the retry evolves from the pin and reclaims the Tag leftover");
    assert!(db.schema_source().contains("city: String?"));
    assert_eq!(helpers::count_rows(&db, "node:Tag").await, 0);
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 1);
}

#[tokio::test]
#[serial]
async fn metadata_only_schema_apply_before_staging_leaves_no_residue() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let indexed_schema = helpers::TEST_SCHEMA.replace("age: I32?", "age: I32? @index");
    {
        let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
        let _failpoint = catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND.fire_always();
        let err = db.apply_schema(&indexed_schema).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("injected failpoint triggered: graph_publish.before_commit_append"),
            "unexpected error: {err}"
        );
    }
    assert_no_recovery_sidecars(dir.path());
    assert_no_staging_files(dir.path());

    let recovered = helpers::session(
        Omnigraph::open(&uri)
            .await
            .expect("an index-only apply that failed before staging left nothing"),
    );
    assert!(!recovered.schema_source().contains("age: I32? @index"));
    recovered
        .apply_schema(&indexed_schema)
        .await
        .expect("the retry applies the index-only change");
    assert!(recovered.schema_source().contains("age: I32? @index"));
    assert_no_staging_files(dir.path());
}

#[tokio::test]
#[serial]
async fn metadata_only_schema_apply_after_staging_discards_on_next_open() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let indexed_schema = helpers::TEST_SCHEMA.replace("age: I32?", "age: I32? @index");
    {
        let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
        let _failpoint = catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND.fire_always();
        let err = db.apply_schema(&indexed_schema).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("injected failpoint triggered: graph_publish.before_commit_append"),
            "unexpected error: {err}"
        );
    }
    assert_no_recovery_sidecars(dir.path());
    assert_no_staging_files(dir.path());

    // Metadata-only applies have no table effect: the staged contract is
    // their only durable state, and its recorded commit never landed.
    let recovered = helpers::session(
        Omnigraph::open(&uri)
            .await
            .expect("an unpublished index-only staging is discarded"),
    );
    assert_no_staging_files(dir.path());
    assert!(!recovered.schema_source().contains("age: I32? @index"));
    recovered
        .apply_schema(&indexed_schema)
        .await
        .expect("the retry applies the index-only change");
    assert!(recovered.schema_source().contains("age: I32? @index"));
}

#[tokio::test]
#[serial]
async fn metadata_only_schema_apply_post_publish_failure_heals_on_next_write() {
    use omnigraph::loader::LoadMode;

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let indexed_schema = helpers::TEST_SCHEMA.replace("age: I32?", "age: I32? @index");
    let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
    {
        let _failpoint = catalog::SCHEMA_APPLY_AFTER_MANIFEST_COMMIT.fire_always();
        let err = db.apply_schema(&indexed_schema).await.unwrap_err();
        assert!(
            matches!(err, OmniError::RecoveryRequired { .. }),
            "a failure after publication identifies the committed operation: {err}"
        );
        assert_eq!(
            err.completion_evidence(),
            Some(CompletionEvidence::Uncertain),
            "the post-publication failure retains uncertain completion: {err}"
        );
    }
    assert_no_staging_files(dir.path());
    assert_no_recovery_sidecars(dir.path());

    db.load_jsonl(
        "{\"type\":\"Person\",\"data\":{\"name\":\"alice\",\"age\":30}}\n",
        LoadMode::Append,
    )
    .await
    .expect("the next write heals an already-published apply in process");
    assert_no_staging_files(dir.path());
    assert!(
        db.schema_source().contains("age: I32? @index"),
        "the healed handle serves the published schema"
    );
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 1);
    db.apply_schema(&indexed_schema)
        .await
        .expect("the next apply recognizes the published contract");

    let invalid_branch = db.branch_create_from("main", "bad?name").await.unwrap_err();
    let (invalid_branch, evidence) = invalid_branch.into_completion_evidence();
    assert_eq!(evidence, Some(CompletionEvidence::BeforeEffect));
    assert!(
        matches!(invalid_branch, OmniError::Manifest(ref error)
            if error.kind == ManifestErrorKind::BadRequest),
        "the accepted contract leaves an ordinary name refusal: {invalid_branch}"
    );
    let invalid = mutate_main(&db, MUTATION_QUERIES, "missing_mutation", &params(&[]))
        .await
        .unwrap_err();
    assert_eq!(
        invalid.completion_evidence(),
        None,
        "successful completion does not poison later validation: {invalid}"
    );
    assert_no_staging_files(dir.path());
    assert_no_recovery_sidecars(dir.path());
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 1);
}

#[tokio::test]
#[serial]
async fn schema_apply_retry_preserves_the_original_empty_create() {
    let _scenario = FailScenario::setup();
    for changed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let db = helpers::session(Omnigraph::init(&uri, SCHEMA_V1).await.unwrap());
        {
            let _failpoint = catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND.fire_always();
            db.apply_schema(SCHEMA_V2_ADDED_TYPE).await.unwrap_err();
        }
        let company_uri = unregistered_node_table_uri(&db).await;
        let original = lance::Dataset::open(&company_uri).await.unwrap();
        let original_uuid = original.read_transaction().await.unwrap().unwrap().uuid;
        let manifest_path = format!("/{}", original.manifest_location().path);
        let original_bytes = std::fs::read(&manifest_path).unwrap();
        drop(db);
        let recovered = helpers::session(Omnigraph::open(&uri).await.unwrap());
        let desired = if changed {
            SCHEMA_V2_ADDED_TYPE.replace(
                "node Company { name: String @key }",
                "node Company { slug: String @key }",
            )
        } else {
            SCHEMA_V2_ADDED_TYPE.to_string()
        };
        recovered.apply_schema(&desired).await.unwrap();
        assert_eq!(helpers::count_rows(&recovered, "node:Company").await, 0);
        assert_eq!(node_table_uri(&recovered, "Company").await, company_uri);
        let company = lance::Dataset::open(&company_uri).await.unwrap();
        assert_eq!(company.version().version, 1);
        assert_eq!(
            company.read_transaction().await.unwrap().unwrap().uuid,
            original_uuid
        );
        assert_eq!(std::fs::read(&manifest_path).unwrap(), original_bytes);
        let snapshot = helpers::snapshot_main(&recovered).await.unwrap();
        let entry = snapshot.dataset("node:Company").unwrap();
        assert_eq!(entry.published_dataset_version, if changed { 2 } else { 1 });
        assert_eq!(entry.version_metadata.staged_version().is_some(), changed);
        assert_eq!(entry.version_metadata.last_linear_version(), Some(1));
        let plan = recovered.cleanup_plan(keep_one()).await.unwrap();
        let company_plan = main_plan(&plan, "node:Company");
        assert!(company_plan.errors.is_empty(), "{company_plan:?}");
        assert!(
            company_plan.foreign_versions.is_empty(),
            "the qualified original version is no foreign commit: {company_plan:?}"
        );
        recovered.ensure_indices_as(None).await.unwrap();
        let cleaned = recovered.cleanup_as(keep_one(), None).await.unwrap();
        assert!(cleaned.iter().all(|row| row.error.is_none()), "{cleaned:?}");
        drop(recovered);
        let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
        assert_eq!(reopened.schema_source().as_str(), desired);
        let data = if changed {
            r#"{"type":"Company","data":{"slug":"winner"}}"#
        } else {
            r#"{"type":"Company","data":{"name":"winner"}}"#
        };
        reopened.load_jsonl(data, LoadMode::Append).await.unwrap();
        assert_eq!(helpers::count_rows(&reopened, "node:Company").await, 1);
        let export = reopened.export_jsonl("main", &[]).await.unwrap();
        assert!(export.contains("winner"));
        assert_eq!(std::fs::read(&manifest_path).unwrap(), original_bytes);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn schema_apply_added_type_loser_preserves_a_concurrent_process_winner() {
    let _scenario = FailScenario::setup();
    for changed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let db = std::sync::Arc::new(helpers::session(
            Omnigraph::init(&uri, SCHEMA_V1).await.unwrap(),
        ));
        let original_paths = std::fs::read_dir(dir.path().join("nodes"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<std::collections::BTreeSet<_>>();
        let parked =
            helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_APPLY_POST_LOCK_PRE_EFFECT);
        let loser = std::sync::Arc::clone(&db);
        let apply = tokio::spawn(async move { loser.apply_schema(SCHEMA_V2_ADDED_TYPE).await });
        parked.wait_until_reached().await;
        let winner_source = if changed {
            SCHEMA_V2_ADDED_TYPE.replace(
                "node Company { name: String @key }",
                "node Company { slug: String @key }",
            )
        } else {
            SCHEMA_V2_ADDED_TYPE.to_string()
        };
        let child_uri = uri.clone();
        let child_source = winner_source.clone();
        tokio::task::spawn_blocking(move || {
            run_rfc023_external_writer_action(
                child_uri,
                LoadMode::Append,
                child_source,
                "schema_apply_company",
            )
        })
        .await
        .unwrap()
        .unwrap();
        let company_path = std::fs::read_dir(dir.path().join("nodes"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| !original_paths.contains(path))
            .unwrap();
        let company_uri = company_path.to_str().unwrap();
        let before = lance::Dataset::open(company_uri).await.unwrap();
        let manifest_path = format!("/{}", before.manifest_location().path);
        let original_bytes = std::fs::read(&manifest_path).unwrap();
        let paths_before_loser = std::fs::read_dir(dir.path().join("nodes"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<std::collections::BTreeSet<_>>();
        parked.release();
        let error = tokio::time::timeout(std::time::Duration::from_secs(15), apply)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(
            !parked.timed_out(),
            "the winner must finish before the loser resumes"
        );
        assert!(
            !matches!(error, OmniError::RecoveryRequired { .. }),
            "{error}"
        );
        assert!(error.is_read_set_changed(), "{error}");
        let paths_after_loser = std::fs::read_dir(dir.path().join("nodes"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            paths_after_loser, paths_before_loser,
            "both applies must use the same allocated table path"
        );
        assert_eq!(std::fs::read(&manifest_path).unwrap(), original_bytes);
        assert_eq!(
            lance::Dataset::open(company_uri)
                .await
                .unwrap()
                .version()
                .version,
            1
        );
        let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
        assert_eq!(reopened.schema_source().as_str(), winner_source);
        assert_eq!(helpers::count_rows(&reopened, "node:Company").await, 1);
        assert!(
            reopened
                .export_jsonl("main", &[])
                .await
                .unwrap()
                .contains("winner")
        );
        let data = if changed {
            r#"{"type":"Company","data":{"slug":"after"}}"#
        } else {
            r#"{"type":"Company","data":{"name":"after"}}"#
        };
        reopened.load_jsonl(data, LoadMode::Append).await.unwrap();
        assert_eq!(helpers::count_rows(&reopened, "node:Company").await, 2);
    }
}

#[tokio::test]
#[serial]
async fn schema_apply_rename_rewrite_partial_effect_leaves_no_residue() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    let people_before = helpers::count_rows(&db, "node:Person").await;
    let desired = r#"
node Human @rename_from("Person") {
    full_name: String @key @rename_from("name")
    age: I32?
}

node Company {
    name: String @key
}

edge Knows: Human -> Human {
    since: Date?
}

edge WorksAt: Human -> Company
"#;

    {
        let _failpoint = catalog::SCHEMA_APPLY_POST_TABLE_COMMIT.fire_always();
        let error = db
            .apply_schema(desired)
            .await
            .expect_err("rename + key-property rename must stop after its detached table effect");
        assert!(
            error.to_string().contains("schema_apply.post_table_commit"),
            "unexpected partial rename error: {error}"
        );
    }
    assert_no_recovery_sidecars(dir.path());
    assert_no_staging_files(dir.path());
    drop(db);

    // The column rename is a detached Project behind the source alias's pin;
    // the type rename was never published. Reopening finds the graph untouched.
    let recovered = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let snapshot = recovered
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    assert!(snapshot.dataset("node:Person").is_some());
    assert!(snapshot.dataset("node:Human").is_none());
    assert_eq!(
        helpers::count_rows(&recovered, "node:Person").await,
        people_before
    );
    assert!(!recovered.schema_source().contains("node Human"));

    recovered
        .apply_schema(desired)
        .await
        .expect("the retry publishes the type and property renames");
    assert_eq!(
        helpers::count_rows(&recovered, "node:Human").await,
        people_before
    );
    assert!(recovered.schema_source().contains("node Human"));
}

#[tokio::test]
#[serial]
async fn schema_apply_partial_table_effect_leaves_no_residue() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    let people_before = helpers::count_rows(&db, "node:Person").await;
    let companies_before = helpers::count_rows(&db, "node:Company").await;
    let snapshot_before = helpers::snapshot_main(&db).await.unwrap();
    let mut heads_before = std::collections::BTreeMap::new();
    for type_name in ["Person", "Company"] {
        let head = lance::Dataset::open(&node_table_uri(&db, type_name).await)
            .await
            .unwrap()
            .version()
            .version;
        heads_before.insert(type_name, head);
    }
    let desired = schema_with_person_city().replace(
        "    name: String @key\n}\n\nedge Knows",
        "    name: String @key\n    domain: String?\n}\n\nedge Knows",
    );

    {
        let _failpoint = catalog::SCHEMA_APPLY_POST_TABLE_COMMIT.fire_always();
        let error = db
            .apply_schema(&desired)
            .await
            .expect_err("the first detached table commit must be interrupted");
        assert!(
            error.to_string().contains("schema_apply.post_table_commit"),
            "unexpected partial-effect error: {error}"
        );
    }
    assert_no_recovery_sidecars(dir.path());
    assert_no_staging_files(dir.path());
    drop(db);

    let recovered = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let snapshot = recovered
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    for type_name in ["Person", "Company"] {
        let table_key = format!("node:{type_name}");
        let entry = snapshot.dataset(&table_key).unwrap();
        assert!(
            entry.same_registration(snapshot_before.dataset(&table_key).unwrap()),
            "{type_name}: an unpublished apply leaves the registration as it was"
        );
        let head = lance::Dataset::open(&node_table_uri(&recovered, type_name).await)
            .await
            .unwrap();
        assert_eq!(
            head.version().version,
            heads_before[type_name],
            "{type_name}: a detached schema evolution never moves the linear HEAD"
        );
    }
    assert_eq!(
        helpers::count_rows(&recovered, "node:Person").await,
        people_before
    );
    assert_eq!(
        helpers::count_rows(&recovered, "node:Company").await,
        companies_before
    );
    assert!(!recovered.schema_source().contains("city: String?"));
    assert!(!recovered.schema_source().contains("domain: String?"));

    recovered
        .apply_schema(&desired)
        .await
        .expect("the complete migration must succeed after an abandoned attempt");
    assert!(recovered.schema_source().contains("city: String?"));
    assert!(recovered.schema_source().contains("domain: String?"));
    assert_eq!(
        helpers::count_rows(&recovered, "node:Person").await,
        people_before
    );
}

/// A concurrent graph publication makes the schema writer lose its head CAS.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn schema_apply_loses_the_manifest_cas_to_a_concurrent_publication_without_residue() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    let people_before = helpers::count_rows(&db, "node:Person").await;
    drop(db);

    let schema_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let winner_db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND);
    let desired = schema_with_person_city();
    let apply_handle = std::sync::Arc::clone(&schema_db);
    let apply_task = tokio::spawn(async move { apply_handle.apply_schema(&desired).await });
    rendezvous.wait_until_reached().await;

    let person_uri = node_table_uri(&winner_db, "Person").await;
    let published_before = helpers::snapshot_main(&winner_db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    let winner_lance_head =
        forge_linear_head_from_pin(&winner_db, "main", "node:Person", published_before).await;
    winner_db
        .failpoint_publish_table_head_without_index_rebuild_for_test("main", "node:Person", None)
        .await
        .unwrap();
    let winner_pin = winner_db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    let winner_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
    rendezvous.release();

    let error = apply_task.await.unwrap().unwrap_err();
    assert!(
        !matches!(error, OmniError::RecoveryRequired { .. }),
        "losing the CAS before publication needs no recovery: {error}"
    );
    assert_no_recovery_sidecars(dir.path());
    drop(schema_db);
    drop(winner_db);

    let recovered = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_no_staging_files(dir.path());
    assert!(
        !recovered.schema_source().contains("city: String?"),
        "the unpublished staging must not be promoted"
    );
    assert_eq!(
        helpers::count_rows(&recovered, "node:Person").await,
        people_before
    );
    let main = recovered
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    assert_eq!(
        main.dataset("node:Person")
            .unwrap()
            .published_dataset_version,
        winner_pin,
        "the winner's pin is preserved"
    );
    assert_eq!(
        lance::Dataset::open(&person_uri)
            .await
            .unwrap()
            .version()
            .version,
        winner_lance_head,
        "the abandoned detached schema evolution never moved the linear HEAD"
    );
    assert_eq!(
        branch_head_commit_id(dir.path(), "main").await.unwrap(),
        winner_head,
        "nothing publishes on behalf of the lost apply"
    );

    recovered
        .apply_schema(&schema_with_person_city())
        .await
        .expect("the retry plans from the winner's authority");
    assert!(recovered.schema_source().contains("city: String?"));
    assert_eq!(
        helpers::count_rows(&recovered, "node:Person").await,
        people_before
    );
}

/// Two node tables with enough small commits that `optimize` compacts both.
async fn seed_two_productive_optimize_tables(uri: &str) {
    let db = helpers::session(Omnigraph::init(uri, helpers::TEST_SCHEMA).await.unwrap());
    for (name, age) in [("alice", 30), ("bob", 31), ("carol", 32), ("dave", 33)] {
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", age)]),
        )
        .await
        .unwrap();
    }
    for name in ["acme", "beta", "cygnus", "delta"] {
        db.mutate(
            "main",
            OCC_DISJOINT_MUTATIONS,
            "insert_company",
            &params(&[("$name", name)]),
        )
        .await
        .unwrap();
    }
}

/// ADR 0067: a failure before Optimize publishes leaves no residue. The
/// compaction rewrites are detached versions behind the pins, the manifest
/// and every linear HEAD stay where they were, and the retry re-plans.
#[tokio::test]
#[serial(optimize)]
async fn optimize_pre_publish_failure_leaves_no_residue() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    seed_two_productive_optimize_tables(&uri).await;
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let manifest_before = version_main(&db).await.unwrap();
    let person_uri = node_table_uri(&db, "Person").await;
    let company_uri = node_table_uri(&db, "Company").await;
    let person_head = helpers::open_dataset_head_exact(&person_uri, None)
        .await
        .version()
        .version;
    let company_head = helpers::open_dataset_head_exact(&company_uri, None)
        .await
        .version()
        .version;
    {
        let _failpoint = catalog::OPTIMIZE_POST_PHASE_B_PRE_MANIFEST_COMMIT.fire_always();
        let err = db
            .optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains(
                "injected failpoint triggered: optimize.post_phase_b_pre_manifest_commit"
            ),
            "unexpected error: {err}"
        );
        assert!(
            !matches!(err, OmniError::RecoveryRequired { .. }),
            "a failure before publication needs no recovery: {err}"
        );
    }
    assert_no_recovery_sidecars(dir.path());
    assert_eq!(version_main(&db).await.unwrap(), manifest_before);
    for (uri, head_before) in [(&person_uri, person_head), (&company_uri, company_head)] {
        let head = lance::Dataset::open(uri).await.unwrap().version().version;
        assert_eq!(
            head, head_before,
            "a detached rewrite never moves the linear HEAD"
        );
    }
    drop(db);
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(version_main(&db).await.unwrap(), manifest_before);
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 4);
    assert_eq!(helpers::count_rows(&db, "node:Company").await, 4);
    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .expect("the retry re-plans from the pins")
        .datasets;
    assert!(
        stats.iter().any(|stat| stat.committed()),
        "the retry compacts what the failed attempt staged again"
    );
    assert_person_pin_detached(&db, "main", person_head).await;
    let desired = helpers::TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    db.apply_schema(&desired)
        .await
        .expect("schema apply after optimize must succeed");
}

/// Once Optimize's graph commit is durable, a failed configuration clear is
/// reported beside it and fails nothing: the run returns its commit, and
/// the writer gates are released for the next writer.
#[tokio::test]
#[serial(optimize)]
async fn optimize_reports_a_failed_configuration_clear_after_its_publication() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    seed_two_productive_optimize_tables(&uri).await;
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let report = {
        let _failpoint = catalog::OPTIMIZE_CONFIGURATION_CLEAR.fire_always();
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .expect("a post-commit clear failure does not fail the run")
    };
    let published = report
        .graph_commit_id
        .clone()
        .expect("the productive run published");
    assert!(
        matches!(
            report.configuration_clear,
            omnigraph::db::ConfigurationClear::Failed(_)
        ),
        "{:?}",
        report.configuration_clear
    );
    assert_eq!(
        db.list_commits(None).await.unwrap()[0].graph_commit_id,
        published,
        "the reported commit is main's head"
    );
    db.mutate(
        "main",
        OCC_DISJOINT_MUTATIONS,
        "insert_company",
        &params(&[("$name", "after-optimize")]),
    )
    .await
    .expect("the run released its writer gates");
}

/// ADR 0067: a lost acknowledgement of Optimize's manifest commit reports
/// an error, but the detached pins are published: reads serve the compacted
/// rows through them and nothing is left to compact.
#[tokio::test]
#[serial(optimize)]
async fn optimize_lost_publish_acknowledgement_leaves_published_detached_pins() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    seed_two_productive_optimize_tables(&uri).await;
    let before = {
        let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
        let before = person_head_and_published(&db, "main").await;
        let _failpoint = catalog::GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT.fire_once_at(1);
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .expect_err("a lost publish acknowledgement surfaces as an error");
        before
    };
    assert_no_recovery_sidecars(dir.path());
    let recovered = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(helpers::count_rows(&recovered, "node:Person").await, 4);
    assert_eq!(helpers::count_rows(&recovered, "node:Company").await, 4);
    let (_, published) = person_head_and_published(&recovered, "main").await;
    assert!(
        published > before.1,
        "the unacknowledged publication is durable: before {}, published {published}",
        before.1
    );
    assert_person_pin_detached(&recovered, "main", before.0).await;
    let stats = recovered
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    assert!(
        stats
            .iter()
            .all(|stat| stat.type_key == "__manifest" || !stat.committed()),
        "nothing is left to compact after the published compaction: {stats:?}"
    );
}

/// Pending index work publishes no pin; productive siblings remain committed
/// through an interrupted optimize.
#[tokio::test]
#[serial(optimize)]
async fn optimize_publishes_no_pin_for_a_table_with_only_pending_index_work() {
    const SCHEMA: &str = r#"
node Work {
    name: String @key
}

node Embedding {
    name: String @key
    vector: Vector(2)? @index
}
"#;
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, SCHEMA).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Work","data":{"name":"w0"}}
{"type":"Embedding","data":{"name":"e0","vector":null}}
"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let pending = db.ensure_indices_as(None).await.unwrap();
    assert!(
        pending
            .iter()
            .any(|index| { index.type_key == "node:Embedding" && index.property == "vector" }),
        "fixture must leave the null vector index pending"
    );
    db.load_jsonl(
        r#"{"type":"Embedding","data":{"name":"e1","vector":null}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let embedding = snapshot.open_dataset("node:Embedding").await.unwrap();
    assert!(embedding.has_unindexed_fragments().await.unwrap());
    assert_eq!(
        embedding.index_coverage("__id").await.unwrap(),
        omnigraph::IndexCoverage::Indexed,
        "only the excluded FTS tail and untrainable vector may remain"
    );
    // Fixed productive tail on Work only; Embedding's buildable indexes are
    // current, while its vector and FTS tail both remain deferred-only.
    for name in ["w1", "w2", "w3", "w4"] {
        db.load_jsonl(
            &format!(r#"{{"type":"Work","data":{{"name":"{name}"}}}}"#),
            LoadMode::Replace,
        )
        .await
        .unwrap();
    }

    // ADR 0067: a table with only pending index work publishes no pin; a
    // pre-publish failure leaves nothing, and the retry reports the pending
    // work again.
    let embedding_before = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Embedding")
        .unwrap()
        .clone();
    let embedding_uri = node_table_uri(&db, "Embedding").await;
    let embedding_head_before = helpers::open_dataset_head_exact(&embedding_uri, None)
        .await
        .version()
        .version;
    {
        let _failpoint = catalog::OPTIMIZE_POST_PHASE_B_PRE_MANIFEST_COMMIT.fire_once_at(1);
        let error = db
            .optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .unwrap_err();
        assert!(
            !matches!(error, OmniError::RecoveryRequired { .. }),
            "{error}"
        );
    }
    assert_no_recovery_sidecars(dir.path());
    let embedding_entry = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Embedding")
        .unwrap()
        .clone();
    assert!(
        embedding_entry.same_registration(&embedding_before),
        "a pending-only table never publishes a pin"
    );
    assert_eq!(
        helpers::open_dataset_head_exact(&embedding_uri, None)
            .await
            .version()
            .version,
        embedding_head_before,
        "nothing moves the pending-only table's linear HEAD"
    );
    drop(db);
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    let work = stats
        .iter()
        .find(|stat| stat.type_key == "node:Work")
        .expect("Work stat present");
    assert!(work.committed(), "the retry compacts Work");
    let embedding = stats
        .iter()
        .find(|stat| stat.type_key == "node:Embedding")
        .expect("Embedding stat present");
    assert!(
        !embedding.committed(),
        "pending-only table must stay a no-op"
    );
    assert!(
        embedding
            .pending_indexes
            .iter()
            .any(|index| index.property == "vector"),
        "pending-only vector status must remain visible"
    );
    assert!(
        embedding.pending_indexes.iter().any(|index| {
            index.property == "name"
                && index
                    .reason
                    .contains("omnigraph index rebuild --kind full-text")
        }),
        "the deferred FTS tail must name its explicit rebuild remedy"
    );
}

/// A failure after one table's detached rewrite fails only that table: its
/// pin stays, the other table's rewrite publishes in the run's one commit, no
/// linear HEAD moves, and the next run compacts the failed table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(optimize)]
async fn optimize_table_failure_fails_only_that_table_and_publishes_the_rest() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    seed_two_productive_optimize_tables(&uri).await;
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let pin = |snapshot: &omnigraph::db::Snapshot, key: &str| {
        snapshot.dataset(key).unwrap().published_dataset_version
    };
    let snapshot_before = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    let commits_before = db.list_commits(Some("main")).await.unwrap().len();
    let mut heads = Vec::new();
    for type_name in ["Company", "Person"] {
        let table_uri = node_table_uri(&db, type_name).await;
        let head = helpers::open_dataset_head_exact(&table_uri, None)
            .await
            .version()
            .version;
        heads.push((table_uri, head));
    }

    let report = {
        let _failpoint = catalog::OPTIMIZE_POST_TABLE_EFFECT.fire_once_at(1);
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .unwrap()
    };
    let failed = report
        .datasets
        .iter()
        .filter(|stat| stat.outcome == omnigraph::db::TableOptimizeOutcome::Failed)
        .collect::<Vec<_>>();
    assert_eq!(failed.len(), 1, "{report:?}");
    let failed = failed[0];
    assert_eq!(
        failed.failure.as_ref().unwrap().completion_evidence(),
        Some(omnigraph::error::CompletionEvidence::Unpublished),
        "{failed:?}"
    );
    let published = report
        .datasets
        .iter()
        .find(|stat| stat.committed())
        .expect("the other table publishes");
    assert_ne!(published.type_key, failed.type_key);
    assert!(report.graph_commit_id.is_some(), "{report:?}");
    assert_eq!(
        db.list_commits(Some("main")).await.unwrap().len(),
        commits_before + 1,
        "the finished table publishes in one commit"
    );
    let snapshot_after = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    assert_eq!(
        pin(&snapshot_after, &failed.type_key),
        pin(&snapshot_before, &failed.type_key),
        "the failed table's pin stays"
    );
    assert_ne!(
        pin(&snapshot_after, &published.type_key),
        pin(&snapshot_before, &published.type_key),
        "the other table's rewrite is published"
    );
    assert_no_recovery_sidecars(dir.path());
    for (table_uri, head_before) in &heads {
        let head = lance::Dataset::open(table_uri)
            .await
            .unwrap()
            .version()
            .version;
        assert_eq!(
            head, *head_before,
            "a detached rewrite never moves the linear HEAD"
        );
    }

    drop(db);
    let recovered = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(helpers::count_rows(&recovered, "node:Person").await, 4);
    assert_eq!(helpers::count_rows(&recovered, "node:Company").await, 4);
    let retry = recovered
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    let compacted = retry
        .datasets
        .iter()
        .filter(|stat| stat.committed())
        .map(|stat| stat.type_key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        compacted,
        [failed.type_key.as_str()],
        "the next run compacts the failed table: {retry:?}"
    );
}

/// The fold and the index build are separate links. When the build fails
/// after the fold committed, the fold still publishes, whether or not a
/// rewrite came before it: the table is `optimized` with the reason
/// `index_failed`, keeps the reason for an unrelated pending index, and
/// publishes the rebuilt index. The next run builds the index that failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(optimize)]
async fn optimize_keeps_a_tables_fold_when_its_index_build_fails() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let schema = "node Doc {\n    slug: String @key\n    n: I64 @index\n    embedding: Vector(8)? @index\n    secondary: Vector(8)? @index\n}\n";
    let db = helpers::session(Omnigraph::init(&uri, schema).await.unwrap());
    // The scalar indexes build. Both vector columns start out empty.
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d1\",\"n\":1}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d2\",\"n\":2}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let pending = db.ensure_indices_as(None).await.unwrap();
    assert_eq!(
        pending.len(),
        2,
        "both vector indexes are pending: {pending:?}"
    );
    let secondary = pending
        .iter()
        .find(|entry| entry.property == "secondary")
        .expect("the secondary vector has no training data");
    // Rows with vectors, in a second fragment the built indexes do not cover:
    // the fold has work, and the vector index can now be built.
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d3\",\"n\":3,\"embedding\":[0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8]}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d4\",\"n\":4,\"embedding\":[0.8,0.7,0.6,0.5,0.4,0.3,0.2,0.1]}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let doc = |snapshot: &omnigraph::db::Snapshot| snapshot.dataset("node:Doc").unwrap().clone();
    let before = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    let table = before.open_dataset("node:Doc").await.unwrap();
    assert!(
        matches!(
            table.index_coverage("n").await.unwrap(),
            omnigraph::IndexCoverage::Degraded { .. }
        ),
        "the appended fragment lags the index"
    );
    assert!(!table.has_vector_index("embedding").await.unwrap());

    let request = || omnigraph::db::OptimizeRequest::default().with_datasets(["node:Doc"]);
    let report = {
        // The table crosses the seam once per index link: its fold first,
        // then its index build.
        let _failpoint = catalog::OPTIMIZE_BEFORE_INDEX_LINK.fire_once_at(2);
        let probes = omnigraph::instrumentation::IndexBuildProbes::rendezvous(2);
        let request = request().with_concurrency(omnigraph::db::OptimizeConcurrency::new(1, 2));
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            omnigraph::instrumentation::with_index_build_probes(
                probes.clone(),
                Box::pin(db.optimize_as(None, request)),
            ),
        )
        .await
        .expect("the identity and n BTREE folds must overlap")
        .unwrap();
        assert_eq!(probes.entered(), 2, "both lagging BTREEs were rebuilt");
        report
    };
    assert!(report.graph_commit_id.is_some(), "{report:?}");
    let stat = &report.datasets[0];
    assert_eq!(
        stat.outcome,
        omnigraph::db::TableOptimizeOutcome::Optimized,
        "{stat:?}"
    );
    assert_eq!(stat.reason(), Some("index_failed"), "{stat:?}");
    assert!(stat.pending_indexes.contains(secondary), "{stat:?}");
    let index_failure = stat
        .index_failure
        .as_ref()
        .unwrap_or_else(|| panic!("the build's failure is reported: {stat:?}"));
    assert!(
        index_failure
            .to_string()
            .contains("optimize.before_index_link"),
        "{index_failure}"
    );
    let after = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    // Lance 13 plans no compaction across fragments an index covers
    // differently, so this run may hold no rewrite; the fold is published
    // either way.
    assert_eq!(
        doc(&after).published_dataset_version,
        doc(&before).published_dataset_version + 1 + u64::from(stat.fragments_removed > 0),
        "the fold, and the rewrite if the run had one, are the links published"
    );
    let table = after.open_dataset("node:Doc").await.unwrap();
    assert!(
        matches!(
            table.index_coverage("n").await.unwrap(),
            omnigraph::IndexCoverage::Indexed
        ),
        "the fold that committed before the failure is published"
    );
    assert!(
        !table.has_vector_index("embedding").await.unwrap(),
        "the build that failed is not"
    );
    assert_eq!(helpers::count_rows(&db, "node:Doc").await, 4);

    // The next run finds the table folded and builds the vector index.
    let retry = db.optimize_as(None, request()).await.unwrap();
    let stat = &retry.datasets[0];
    assert!(stat.committed(), "{stat:?}");
    assert_eq!(stat.reason(), None, "{stat:?}");
    assert!(stat.index_failure.is_none(), "{stat:?}");
    assert!(stat.pending_indexes.contains(secondary), "{stat:?}");
    let retried = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    let table = retried.open_dataset("node:Doc").await.unwrap();
    assert!(table.has_vector_index("embedding").await.unwrap());
    assert!(matches!(
        table.index_coverage("n").await.unwrap(),
        omnigraph::IndexCoverage::Indexed
    ));
    assert_eq!(helpers::count_rows(&db, "node:Doc").await, 4);
}

/// A table's rewrite and its index link are independent derived state: when
/// the index link fails after the rewrite committed, the rewrite still
/// publishes, and the table is `optimized` and reports the failure, instead
/// of the finished rewrite being discarded and paid for again by every run
/// until the index builds. The next run stages only the index link.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(optimize)]
async fn optimize_publishes_a_tables_rewrite_when_its_index_link_fails() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    use lance::index::DatasetIndexExt;

    seed_two_productive_optimize_tables(&uri).await;
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let pin = |snapshot: &omnigraph::db::Snapshot, key: &str| {
        snapshot.dataset(key).unwrap().published_dataset_version
    };
    let snapshot_before = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    let commits_before = db.list_commits(Some("main")).await.unwrap().len();

    let report = {
        let _failpoint = catalog::OPTIMIZE_BEFORE_INDEX_LINK.fire_always();
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .unwrap()
    };
    assert!(report.graph_commit_id.is_some(), "{report:?}");
    assert_eq!(
        db.list_commits(Some("main")).await.unwrap().len(),
        commits_before + 1,
        "the rewrites publish in one commit"
    );
    let snapshot_after = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    for key in ["node:Company", "node:Person"] {
        let stat = report
            .datasets
            .iter()
            .find(|stat| stat.type_key == key)
            .unwrap();
        assert_eq!(
            stat.outcome,
            omnigraph::db::TableOptimizeOutcome::Optimized,
            "{stat:?}"
        );
        assert!(stat.fragments_removed > 1, "{key} was compacted: {stat:?}");
        assert!(stat.failure.is_none(), "{stat:?}");
        let index_failure = stat
            .index_failure
            .as_ref()
            .unwrap_or_else(|| panic!("{key} reports its index link's failure: {stat:?}"));
        assert_eq!(
            index_failure.completion_evidence(),
            Some(omnigraph::error::CompletionEvidence::Unpublished),
            "{index_failure}"
        );
        assert!(
            index_failure
                .to_string()
                .contains("optimize.before_index_link"),
            "{index_failure}"
        );
        assert_eq!(
            stat.reason(),
            Some("index_failed"),
            "{key}: the outcome carries the typed reason: {stat:?}"
        );
        assert_eq!(
            pin(&snapshot_after, key),
            pin(&snapshot_before, key) + 1,
            "{key}: the rewrite is the one link published"
        );
        let table = helpers::open_pinned_dataset_for_test(&db, "main", key).await;
        assert_eq!(table.get_fragments().len(), 1, "{key} is compacted");
        assert!(
            table.load_indices().await.unwrap().iter().all(|index| {
                index
                    .fragment_bitmap
                    .as_ref()
                    .is_none_or(|bitmap| bitmap.is_empty())
            }),
            "{key}: no index was built"
        );
    }
    // A table with no rewrite has nothing to publish without its index link:
    // that failure is the table's.
    for stat in report
        .datasets
        .iter()
        .filter(|stat| !stat.type_key.starts_with("node:"))
    {
        assert!(stat.index_failure.is_none(), "{stat:?}");
        assert_eq!(stat.reason(), None, "{stat:?}");
        assert!(!stat.committed(), "{stat:?}");
    }
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 4);
    assert_eq!(helpers::count_rows(&db, "node:Company").await, 4);

    // Only the index build remains. Even when its subsequent coverage read
    // fails, the published pin must include that build.
    let request =
        || omnigraph::db::OptimizeRequest::default().with_datasets(["node:Company", "node:Person"]);
    let retry = {
        let _failpoint = catalog::FULL_TEXT_COVERAGE_READ.fire_always();
        db.optimize_as(None, request()).await.unwrap()
    };
    assert!(retry.graph_commit_id.is_some(), "{retry:?}");
    let built = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    for key in ["node:Company", "node:Person"] {
        let stat = retry
            .datasets
            .iter()
            .find(|stat| stat.type_key == key)
            .unwrap();
        assert!(stat.committed(), "{stat:?}");
        assert_eq!(stat.fragments_removed, 0, "{key}: nothing left to compact");
        assert_eq!(pin(&built, key), pin(&snapshot_after, key) + 1);
        assert_eq!(stat.reason(), Some("index_failed"), "{stat:?}");
        assert!(
            stat.index_failure
                .as_ref()
                .unwrap()
                .to_string()
                .contains("index.full_text_coverage_read"),
            "{stat:?}"
        );
        let table = helpers::open_pinned_dataset_for_test(&db, "main", key).await;
        assert!(
            table.load_indices().await.unwrap().iter().any(|index| {
                index
                    .fragment_bitmap
                    .as_ref()
                    .is_some_and(|bitmap| !bitmap.is_empty())
            }),
            "{key}: its declared indexes are built"
        );
    }
    let healthy = db.optimize_as(None, request()).await.unwrap();
    assert!(
        healthy.graph_commit_id.is_none(),
        "index build repeated: {healthy:?}"
    );
    assert!(
        healthy
            .datasets
            .iter()
            .all(|stat| stat.outcome == omnigraph::db::TableOptimizeOutcome::Unchanged)
    );
}

/// A cancellation while a table's staging is under way publishes nothing:
/// every staged and unstarted table is deferred as cancelled, no pin moves,
/// and the next run publishes both tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(optimize)]
async fn optimize_cancelled_mid_run_publishes_nothing_and_the_next_run_does() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    seed_two_productive_optimize_tables(&uri).await;
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let commits_before = db.list_commits(Some("main")).await.unwrap().len();

    let cancellation = omnigraph::db::OptimizeCancellation::new();
    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::OPTIMIZE_BEFORE_COMPACT);
    let run = {
        let uri = uri.clone();
        let cancellation = cancellation.clone();
        tokio::spawn(async move {
            let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
            db.optimize_as(
                None,
                omnigraph::db::OptimizeRequest::default().with_cancellation(cancellation),
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    cancellation.cancel();
    rendezvous.release();
    let report = tokio::time::timeout(std::time::Duration::from_secs(20), run)
        .await
        .expect("optimize task hung")
        .unwrap()
        .unwrap();
    assert_eq!(
        report.cancellation,
        omnigraph::db::RunCancellation::Cancelled
    );
    assert_eq!(report.graph_commit_id, None, "{report:?}");
    for key in ["node:Company", "node:Person"] {
        let stat = report
            .datasets
            .iter()
            .find(|stat| stat.type_key == key)
            .unwrap();
        assert_eq!(
            stat.outcome,
            omnigraph::db::TableOptimizeOutcome::Deferred(omnigraph::db::DeferReason::Cancelled),
            "{stat:?}"
        );
    }
    assert!(report.datasets.iter().all(|stat| !stat.committed()));
    assert_eq!(
        db.list_commits(Some("main")).await.unwrap().len(),
        commits_before,
        "a cancelled run publishes nothing"
    );

    let next = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    assert_eq!(
        next.datasets.iter().filter(|stat| stat.committed()).count(),
        2,
        "{next:?}"
    );
}

/// A run cancelled while it is queued for main's writer gates behind a
/// writer that holds them returns without them: it publishes nothing,
/// reports every table cancelled and leaves the writer to commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[serial]
#[serial(optimize)]
async fn optimize_cancelled_while_queued_for_the_gates_returns_without_them() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    seed_optimize_race_graph(&dir).await;
    let db = Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));

    let under_gates =
        helpers::failpoint::ParkedCrossings::new(&catalog::MUTATION_POST_TABLE_COMMIT, &[1]);
    let holder = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            mutate_main(
                &db,
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "holder")], &[("$age", 2)]),
            )
            .await
        })
    };
    under_gates.wait_until_reached(1).await;
    let commits_before = db.list_commits(Some("main")).await.unwrap().len();

    // Counted from here, the only branch-gate wait is the run's.
    let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _wait_observer = {
        let waits = Arc::clone(&waits);
        catalog::GATE_BRANCH_ACQUIRE.observe(move || {
            waits.fetch_add(1, Ordering::SeqCst);
        })
    };
    let cancellation = omnigraph::db::OptimizeCancellation::new();
    let run = {
        let db = Arc::clone(&db);
        let request = omnigraph::db::OptimizeRequest::default()
            .with_authority(omnigraph::db::AuthorityCapture::UnderGates)
            .with_cancellation(cancellation.clone());
        tokio::spawn(async move { db.optimize_as(None, request).await })
    };
    for _ in 0..400 {
        if waits.load(Ordering::SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(
        waits.load(Ordering::SeqCst),
        1,
        "the run queued for the gates"
    );
    cancellation.cancel();
    let report = tokio::time::timeout(std::time::Duration::from_secs(5), run)
        .await
        .expect("a run cancelled while queued returns while a writer holds the gates")
        .unwrap()
        .unwrap();
    assert_eq!(
        report.cancellation,
        omnigraph::db::RunCancellation::Cancelled
    );
    assert!(report.graph_commit_id.is_none());
    assert_eq!(report.gate_hold, std::time::Duration::ZERO);
    assert!(!report.datasets.is_empty());
    for stat in &report.datasets {
        assert_eq!(
            stat.outcome,
            omnigraph::db::TableOptimizeOutcome::Deferred(omnigraph::db::DeferReason::Cancelled),
            "{stat:?}"
        );
    }

    under_gates.release(1);
    holder.await.unwrap().expect("the gate holder commits");
    assert_eq!(
        db.list_commits(Some("main")).await.unwrap().len(),
        commits_before + 1,
        "the write, and no optimize publication"
    );
}

/// A cancellation that arrives while the adjacency-artifact refresh reads the
/// edge tables, after the publication, abandons the refresh: no write is
/// issued and the run reports the cancellation as arriving late (RFC 1.8,
/// 3.4). Before the fix the refresh took no cancellation, ran to its end and
/// wrote the artifact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(optimize)]
async fn optimize_cancelled_during_the_artifact_scan_writes_no_artifact() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    drop(helpers::init_and_load(&dir).await);
    let artifact = dir.path().join("__graph_index").join("csr-current.bin");
    let _ = std::fs::remove_file(&artifact);

    let cancellation = omnigraph::db::OptimizeCancellation::new();
    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::OPTIMIZE_ARTIFACT_SCAN);
    let run = {
        let uri = uri.clone();
        let cancellation = cancellation.clone();
        tokio::spawn(async move {
            let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
            db.optimize_as(
                None,
                omnigraph::db::OptimizeRequest::default().with_cancellation(cancellation),
            )
            .await
        })
    };
    rendezvous.wait_until_reached().await;
    cancellation.cancel();
    rendezvous.release();
    let report = tokio::time::timeout(std::time::Duration::from_secs(30), run)
        .await
        .expect("optimize task hung")
        .unwrap()
        .unwrap();
    assert_eq!(
        report.artifact,
        omnigraph::db::ArtifactRefresh::Skipped(omnigraph::db::ArtifactSkip::Cancelled),
        "{report:?}"
    );
    assert_eq!(
        report.cancellation,
        omnigraph::db::RunCancellation::ArrivedLate,
        "{report:?}"
    );
    assert!(!artifact.exists(), "a cancelled refresh writes no artifact");
}

/// A graph with one `Knows` edge from `Walker` to `Alice`, and a CSR-pinned
/// reader over it whose graph index cache is empty: the artifact is absent,
/// so the first traversal scans the edge table.
async fn cold_csr_reader(dir: &tempfile::TempDir) -> Session {
    let writer = init_and_load(dir).await;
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
    drop(writer);
    let reader = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    helpers::with_traversal(&reader, helpers::Traversal::Csr)
}

/// Traversals that miss the graph index cache together run one scan build and
/// share its index. The first build is held at its seam until every reader
/// has missed the cache, so all of them are behind the build gate when it
/// resumes. Before the gate covered the scan build, each reader scanned the
/// edge tables and built its own copy, and all but one were dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial]
async fn concurrent_cold_traversals_build_the_adjacency_once_issue_1539() {
    const READERS: usize = 8;
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let reader = Arc::new(cold_csr_reader(&dir).await);

    let queued = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _queued_observer = {
        let queued = Arc::clone(&queued);
        catalog::GRAPH_INDEX_BUILD_QUEUED.observe(move || {
            queued.fetch_add(1, Ordering::SeqCst);
        })
    };
    let build = helpers::failpoint::Rendezvous::park_first(&catalog::GRAPH_INDEX_SCAN_BUILD);
    let builds = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let runs: Vec<_> = (0..READERS)
        .map(|_| {
            let reader = Arc::clone(&reader);
            let probes = QueryIoProbes {
                graph_build_count: Arc::clone(&builds),
                ..Default::default()
            };
            tokio::spawn(with_query_io_probes(probes, async move {
                reader
                    .query(
                        ReadTarget::branch("main"),
                        TEST_QUERIES,
                        "friends_of",
                        &params(&[("$name", "Walker")]),
                    )
                    .await
            }))
        })
        .collect();

    build.wait_until_reached().await;
    for _ in 0..2400 {
        if queued.load(Ordering::SeqCst) == READERS {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(
        queued.load(Ordering::SeqCst),
        READERS,
        "every reader missed the cache while the first build was held"
    );
    build.release();

    for run in runs {
        let friends = tokio::time::timeout(std::time::Duration::from_secs(30), run)
            .await
            .expect("a reader hung behind the build gate")
            .unwrap()
            .unwrap();
        assert_eq!(helpers::first_column_sorted(&friends), vec!["Alice"]);
    }
    assert_eq!(
        builds.load(Ordering::SeqCst),
        1,
        "{READERS} readers that missed the cache together scan the edge tables once"
    );
}

/// A scan build that fails fails its own query only: the gate passes on,
/// nothing is cached for the key, and the next traversal builds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_failed_adjacency_build_releases_the_gate_and_caches_nothing() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let reader = cold_csr_reader(&dir).await;
    let walker = params(&[("$name", "Walker")]);
    let friends_of_walker = || {
        reader.query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "friends_of",
            &walker,
        )
    };

    let failed = {
        let _failure = catalog::GRAPH_INDEX_SCAN_BUILD.fail_once_at(1);
        friends_of_walker().await.unwrap_err()
    };
    assert!(
        failed
            .to_string()
            .contains("injected failpoint triggered: runtime_cache.graph_index_scan_build"),
        "{failed}"
    );

    let builds = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let probes = QueryIoProbes {
        graph_build_count: Arc::clone(&builds),
        ..Default::default()
    };
    let friends = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        with_query_io_probes(probes, friends_of_walker()),
    )
    .await
    .expect("the failed build kept the gate")
    .unwrap();
    assert_eq!(helpers::first_column_sorted(&friends), vec!["Alice"]);
    assert_eq!(
        builds.load(Ordering::SeqCst),
        1,
        "the failed build cached nothing, so the next traversal builds"
    );
}

/// While one table's rewrite is in flight, the planner runs `planning` tables
/// ahead into the ready queue. When those are no-ops, their turns stage
/// nothing and drain the queue; the pipeline must then plan the rest of the
/// catalog instead of ending. Before the fix it ended there and reported the
/// unplanned tail `deferred(gate_hold_limit)` with no `resume_at`, though no
/// gate hold was set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(optimize)]
async fn optimize_plans_the_whole_catalog_when_no_op_turns_drain_beside_a_rewrite() {
    let _scenario = FailScenario::setup();
    let mut schema = String::new();
    for n in 0..12 {
        schema += &format!("node T{n:02} {{\n    k: String @key\n}}\n");
    }
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, &schema).await.unwrap());
    for n in 0..12 {
        let row = format!(r#"{{"type": "T{n:02}", "data": {{"k": "a"}}}}"#);
        db.load_jsonl(&row, LoadMode::Replace).await.unwrap();
    }
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    for planning in [1usize, 2, 8] {
        // Three small fragments on the first table only: its rewrite is the
        // run's one productive turn, parked until the planner ran ahead.
        for i in 0..3 {
            let row = format!(r#"{{"type": "T00", "data": {{"k": "p{planning}x{i}"}}}}"#);
            db.load_jsonl(&row, LoadMode::Replace).await.unwrap();
        }
        let rendezvous =
            helpers::failpoint::Rendezvous::park_first(&catalog::OPTIMIZE_BEFORE_COMPACT);
        let run = {
            let uri = uri.clone();
            tokio::spawn(async move {
                let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
                db.optimize_as(
                    None,
                    omnigraph::db::OptimizeRequest::default()
                        .with_concurrency(omnigraph::db::OptimizeConcurrency::new(planning, 1)),
                )
                .await
            })
        };
        rendezvous.wait_until_reached().await;
        // Let the planner fill its ready queue with the no-op tables. No seam
        // marks a filled queue, so this waits a fixed time: on a host slower
        // than that the test passes without reproducing the early exit (a
        // false green, never a false red).
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        rendezvous.release();
        let report = tokio::time::timeout(std::time::Duration::from_secs(30), run)
            .await
            .expect("optimize task hung")
            .unwrap()
            .unwrap();
        assert_eq!(report.datasets.len(), 12, "{report:?}");
        let deferred = report
            .datasets
            .iter()
            .filter(|stat| {
                matches!(
                    stat.outcome,
                    omnigraph::db::TableOptimizeOutcome::Deferred(_)
                )
            })
            .map(|stat| stat.type_key.clone())
            .collect::<Vec<_>>();
        assert!(
            deferred.is_empty(),
            "planning {planning}: no bound was set, yet {deferred:?} were deferred"
        );
        assert_eq!(report.resume_at, None, "planning {planning}");
        assert_eq!(
            report.datasets[0].outcome,
            omnigraph::db::TableOptimizeOutcome::Optimized,
            "planning {planning}: {report:?}"
        );
    }
}

/// Optimize captures a complete authority token before entering any writer
/// gate, then revalidates it after schema -> main -> table (`optimize.rs`, the
/// comment above `open_write_txn`). That revalidation is the only thing that
/// stops a maintenance run from planning against a graph that moved while it
/// waited — v6 had no such check, it used a bare fresh snapshot.
///
/// The token carried in `admission_txn` is the authority proof and the source
/// of the recovery sidecar's `RecoveryAuthorityToken`. Removing it would
/// silently downgrade optimize and cleanup from
/// reject-on-authority-drift to read-whatever-is-fresh.
async fn seed_optimize_race_graph(dir: &tempfile::TempDir) {
    let seed = helpers::init_and_load(dir).await;
    // Leave real compaction work behind so a missing barrier advances Person
    // instead of accidentally passing because Optimize was a no-op.
    helpers::commit_many(&seed, 4).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
#[serial(optimize)]
async fn optimize_refuses_when_graph_authority_moves_before_its_gates() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    seed_optimize_race_graph(&dir).await;

    let optimize_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let writer_db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let person_uri = node_table_uri(optimize_db.as_ref(), "Person").await;
    let graph_head_before = branch_head_commit_id(dir.path(), "main").await.unwrap();

    // Park Optimize with its authority token captured but no gate held.
    let rendezvous = helpers::failpoint::Rendezvous::park_first(
        &catalog::OPTIMIZE_POST_AUTHORITY_CAPTURE_PRE_GATES,
    );
    let optimize_task_db = std::sync::Arc::clone(&optimize_db);
    let optimize = tokio::spawn(async move {
        optimize_task_db
            .optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
    });
    rendezvous.wait_until_reached().await;

    // Advance the graph head underneath it with an ordinary committed write, so
    // Optimize's captured token is now stale in `graph_head`.
    mutate_main(
        &writer_db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "authority-mover")], &[("$age", 41)]),
    )
    .await
    .expect("the concurrent write must commit while Optimize waits");
    let graph_head_after = branch_head_commit_id(dir.path(), "main").await.unwrap();
    assert_ne!(
        graph_head_before, graph_head_after,
        "the fixture must actually move the graph head, or this test is vacuous",
    );
    // Baseline taken AFTER the concurrent write: that write legitimately moves
    // Person. What must not move it again is Optimize.
    let person_head_after_write = lance::Dataset::open(&person_uri)
        .await
        .unwrap()
        .version()
        .version;

    rendezvous.release();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(20), optimize)
        .await
        .expect("Optimize task hung after releasing the authority-capture rendezvous")
        .unwrap();
    drop(rendezvous);

    let error = outcome.expect_err(
        "Optimize must refuse a token whose graph head moved before it acquired its gates",
    );
    assert_eq!(
        error.completion_evidence(),
        Some(CompletionEvidence::BeforeEffect),
        "a refusal at authority revalidation happens before any effect: {error}"
    );
    let rendered = error.to_string();
    assert!(
        rendered.contains("read set")
            || rendered.contains("graph_head")
            || rendered.contains("changed"),
        "expected an authority-drift refusal, got: {rendered}",
    );

    assert_eq!(
        lance::Dataset::open(&person_uri)
            .await
            .unwrap()
            .version()
            .version,
        person_head_after_write,
        "the refusal must land before any physical maintenance effect",
    );
    let recovery_dir = dir.path().join("__recovery");
    let sidecars: Vec<_> = std::fs::read_dir(&recovery_dir)
        .map(|entries| entries.filter_map(|entry| entry.ok()).collect())
        .unwrap_or_default();
    assert!(
        sidecars.is_empty(),
        "a pre-effect authority refusal must leave no Optimize sidecar: {sidecars:?}",
    );
}

/// The served path asks for its authority under the gates
/// (`AuthorityCapture::UnderGates`): writers in the same process move main
/// while a run waits for its gates, and none can move it while they are held,
/// so the run captures again there instead of refusing, and publishes on the
/// moved head.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
#[serial(optimize)]
async fn optimize_captures_its_authority_under_the_gates_when_asked() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    seed_optimize_race_graph(&dir).await;

    let optimize_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let writer_db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let person_uri = node_table_uri(optimize_db.as_ref(), "Person").await;
    let graph_head_before = branch_head_commit_id(dir.path(), "main").await.unwrap();

    let rendezvous = helpers::failpoint::Rendezvous::park_first(
        &catalog::OPTIMIZE_POST_AUTHORITY_CAPTURE_PRE_GATES,
    );
    let optimize_task_db = std::sync::Arc::clone(&optimize_db);
    let optimize = tokio::spawn(async move {
        optimize_task_db
            .optimize_as(
                None,
                omnigraph::db::OptimizeRequest::default()
                    .with_authority(omnigraph::db::AuthorityCapture::UnderGates),
            )
            .await
    });
    rendezvous.wait_until_reached().await;

    mutate_main(
        &writer_db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "authority-mover")], &[("$age", 41)]),
    )
    .await
    .expect("the concurrent write must commit while Optimize waits");
    let graph_head_after = branch_head_commit_id(dir.path(), "main").await.unwrap();
    assert_ne!(
        graph_head_before, graph_head_after,
        "the fixture must actually move the graph head, or this test is vacuous",
    );
    let person_head_after_write = lance::Dataset::open(&person_uri)
        .await
        .unwrap()
        .version()
        .version;
    let person_rows_after_write = helpers::count_rows(&writer_db, "node:Person").await;

    rendezvous.release();
    let report = tokio::time::timeout(std::time::Duration::from_secs(20), optimize)
        .await
        .expect("Optimize task hung after releasing the authority-capture rendezvous")
        .unwrap()
        .expect("a run capturing under its gates publishes on the moved head");
    drop(rendezvous);

    assert_eq!(
        report.input_commit.as_deref(),
        Some(graph_head_after.as_str()),
        "the capture under the gates is the attempt's authority: {report:?}"
    );
    assert!(
        report.datasets.iter().any(|stat| stat.committed()),
        "the seeded compaction work must publish: {report:?}"
    );
    assert_eq!(
        report.graph_commit_id.as_deref(),
        Some(
            branch_head_commit_id(dir.path(), "main")
                .await
                .unwrap()
                .as_str()
        ),
        "the run's commit is main's head"
    );
    // Every table write is a detached commit, so Person's linear HEAD never
    // moves; the rewrite shows in the report and in main's new head.
    assert_eq!(
        lance::Dataset::open(&person_uri)
            .await
            .unwrap()
            .version()
            .version,
        person_head_after_write,
        "a table's linear HEAD stays where it was",
    );
    assert!(
        report
            .datasets
            .iter()
            .any(|stat| stat.type_key == "node:Person" && stat.committed()),
        "Person was rewritten on top of the concurrent write: {report:?}",
    );
    // The rewrite planned under the new capture keeps the row that moved
    // main: a plan from the old capture would have dropped it.
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows(&fresh, "node:Person").await,
        person_rows_after_write,
        "the concurrent insert survives the rewrite",
    );
    let recovery_dir = dir.path().join("__recovery");
    let sidecars: Vec<_> = std::fs::read_dir(&recovery_dir)
        .map(|entries| entries.filter_map(|entry| entry.ok()).collect())
        .unwrap_or_default();
    assert!(sidecars.is_empty(), "no Optimize sidecar: {sidecars:?}");
}

/// Optimize retains main's branch gate after its final recovery relist and
/// through its effects. A Company insert started while productive Person
/// compaction is paused must therefore wait despite sharing no table gate, then
/// commit after Optimize releases the branch-wide legacy-adapter envelope.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(optimize)]
async fn optimize_holds_main_gate_through_disjoint_table_effects() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    {
        let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
        for (name, age) in [("alice", 30), ("bob", 31), ("carol", 32), ("dave", 33)] {
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", name)], &[("$age", age)]),
            )
            .await
            .unwrap();
        }
    }

    let db_b = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));

    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::OPTIMIZE_BEFORE_COMPACT);

    let uri_opt = uri.clone();
    let optimize = tokio::spawn(async move {
        let db = helpers::session(Omnigraph::open(&uri_opt).await.unwrap());
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
    });
    rendezvous.wait_until_reached().await;

    let writer_db = std::sync::Arc::clone(&db_b);
    let writer = tokio::spawn(async move {
        writer_db
            .mutate(
                "main",
                OCC_DISJOINT_MUTATIONS,
                "insert_company",
                &params(&[("$name", "QueuedCo")]),
            )
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !writer.is_finished(),
        "table-disjoint main writer must wait for Optimize's branch-gate lifetime"
    );

    rendezvous.release();
    let result = tokio::time::timeout(std::time::Duration::from_secs(20), optimize)
        .await
        .expect("optimize task hung")
        .unwrap();
    result.expect("optimize must finish before the queued disjoint main writer");
    writer
        .await
        .expect("writer task panicked")
        .expect("queued Company insert must resume after Optimize");

    // No lost work on either table; graph remains re-optimizable.
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows(&db, "node:Person").await,
        4,
        "Person compaction must preserve every seed row",
    );
    assert_eq!(
        helpers::count_rows(&db, "node:Company").await,
        1,
        "queued table-disjoint Company insert must persist",
    );
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .expect("graph must remain healthy / re-optimizable");
}

/// Same as the insert cell, for a strict delete. The second handle waits for
/// optimize; Optimize's publication then moved the graph head the delete was
/// prepared against (ADR 0067: Optimize is an ordinary publication, not a
/// recovery barrier), so the delete prepares again and lands on the compacted
/// pins, preserving the deletion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(optimize)]
async fn optimize_serializes_concurrent_delete_across_handles() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    {
        let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
        for (name, age) in [("alice", 30), ("bob", 31), ("carol", 32), ("dave", 33)] {
            db.mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", name)], &[("$age", age)]),
            )
            .await
            .unwrap();
        }
    }

    let db_b = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));

    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::OPTIMIZE_BEFORE_COMPACT);

    let uri_opt = uri.clone();
    let optimize = tokio::spawn(async move {
        let db = helpers::session(Omnigraph::open(&uri_opt).await.unwrap());
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
    });
    rendezvous.wait_until_reached().await;

    let writer_db = std::sync::Arc::clone(&db_b);
    let writer = tokio::spawn(async move {
        writer_db
            .mutate(
                "main",
                MUTATION_QUERIES,
                "remove_person",
                &mixed_params(&[("$name", "alice")], &[]),
            )
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !writer.is_finished(),
        "same-root delete must wait for optimize's branch-gate lifetime"
    );

    rendezvous.release();
    let result = tokio::time::timeout(std::time::Duration::from_secs(20), optimize)
        .await
        .expect("optimize task hung")
        .unwrap();
    result.expect("optimize must finish before the queued delete");
    writer
        .await
        .expect("writer task panicked")
        .expect("a delete prepared before Optimize published lands on the compacted pins");

    // No lost write: alice's delete persisted (3 rows); graph remains re-optimizable.
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows(&db, "node:Person").await,
        3,
        "the concurrent delete must persist (alice removed)",
    );
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .expect("graph must remain healthy / re-optimizable");
}

#[tokio::test]
#[serial(branch_merge_first_touch)]
async fn branch_merge_pointer_keeps_an_unregistered_target_ref() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    db.mutate(
        "source",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "orphan-window-row")], &[("$age", 38)]),
    )
    .await
    .unwrap();
    let person_uri = node_table_uri(&db, "Person").await;
    let target_native = helpers::graph_native_ref(&uri, "target").await;
    let mut person = lance::Dataset::open(&person_uri).await.unwrap();
    let orphan_version = person.version().version;
    // forbidden-api-allow: test synthesizes an unregistered target ref from an older main version.
    person
        .create_branch(&target_native, orphan_version, None)
        .await
        .unwrap();
    let orphan_identifier = person
        .checkout_branch(&target_native)
        .await
        .unwrap()
        .branch_identifier()
        .await
        .unwrap();
    drop(person);

    let source_before = helpers::snapshot_branch(&db, "source").await.unwrap();
    let source_entry = source_before.dataset("node:Person").unwrap();
    let target_before = helpers::snapshot_branch(&db, "target").await.unwrap();
    assert!(
        source_entry.native_dataset_branch.is_none()
            && target_before
                .dataset("node:Person")
                .unwrap()
                .native_dataset_branch
                .is_none(),
        "branch writes never fork: both keep main's registration"
    );
    let source_pin = pinned_version(&db, "source", "node:Person").await;
    assert_ne!(
        source_pin,
        pinned_version(&db, "target", "node:Person").await,
        "the source's write is its own detached pin"
    );
    assert_eq!(
        db.branch_merge("source", "target").await.unwrap().outcome,
        omnigraph::db::MergeOutcome::FastForward
    );
    assert!(helpers::recovery::sidecar_operation_ids(dir.path()).is_empty());
    drop(db);
    let recovered = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let target_after = helpers::snapshot_branch(&recovered, "target")
        .await
        .unwrap();
    let target_entry = target_after.dataset("node:Person").unwrap();
    assert_eq!(
        target_entry.native_dataset_branch,
        source_entry.native_dataset_branch
    );
    assert_eq!(
        target_entry.published_dataset_version,
        source_entry.published_dataset_version
    );
    assert_eq!(
        pinned_version(&recovered, "target", "node:Person").await,
        source_pin,
        "the target takes the source's detached pin"
    );
    let person = lance::Dataset::open(&person_uri).await.unwrap();
    assert_eq!(
        person
            .checkout_branch(&target_native)
            .await
            .unwrap()
            .branch_identifier()
            .await
            .unwrap(),
        orphan_identifier
    );
    assert_eq!(
        helpers::count_rows_branch(&recovered, "target", "node:Person").await,
        helpers::count_rows_branch(&recovered, "source", "node:Person").await
    );
}

#[tokio::test]
#[serial(branch_merge_first_touch)]
async fn branch_merge_pointer_failure_retries_without_sidecar() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    let main_rows = helpers::count_rows(&db, "node:Person").await;
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    db.mutate(
        "source",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "confirmed-ref-row")], &[("$age", 38)]),
    )
    .await
    .unwrap();

    let person_uri = node_table_uri(&db, "Person").await;
    let target_native = helpers::graph_native_ref(&uri, "target").await;
    let mut person = lance::Dataset::open(&person_uri).await.unwrap();
    let orphan_version = person.version().version;
    // forbidden-api-allow: test synthesizes an unregistered target ref from an older main version.
    person
        .create_branch(&target_native, orphan_version, None)
        .await
        .unwrap();
    let orphan = person.checkout_branch(&target_native).await.unwrap();
    let orphan_identifier = orphan.branch_identifier().await.unwrap();
    drop(orphan);
    drop(person);
    assert!(helpers::recovery::sidecar_operation_ids(dir.path()).is_empty());

    let source_before = helpers::snapshot_branch(&db, "source").await.unwrap();
    let source_entry = source_before.dataset("node:Person").unwrap();
    let target_before = helpers::snapshot_branch(&db, "target").await.unwrap();
    {
        let _failpoint = catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT.fire_always();
        let error = db.branch_merge("source", "target").await.unwrap_err();
        assert!(
            !matches!(error, OmniError::RecoveryRequired { .. }),
            "a pointer-only failure has no table effect to recover"
        );
    }
    let still_target = helpers::snapshot_branch(&db, "target").await.unwrap();
    assert_eq!(
        still_target
            .dataset("node:Person")
            .unwrap()
            .native_dataset_branch,
        target_before
            .dataset("node:Person")
            .unwrap()
            .native_dataset_branch
    );
    assert_eq!(
        still_target
            .dataset("node:Person")
            .unwrap()
            .published_dataset_version,
        target_before
            .dataset("node:Person")
            .unwrap()
            .published_dataset_version
    );
    assert!(helpers::recovery::sidecar_operation_ids(dir.path()).is_empty());
    assert_eq!(
        db.branch_merge("source", "target").await.unwrap().outcome,
        omnigraph::db::MergeOutcome::FastForward
    );
    assert!(helpers::recovery::sidecar_operation_ids(dir.path()).is_empty());
    drop(db);
    let recovered = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let target_after = helpers::snapshot_branch(&recovered, "target")
        .await
        .unwrap();
    let target_entry = target_after.dataset("node:Person").unwrap();
    assert_eq!(
        target_entry.native_dataset_branch,
        source_entry.native_dataset_branch
    );
    assert_eq!(
        target_entry.published_dataset_version,
        source_entry.published_dataset_version
    );
    let person = lance::Dataset::open(&person_uri).await.unwrap();
    assert_eq!(
        person
            .checkout_branch(&target_native)
            .await
            .unwrap()
            .branch_identifier()
            .await
            .unwrap(),
        orphan_identifier
    );
    assert_eq!(
        helpers::count_rows_branch(&recovered, "target", "node:Person").await,
        helpers::count_rows_branch(&recovered, "source", "node:Person").await
    );
    assert_eq!(
        helpers::count_rows_branch(&recovered, "target", "node:Person").await,
        main_rows + 1
    );
}

/// Build an `AdoptWithDelta` merge whose insert delta is one row larger than
/// the keyed adapter's 8,192-row chunk. The source uses two ordinary capped
/// loads so this fixture does not bypass the public write limit it is testing.
async fn setup_branch_merge_multichunk_adopt(dir: &tempfile::TempDir) -> (String, String, u64) {
    const CHUNK_ROWS: usize = 8192;

    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, RFC023_KEY_SCHEMA).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"base","score":0}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    db.branch_create("feature").await.unwrap();

    let mut first_chunk = String::with_capacity(CHUNK_ROWS * 70);
    for row in 0..CHUNK_ROWS {
        first_chunk.push_str(&format!(
            "{{\"type\":\"Person\",\"data\":{{\"name\":\"merge-row-{row}\",\"score\":1}}}}\n"
        ));
    }
    db.load("feature", &first_chunk, LoadMode::Append)
        .await
        .unwrap();
    db.load(
        "feature",
        r#"{"type":"Person","data":{"name":"merge-row-8192","score":1}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    assert_eq!(
        helpers::count_rows_branch(&db, "feature", "node:Person").await,
        CHUNK_ROWS + 2
    );

    let snapshot = helpers::snapshot_main(&db).await.unwrap();
    let expected_version = snapshot
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    let person_uri = node_table_uri(&db, "Person").await;
    drop(db);
    (uri, person_uri, expected_version)
}

/// Build an `AdoptWithDelta` merge whose source removes 8,193 rows. The delete
/// set therefore becomes two row-bounded filters and two exact recovery-owned
/// transactions; the one retained row proves a partial prefix never leaks.
async fn setup_branch_merge_multichunk_delete(dir: &tempfile::TempDir) -> (String, String, u64) {
    const CHUNK_ROWS: usize = 8192;
    const DELETE_QUERY: &str = r#"
query remove_scored() {
    delete Person where score = 1
}
"#;

    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, RFC023_KEY_SCHEMA).await.unwrap());
    let mut first_chunk = String::with_capacity(CHUNK_ROWS * 70);
    for row in 0..CHUNK_ROWS {
        first_chunk.push_str(&format!(
            "{{\"type\":\"Person\",\"data\":{{\"name\":\"delete-row-{row}\",\"score\":1}}}}\n"
        ));
    }
    db.load("main", &first_chunk, LoadMode::Append)
        .await
        .unwrap();
    db.load(
        "main",
        "{\"type\":\"Person\",\"data\":{\"name\":\"delete-row-8192\",\"score\":1}}\n\
         {\"type\":\"Person\",\"data\":{\"name\":\"keep\",\"score\":0}}",
        LoadMode::Append,
    )
    .await
    .unwrap();
    db.branch_create("feature").await.unwrap();
    db.mutate("feature", DELETE_QUERY, "remove_scored", &params(&[]))
        .await
        .unwrap();
    assert_eq!(
        helpers::count_rows_branch(&db, "feature", "node:Person").await,
        1
    );

    let snapshot = helpers::snapshot_main(&db).await.unwrap();
    let expected_version = snapshot
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    let person_uri = node_table_uri(&db, "Person").await;
    drop(db);
    (uri, person_uri, expected_version)
}

/// Which branch-merge publish path a partial-Phase-B test exercises.
enum MergeScenario {
    /// main stays at base → the touched table is `AdoptWithDelta`
    /// (`publish_adopted_delta`: append → upsert → delete).
    Adopt,
    /// main advances past base → the touched table is `RewriteMerged`
    /// (`publish_rewritten_merge_table`: merge_insert → delete).
    Rewrite,
}

async fn sorted_person_names(db: &Omnigraph) -> Vec<String> {
    let mut names = collect_column_strings(&read_table(db, "node:Person").await, "name");
    names.sort();
    names
}

/// `ensure_indices` only writes a sidecar when at least one table
/// genuinely needs index work (per `needs_index_work_*` helpers in
/// `db/omnigraph/table_ops.rs`). When all tables are steady-state
/// (every declared index already built, or empty tables that the loop
/// skips), the sidecar is omitted entirely.
///
/// Test setup: RFC-022 leaves index materialization to the reconciler, so the
/// first `ensure_indices` after load builds Person's declared index. A second
/// call is then the steady-state no-work case: zero pins → no sidecar. The
/// failpoint still fires (it sits after the loops), so the call returns Err —
/// but no recovery state persists. Reopen is a clean no-op.
///
/// Staged-index failure before the gates is covered by
/// `ensure_indices_stage_btree_failure_leaves_existing_tables_writable`; this
/// test deliberately reaches the second, no-work reconciliation pass.
#[tokio::test]
#[serial]
async fn ensure_indices_phase_b_failure_does_not_leak_sidecar_when_no_work_needed() {
    use omnigraph::loader::LoadMode;

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    // Seed, then reconcile the index declaration once. RFC-022 writes publish
    // only their exact data effect; index construction is derived work.
    {
        let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
        db.load_jsonl(
            r#"{"type":"Person","data":{"name":"alice","age":30}}
{"type":"Person","data":{"name":"bob","age":25}}
"#,
            LoadMode::Append,
        )
        .await
        .unwrap();
        db.ensure_indices_as(None).await.unwrap();
    }

    // Setup: trigger the failpoint. Steady-state ensure_indices
    // produces zero sidecar pins (the helpers scope pins to tables
    // that genuinely need work); no sidecar is written. The failpoint
    // still fires, surfacing the Err.
    {
        let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
        let _failpoint = catalog::ENSURE_INDICES_POST_PHASE_B_PRE_MANIFEST_COMMIT.fire_always();
        let err = db.ensure_indices_as(None).await.unwrap_err();
        assert!(
            err.to_string().contains(
                "injected failpoint triggered: ensure_indices.post_phase_b_pre_manifest_commit"
            ),
            "unexpected error: {err}"
        );

        // KEY ASSERTION: no sidecar persists, because the helpers
        // scope pins to tables that genuinely need work. Steady-state
        // = no pins = no sidecar = no recovery state = zero open-time
        // overhead.
        let recovery_dir = dir.path().join("__recovery");
        let sidecars: Vec<_> = if recovery_dir.exists() {
            std::fs::read_dir(&recovery_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .collect()
        } else {
            Vec::new()
        };
        assert!(
            sidecars.is_empty(),
            "steady-state ensure_indices must not leave a sidecar; got {:?}",
            sidecars,
        );
    }

    // Recovery: reopen is a clean no-op (no sidecar to recover).
    let _db = helpers::session(Omnigraph::open(&uri).await.unwrap());

    let recovery_dir = dir.path().join("__recovery");
    if recovery_dir.exists() {
        let remaining: Vec<_> = std::fs::read_dir(&recovery_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .collect();
        assert!(
            remaining.is_empty(),
            "sidecar must remain deleted; remaining: {:?}",
            remaining,
        );
    }
    // No audit row expected — no sidecar was processed.
    let audit_dir = dir.path().join("_graph_commit_recoveries.lance");
    assert!(
        !audit_dir.exists(),
        "_graph_commit_recoveries.lance must NOT exist when no sidecar was processed"
    );
}

#[tokio::test]
#[serial]
async fn init_failpoint_after_coordinator_init_leaves_completed_store_intact() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let _failpoint = catalog::INIT_AFTER_COORDINATOR_INIT.fire_always();

    let err = match Omnigraph::init(&uri, helpers::TEST_SCHEMA).await {
        Ok(_) => panic!("expected Omnigraph::init to fail at the configured failpoint"),
        Err(e) => e,
    };
    let OmniError::InitializationCommitted {
        uri: error_uri,
        source,
    } = err
    else {
        panic!("post-commit validation failure must remain typed");
    };
    assert_eq!(error_uri, uri);
    let msg = source.to_string();
    assert!(
        msg.contains("injected failpoint triggered: init.after_coordinator_init"),
        "init error must surface the original cause, got: {msg}"
    );

    // The graph was durably complete before the failpoint fired; the schema
    // files must survive the failed init.
    for schema_file in ["_schema.pg", "_schema.ir.json", "__schema_state.json"] {
        assert!(
            !dir.path().join(schema_file).exists(),
            "{schema_file} is not part of a row-contract graph"
        );
    }

    // And the graph is not merely present but fully usable: it opens,
    // accepts a write, and serves a read.
    let db = helpers::session(
        Omnigraph::open(&uri)
            .await
            .expect("graph must open cleanly after a post-commit-point init failure"),
    );
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "post-commit-survivor")], &[("$age", 1)]),
    )
    .await
    .expect("graph must accept writes after a post-commit-point init failure");
    assert_eq!(count_rows(&db, "node:Person").await, 1);
}

// Error-return twin of `init_crash_after_manifest_create_leaves_openable_store`:
// an error injected just past the commit point must not trigger cleanup.
#[tokio::test]
#[serial]
async fn init_failpoint_post_manifest_create_leaves_completed_graph_intact() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let _failpoint = catalog::INIT_POST_MANIFEST_CREATE.fire_always();

    let err = match Omnigraph::init(&uri, helpers::TEST_SCHEMA).await {
        Ok(_) => panic!("expected Omnigraph::init to fail at the configured failpoint"),
        Err(e) => e,
    };
    let OmniError::InitializationCommitted {
        uri: error_uri,
        source,
    } = err
    else {
        panic!("post-commit read-back failure must remain typed");
    };
    assert_eq!(error_uri, uri);
    let msg = source.to_string();
    assert!(
        msg.contains("injected failpoint triggered: init.post_manifest_create"),
        "init error must surface the original cause, got: {msg}"
    );

    for schema_file in ["_schema.pg", "_schema.ir.json", "__schema_state.json"] {
        assert!(
            !dir.path().join(schema_file).exists(),
            "{schema_file} is not part of a row-contract graph"
        );
    }

    let db = helpers::session(
        Omnigraph::open(&uri)
            .await
            .expect("graph must open cleanly after a post-commit-point init failure"),
    );
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "post-commit-survivor")], &[("$age", 1)]),
    )
    .await
    .expect("graph must accept writes after a post-commit-point init failure");
    assert_eq!(count_rows(&db, "node:Person").await, 1);
}

#[tokio::test]
#[serial]
async fn init_manifest_create_lost_ack_recovers_exact_genesis() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let prepared = Omnigraph::prepare_graph_create(&uri, helpers::TEST_SCHEMA)
        .await
        .unwrap();
    let _lost_ack = catalog::INIT_MANIFEST_CREATE_POST_NATIVE.fire_always();

    let db = helpers::session(
        Omnigraph::apply_prepared_graph_create(&prepared)
            .await
            .expect("exact genesis probe must recover a lost Create acknowledgement"),
    );
    assert_eq!(
        Omnigraph::reconcile_prepared_graph_create(&prepared)
            .await
            .unwrap(),
        GraphCreateReconciliation::Created {
            graph_manifest_version: 1,
            contract: prepared.desired_contract().clone(),
        }
    );
    drop(db);
    for artifact in ["_schema.pg", "_schema.ir.json", "__schema_state.json"] {
        assert!(!dir.path().join(artifact).exists());
    }
    assert!(
        !dir.path().join("__init_claim.json").exists(),
        "exactly recovered initialization must release its transient claim"
    );
    let db = helpers::session(
        Omnigraph::open(&uri)
            .await
            .expect("an exactly recovered genesis must reopen through the ordinary path"),
    );
    let commits = db.list_commits(None).await.expect("list genesis commit");
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].graph_commit_id, prepared.graph_commit_id());
    assert!(commits[0].parent_commit_id.is_none());
    assert!(commits[0].actor_id.is_none());

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "lost-ack-survivor")], &[("$age", 1)]),
    )
    .await
    .expect("recovered graph must accept writes");
    assert_eq!(count_rows(&db, "node:Person").await, 1);
}

#[tokio::test]
#[serial]
async fn init_table_create_lost_ack_preserves_claim_and_schema() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let prepared = Omnigraph::prepare_graph_create(&uri, helpers::TEST_SCHEMA)
        .await
        .unwrap();
    let _lost_ack = catalog::INIT_TABLE_CREATE_POST_NATIVE.fire_always();

    let err = match Omnigraph::apply_prepared_graph_create(&prepared).await {
        Ok(_) => panic!("a table Create acknowledgement failure must not return success"),
        Err(err) => err,
    };
    let OmniError::InitializationIndeterminate {
        uri: error_uri,
        source,
        ..
    } = err
    else {
        panic!("a physical table Create outcome must remain indeterminate");
    };
    assert_eq!(error_uri, prepared.root());
    assert_eq!(
        Omnigraph::reconcile_prepared_graph_create(&prepared)
            .await
            .unwrap(),
        GraphCreateReconciliation::Unknown,
        "a partial table creation is never absent or safe to replay"
    );
    assert!(
        Omnigraph::apply_prepared_graph_create(&prepared)
            .await
            .is_err()
    );
    assert!(source.to_string().contains("init.table_create_post_native"));
    assert!(
        dir.path().join("__init_claim.json").exists(),
        "physical-init ambiguity must preserve __init_claim.json"
    );
    assert!(
        dir.path().join("nodes").exists() || dir.path().join("edges").exists(),
        "the injected error must follow a real durable table Create"
    );
    assert!(
        !dir.path().join("__manifest").exists(),
        "the table-Create test must fail before graph manifest creation"
    );
    drop(_lost_ack);
    let claim_path = dir.path().join("__init_claim.json");
    let claim = std::fs::read(&claim_path).unwrap();
    std::fs::write(&claim_path, br#"{"version":2,"prepared_digest":"foreign"}"#).unwrap();
    assert_eq!(
        Omnigraph::settle_prepared_graph_create_after_quiescence(&prepared)
            .await
            .unwrap(),
        GraphCreateReconciliation::Unknown,
        "a foreign init claim is never cleaned up",
    );
    assert!(dir.path().join("nodes").exists() || dir.path().join("edges").exists());
    std::fs::write(&claim_path, claim).unwrap();
    // Any native manifest is authoritative evidence, including a damaged or
    // foreign one. The settlement must refuse without deleting birth tables.
    let versions = dir.path().join("__manifest/_versions");
    std::fs::create_dir_all(&versions).unwrap();
    let foreign_manifest = versions.join("1.manifest");
    std::fs::write(&foreign_manifest, b"foreign publication evidence").unwrap();
    assert_eq!(
        Omnigraph::settle_prepared_graph_create_after_quiescence(&prepared)
            .await
            .unwrap(),
        GraphCreateReconciliation::Unknown,
    );
    assert!(foreign_manifest.exists());
    assert!(claim_path.exists());
    std::fs::remove_file(foreign_manifest).unwrap();
    let initial_table = std::fs::read_dir(dir.path().join("nodes"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let native_manifest = std::fs::read_dir(initial_table.join("_versions"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.extension()
                .is_some_and(|extension| extension == "manifest")
        })
        .unwrap();
    let native_bytes = std::fs::read(&native_manifest).unwrap();
    std::fs::write(&native_manifest, b"malformed native metadata").unwrap();
    let malformed = Omnigraph::settle_prepared_graph_create_after_quiescence(&prepared).await;
    assert!(matches!(
        malformed,
        Ok(GraphCreateReconciliation::Unknown) | Err(_)
    ));
    assert!(native_manifest.exists());
    assert!(claim_path.exists());
    std::fs::write(&native_manifest, native_bytes).unwrap();
    for artifact in [
        "tree/foreign/_versions/1.manifest",
        "_refs/tags/retained",
        "_indices/foreign",
    ] {
        let artifact = dir.path().join("__manifest").join(artifact);
        std::fs::create_dir_all(artifact.parent().unwrap()).unwrap();
        std::fs::write(&artifact, b"foreign retained state").unwrap();
        assert_eq!(
            Omnigraph::settle_prepared_graph_create_after_quiescence(&prepared)
                .await
                .unwrap(),
            GraphCreateReconciliation::Unknown
        );
        assert!(artifact.exists());
        assert!(native_manifest.exists());
        assert!(claim_path.exists());
        // Remove only this test's foreign fixture before testing owned cleanup.
        std::fs::remove_dir_all(dir.path().join("__manifest")).unwrap();
    }
    // This test owns the only initializer and awaited its error. Production
    // callers must establish equivalent native/control-I/O quiescence before
    // using the explicit settlement door.
    assert_eq!(
        Omnigraph::settle_prepared_graph_create_after_quiescence(&prepared)
            .await
            .unwrap(),
        GraphCreateReconciliation::Absent,
    );
    assert!(!dir.path().join("__init_claim.json").exists());
    let replacement = Omnigraph::prepare_graph_create(&uri, helpers::TEST_SCHEMA)
        .await
        .unwrap();
    assert_ne!(replacement.graph_commit_id(), prepared.graph_commit_id());
    Omnigraph::apply_prepared_graph_create(&replacement)
        .await
        .unwrap();

    // A native writer advancing even an empty birth table revokes cleanup
    // authority. This deliberately models an excluded raw writer in the fault
    // owner; production code has no public raw-table writer.
    let foreign_dir = tempfile::tempdir().unwrap();
    let foreign_uri = foreign_dir.path().to_str().unwrap();
    let foreign = Omnigraph::prepare_graph_create(foreign_uri, helpers::TEST_SCHEMA)
        .await
        .unwrap();
    {
        let _lost_ack = catalog::INIT_TABLE_CREATE_POST_NATIVE.fire_always();
        assert!(
            Omnigraph::apply_prepared_graph_create(&foreign)
                .await
                .is_err()
        );
    }
    let table = std::fs::read_dir(foreign_dir.path().join("nodes"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut dataset = Dataset::open(table.to_str().unwrap()).await.unwrap();
    dataset
        .update_metadata([("foreign", "movement")])
        .await
        .unwrap();
    assert_eq!(dataset.version().version, 2);
    assert_eq!(
        Omnigraph::settle_prepared_graph_create_after_quiescence(&foreign)
            .await
            .unwrap(),
        GraphCreateReconciliation::Unknown
    );
    assert!(foreign_dir.path().join("__init_claim.json").exists());
    assert_eq!(
        Dataset::open(table.to_str().unwrap())
            .await
            .unwrap()
            .version()
            .version,
        2
    );
    let interrupted_dir = tempfile::tempdir().unwrap();
    let interrupted_uri = interrupted_dir.path().to_str().unwrap();
    let interrupted = Omnigraph::prepare_graph_create(interrupted_uri, helpers::TEST_SCHEMA)
        .await
        .unwrap();
    {
        let _lost_ack = catalog::INIT_TABLE_CREATE_POST_NATIVE.fire_always();
        assert!(
            Omnigraph::apply_prepared_graph_create(&interrupted)
                .await
                .is_err()
        );
    }
    let table = std::fs::read_dir(interrupted_dir.path().join("nodes"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    // Model a stopped settlement after deleting a previously verified owned
    // empty table but before its final claim deletion. The claim is authority.
    std::fs::remove_dir_all(table).unwrap();
    assert!(interrupted_dir.path().join("__init_claim.json").exists());
    assert_eq!(
        Omnigraph::settle_prepared_graph_create_after_quiescence(&interrupted)
            .await
            .unwrap(),
        GraphCreateReconciliation::Absent
    );
    assert_eq!(
        Omnigraph::settle_prepared_graph_create_after_quiescence(&interrupted)
            .await
            .unwrap(),
        GraphCreateReconciliation::Absent
    );
}

#[tokio::test]
#[serial]
async fn init_manifest_create_unknown_and_probe_failure_preserves_claim_and_schema() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let prepared = Omnigraph::prepare_graph_create(&uri, helpers::TEST_SCHEMA)
        .await
        .unwrap();
    let lost_ack = catalog::INIT_MANIFEST_CREATE_POST_NATIVE.fire_always();
    let probe_failure = catalog::INIT_MANIFEST_CREATE_PROBE.fire_always();

    let err = match Omnigraph::apply_prepared_graph_create(&prepared).await {
        Ok(_) => panic!("an unavailable exact probe must leave the outcome indeterminate"),
        Err(err) => err,
    };
    let OmniError::InitializationIndeterminate {
        uri: error_uri,
        source,
        probe,
    } = err
    else {
        panic!("unknown Create plus failed probe must remain typed");
    };
    assert_eq!(error_uri, prepared.root());
    assert!(
        source
            .to_string()
            .contains("init.manifest_create_post_native")
    );
    assert!(probe.to_string().contains("init.manifest_create_probe"));
    assert!(
        dir.path().join("__init_claim.json").exists(),
        "indeterminate initialization must preserve __init_claim.json"
    );

    drop(probe_failure);
    drop(lost_ack);
    assert_eq!(
        Omnigraph::reconcile_prepared_graph_create(&prepared)
            .await
            .unwrap(),
        GraphCreateReconciliation::Created {
            graph_manifest_version: 1,
            contract: prepared.desired_contract().clone(),
        },
        "a later observer authenticates the persisted exact birth without replay"
    );
    let _db = Omnigraph::open(&uri)
        .await
        .expect("clearing the observation fault must reveal the committed graph");
    assert!(
        dir.path().join("__init_claim.json").exists(),
        "ordinary open must not speculate that an indeterminate init claim is stale"
    );
}

#[tokio::test]
#[serial]
async fn open_serves_the_row_contract_without_the_schema_files() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    Omnigraph::init(&uri, helpers::TEST_SCHEMA)
        .await
        .expect("init must succeed");
    for name in ["_schema.pg", "_schema.ir.json", "__schema_state.json"] {
        assert!(!dir.path().join(name).exists());
    }

    let db = Omnigraph::open(&uri)
        .await
        .expect("open reads the contract from main's __manifest, not the files");
    assert_eq!(db.schema_source().as_str(), helpers::TEST_SCHEMA);
    assert!(db.catalog().type_id("Person").is_some());
    drop(db);
    let read_only = Omnigraph::open_read_only(&uri)
        .await
        .expect("read-only open reads the contract from main's __manifest too");
    assert_eq!(read_only.schema_source().as_str(), helpers::TEST_SCHEMA);
    drop(read_only);

    let reinit = match Omnigraph::init(&uri, "node Replacement { key: String @key }\n").await {
        Ok(_) => panic!("strict init must not rebind a readable manifest with missing schema"),
        Err(err) => err,
    };
    assert!(matches!(reinit, OmniError::AlreadyInitialized { .. }));
    for artifact in ["_schema.pg", "_schema.ir.json", "__schema_state.json"] {
        assert!(
            !dir.path().join(artifact).exists(),
            "manifest preflight must not write replacement {artifact}"
        );
    }
    assert!(
        !dir.path().join("__init_claim.json").exists(),
        "manifest preflight must refuse before acquiring an init claim"
    );
}

// The torn-init regression: the `__manifest` Create commit is the manifest's
// entire birth (entries, genesis lineage, and the internal-schema stamp ride
// the one commit), so a crash immediately after it — previously the
// create-to-stamp gap, which left a durable-but-unstamped manifest that every
// later open misdiagnosed as "created by omnigraph 0.3.1 or earlier" and no
// re-init could recover — must now leave a store that opens cleanly and
// serves reads and writes. The crash is a panic (not an error return) so
// init's best-effort cleanup does not run, modeling a process death.
#[tokio::test]
#[serial]
async fn init_crash_after_manifest_create_leaves_openable_store() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let prepared = Omnigraph::prepare_graph_create(&uri, helpers::TEST_SCHEMA)
        .await
        .unwrap();

    let crash = catalog::INIT_POST_MANIFEST_CREATE.panic_at();
    let encoded = serde_json::to_vec(&prepared).unwrap();
    let cloned: PreparedGraphCreate = serde_json::from_slice(&encoded).unwrap();
    let died = tokio::spawn(async move {
        Omnigraph::apply_prepared_graph_create(&cloned)
            .await
            .map(|_| ())
    })
    .await;
    drop(crash);
    assert!(
        died.expect_err("init must die at the injected crash point")
            .is_panic(),
        "the injected failpoint action is a panic"
    );

    assert_eq!(
        Omnigraph::reconcile_prepared_graph_create(&prepared)
            .await
            .unwrap(),
        GraphCreateReconciliation::Created {
            graph_manifest_version: 1,
            contract: prepared.desired_contract().clone(),
        }
    );
    assert!(dir.path().join("__init_claim.json").exists());

    // The Create commit carried the stamp, so the store is fully born: it
    // opens without the ancient-version misdiagnosis and serves a write and
    // a read.
    let db = helpers::session(
        Omnigraph::open(&uri)
            .await
            .expect("store must open cleanly after a crash in the post-create window"),
    );
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "torn-init-survivor")], &[("$age", 1)]),
    )
    .await
    .expect("store must accept writes after the crash");
    assert_eq!(count_rows(&db, "node:Person").await, 1);
}

// Local roots probe create-if-absent on init and on read-write open (issue
// #453: no hard_link(2) breaks every write). The failpoint stands in for a
// refusing filesystem; real refusals are classified by storage-crate tests.

#[tokio::test]
#[serial]
async fn init_create_if_absent_probe_failure_leaves_empty_root() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let _failpoint = catalog::LOCAL_CREATE_IF_ABSENT_PROBE.fire_always();

    let err = match Omnigraph::init(uri, helpers::TEST_SCHEMA).await {
        Ok(_) => panic!("expected Omnigraph::init to fail at the create-if-absent probe"),
        Err(e) => e,
    };
    assert!(
        err.to_string()
            .contains("injected failpoint triggered: storage.local_create_if_absent_probe"),
        "got: {err}"
    );
    // The probe precedes the `_schema.pg` claim and every Lance commit, so a
    // capability failure leaves the root with no artifacts at all.
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "capability-probe failure must leave the graph root empty"
    );
}

#[tokio::test]
#[serial]
async fn read_write_open_create_if_absent_probe_failure_aborts_open() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let _ = helpers::session(Omnigraph::init(uri, helpers::TEST_SCHEMA).await.unwrap());

    let _failpoint = catalog::LOCAL_CREATE_IF_ABSENT_PROBE.fire_always();
    let err = match Omnigraph::open(uri).await {
        Ok(_) => panic!("expected read-write open to fail at the create-if-absent probe"),
        Err(e) => e,
    };
    assert!(
        err.to_string()
            .contains("injected failpoint triggered: storage.local_create_if_absent_probe"),
        "got: {err}"
    );
}

/// Reads never need hard links, so a read-only open must stay usable on a
/// filesystem that refuses them (export from a store copied onto FAT/exFAT).
#[tokio::test]
#[serial]
async fn read_only_open_skips_create_if_absent_probe() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let _ = helpers::session(Omnigraph::init(uri, helpers::TEST_SCHEMA).await.unwrap());

    let _failpoint = catalog::LOCAL_CREATE_IF_ABSENT_PROBE.fire_always();
    let _db = Omnigraph::open_read_only(uri)
        .await
        .expect("read-only open must not run the create-if-absent probe");
}

// The publisher's outer retry must re-run `load_publish_state` on a RETRYABLE error,
// not propagate it fatally. A bounded internal loop can surface a `RowLevelCasContention`
// on exhaustion EXPECTING this re-run (a clean second scan, by which point a concurrent
// winner has finished). Before the fix, `load_publish_state().await?` short-circuited the
// outer loop — only `merge_rows` conflicts hit the retry — so the typed contention aborted
// the publish. Inject a ONE-SHOT retryable contention into `load_publish_state`: the write
// must still commit, because the publisher retries and the cleared second attempt wins.
#[tokio::test]
#[serial]
async fn publisher_retries_retryable_load_publish_state_error() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;

    // `1*return`: fail only the FIRST `load_publish_state` of the next publish, so the
    // retry's second call is clean. Set after `init_and_load` so its publishes are
    // unaffected.
    let _fp = catalog::PUBLISH_LOAD_STATE.fire_once_at(1);
    let row = r#"{"type":"Person","data":{"name":"Grace","age":37}}"#;
    db.load_as("main", None, row, LoadMode::Replace, None)
        .await
        .expect("publisher must retry the one-shot retryable load_publish_state error and commit");
}

/// A live named-branch Blob read captured before a same-path/same-version
/// delete-recreate reads its own detached pin: it returns the captured bytes,
/// never the replacement's (each incarnation pins a distinct detached version).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn blob_live_branch_read_keeps_the_captured_pin_across_delete_recreate_aba() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let schema = r#"
node Document {
    title: String @key
    content: Blob
}
"#;
    let setup = helpers::session(Omnigraph::init(&uri, schema).await.unwrap());
    setup
        .load_jsonl(
            r#"{"type":"Document","data":{"title":"aba","content":"base64:QmFzZQ=="}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    setup.branch_create("feature").await.unwrap();
    setup
        .load(
            "feature",
            r#"{"type":"Document","data":{"title":"aba","content":"base64:T2xk"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    drop(setup);

    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let control = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let old_entry = control
        .snapshot_of(ReadTarget::branch("feature"))
        .await
        .unwrap()
        .dataset("node:Document")
        .unwrap()
        .clone();
    let old_pin = pinned_version(&control, "feature", "node:Document").await;
    let old_head = branch_head_commit_id(dir.path(), "feature").await.unwrap();
    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::BLOB_READ_POST_CAPTURE);
    let cell = node_blob_cell("Document", "aba", "content");
    let read_cell = cell.clone();
    let read_task = tokio::spawn(async move {
        reader
            .read_blob_at(ReadTarget::branch("feature"), read_cell)
            .await
    });
    rendezvous.wait_until_reached().await;

    // Keep the parked reader releasable even if one control-plane operation
    // fails: collect the replacement result first, then release before any
    // assertion or unwrap.
    let replacement = async {
        control.branch_delete("feature").await?;
        control.branch_create("feature").await?;
        control
            .load(
                "feature",
                r#"{"type":"Document","data":{"title":"aba","content":"base64:TmV3"}}"#,
                LoadMode::Replace,
            )
            .await?;
        control.snapshot_of(ReadTarget::branch("feature")).await
    }
    .await;
    rendezvous.release();

    let new_snapshot = replacement.expect("delete/recreate replacement must complete");
    let new_entry = new_snapshot.dataset("node:Document").unwrap();
    assert_eq!(new_entry.dataset_path, old_entry.dataset_path);
    assert!(
        new_entry.native_dataset_branch.is_none() && old_entry.native_dataset_branch.is_none(),
        "both incarnations keep main's registration: branch writes never fork"
    );
    assert_ne!(
        pinned_version(&control, "feature", "node:Document").await,
        old_pin,
        "the replacement pins its own detached version"
    );
    assert_eq!(
        new_entry.published_dataset_version, old_entry.published_dataset_version,
        "the regression must exercise same-path/same-version branch ABA"
    );

    let captured = read_task
        .await
        .unwrap()
        .expect("the captured detached pin stays readable across the branch ABA");
    assert_eq!(
        captured.resolved_target.graph_commit_id.as_deref(),
        Some(old_head.as_str()),
        "the read resolves the captured incarnation's commit"
    );
    let omnigraph::BlobContent::Managed { reader, .. } = captured.content else {
        panic!("expected managed Blob content");
    };
    assert_eq!(
        reader.read_range(0..reader.len()).await.unwrap().as_ref(),
        b"Old",
        "the stale live-branch capture returns its captured bytes, never the replacement bytes"
    );
    assert_eq!(
        read_managed_blob_bytes(&control, ReadTarget::branch("feature"), cell).await,
        b"New",
        "the replacement branch must contain different readable bytes"
    );
}

async fn collect_unretained_versions(db: &Session) {
    let rows = db.cleanup_as(keep_one_at_any_age(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
}

/// An overwrite removes the captured rows' last live references. An append
/// would leave their data files reachable and could hide a missing read pin.
async fn overwrite_during_read(db: &Session, park: &helpers::failpoint::Rendezvous) {
    park.wait_until_reached().await;
    db.load_jsonl(
        r#"{"type":"Document","data":{"title":"replacement"}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    collect_unretained_versions(db).await;
    park.release();
    assert!(!park.timed_out());
}

// contract: E1, read+reclaim, branch:2
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cleanup_keeps_an_expired_proposal_through_the_last_blob_range_issue_958() {
    use base64::Engine as _;
    let _scenario = FailScenario::setup();
    // Keep both storage layouts under the same read pin. The last range
    // follows cleanup even when it comes from a separate payload file.
    for prefix in [0, 40 * 1024] {
        let mut payload = b"abc".repeat(prefix);
        payload.extend_from_slice(b"Old");
        let value = format!(
            "base64:{}",
            base64::engine::general_purpose::STANDARD.encode(&payload)
        );
        let dir = tempfile::tempdir().unwrap();
        let db = seed_blob_write_graph(dir.path().to_str().unwrap()).await;
        let documents = table_uri(&db, "Document").await;
        let data = std::path::Path::new(&documents).join("data");
        let before = helpers::files_under(&data);
        let proposal = db
        .mutate_with_receipt(
            "main",
            r#"query propose($c: Blob) as commit { insert Document { title: "draft", content: $c } }"#,
            "propose",
            &params(&[("$c", &value)]),
        )
        .await
        .unwrap()
        .commit
        .unwrap();
        let added = &helpers::files_under(&data) - &before;
        let sidecars: Vec<_> = added
            .iter()
            .filter(|p| p.extension().is_some_and(|ext| ext == "blob"))
            .collect();
        assert_eq!(sidecars.len(), usize::from(prefix != 0));
        let target = ReadTarget::snapshot(SnapshotId::new(proposal.graph_commit_id));
        let pin = db
            .snapshot_of(target.clone())
            .await
            .unwrap()
            .open_dataset("node:Document")
            .await
            .unwrap()
            .published_dataset_version();
        let reader = Omnigraph::open_read_only(db.uri()).await.unwrap();
        let park = helpers::failpoint::Rendezvous::park_first(&catalog::BLOB_READ_POST_CAPTURE);
        let captured = target.clone();
        let read = tokio::spawn(async move {
            reader
                .read_blob_at(captured, node_blob_cell("Document", "draft", "content"))
                .await
        });
        overwrite_during_read(&db, &park).await;

        // Drop the resolved snapshot and the graph handle. The managed reader
        // alone must keep the proposal's files until its caller is done.
        let BlobContent::Managed { reader, .. } = read.await.unwrap().unwrap().content else {
            panic!("expected managed Blob content");
        };
        let expired = db.snapshot_of(target).await.unwrap_err();
        assert_eq!(manifest_kind(&expired), Some(ManifestErrorKind::NotFound));
        assert_eq!(reader.len(), payload.len() as u64);
        let tail = reader.len() - 3;
        if tail > 0 {
            assert_eq!(
                reader.read_range(0..tail).await.unwrap().as_ref(),
                &payload[..payload.len() - 3]
            );
        }
        collect_unretained_versions(&db).await;
        assert!(sidecars.iter().all(|p| p.exists()));
        assert_eq!(
            reader
                .read_range(tail..reader.len())
                .await
                .unwrap()
                .as_ref(),
            b"Old"
        );
        assert!(detached_versions(&documents).await.contains(&pin));
        drop(reader);
        collect_unretained_versions(&db).await;
        assert!(!detached_versions(&documents).await.contains(&pin));
        assert!(sidecars.iter().all(|p| !p.exists()));
    }
}

// contract: E1, read+reclaim
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cleanup_keeps_the_snapshot_of_a_query_across_overwrite_issue_958() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = seed_blob_write_graph(dir.path().to_str().unwrap()).await;
    let documents = table_uri(&db, "Document").await;
    let pin = pinned_version(&db, "main", "node:Document").await;
    let reader = helpers::session(Omnigraph::open_read_only(db.uri()).await.unwrap());
    let park = helpers::failpoint::Rendezvous::park_first(&catalog::QUERY_INDEX_FACTS_PRE_LOAD);
    let read = tokio::spawn(async move {
        reader
            .query(
                ReadTarget::branch("main"),
                "query titles() { match { $d: Document } return { $d.title } }",
                "titles",
                &params(&[]),
            )
            .await
    });
    overwrite_during_read(&db, &park).await;

    let result = read.await.unwrap().unwrap();
    assert_eq!(
        collect_column_strings(result.batches(), "d.title"),
        ["readme"]
    );
    collect_unretained_versions(&db).await;
    assert!(!detached_versions(&documents).await.contains(&pin));
}

/// A change-feed poll captures its cut, then reopens each commit's per-branch
/// manifest snapshot lock-free. Deleting and recreating the polled branch in
/// that window reuses the physical path and numeric manifest version, so the
/// in-poll incarnation re-prove must reject the stale cut instead of emitting
/// the replacement branch's rows under the captured commit's label.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn change_feed_poll_refuses_delete_recreate_aba_after_cut_capture() {
    use omnigraph::changes::{
        ChangeFeedPosition, ChangeFeedRequest, ChangeFeedScope, ChangeFeedStart,
    };

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let schema = r#"
node Document {
    title: String @key
    content: String
}
"#;
    let setup = helpers::session(Omnigraph::init(&uri, schema).await.unwrap());
    setup
        .load_jsonl(
            r#"{"type":"Document","data":{"title":"aba","content":"base"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    setup.branch_create("feature").await.unwrap();
    setup
        .load(
            "feature",
            r#"{"type":"Document","data":{"title":"aba","content":"old"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    drop(setup);

    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let control = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let old_entry = control
        .snapshot_of(ReadTarget::branch("feature"))
        .await
        .unwrap()
        .dataset("node:Document")
        .unwrap()
        .clone();

    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::CHANGE_FEED_POST_CAPTURE);
    // Poll from the beginning so the feature-authored commit is reopened; its
    // snapshot is what the ABA retargets.
    let request = ChangeFeedRequest {
        branch: Some("feature".to_string()),
        position: ChangeFeedPosition::Start(ChangeFeedStart::Beginning),
        scope: ChangeFeedScope::default(),
        max_changes: None,
        max_bytes: None,
        max_commits: None,
    };
    let poll_task = tokio::spawn(async move { reader.poll_change_feed(request).await });
    rendezvous.wait_until_reached().await;

    // Keep the parked poll releasable even if a control-plane op fails.
    let replacement = async {
        control.branch_delete("feature").await?;
        control.branch_create("feature").await?;
        control
            .load(
                "feature",
                r#"{"type":"Document","data":{"title":"aba","content":"new"}}"#,
                LoadMode::Replace,
            )
            .await?;
        control.snapshot_of(ReadTarget::branch("feature")).await
    }
    .await;
    rendezvous.release();

    let new_snapshot = replacement.expect("delete/recreate replacement must complete");
    let new_entry = new_snapshot.dataset("node:Document").unwrap();
    assert_eq!(
        new_entry.published_dataset_version, old_entry.published_dataset_version,
        "the regression must exercise same-version branch ABA"
    );

    let error = poll_task
        .await
        .unwrap()
        .expect_err("the stale cut must never emit the replacement branch's rows");
    assert!(
        matches!(
            error,
            OmniError::Manifest(ref manifest)
                if manifest.kind == ManifestErrorKind::BadRequest
                    && manifest
                        .message
                        .contains("has no persisted native-branch incarnation witness")
        ),
        "in-poll branch ABA must fail with the incarnation refusal, got {error:?}"
    );
}

/// The schema of the two delete/recreate ABA polls: `Marker` takes the two
/// commits before the polled `Document` load that bring the old `feature` to
/// the version the recreated one starts at, with `Document`'s version kept.
const ABA_SCHEMA: &str = r#"
node Document {
    title: String @key
    content: String
}

node Marker {
    name: String @key
}
"#;

/// The two `Marker` loads on `feature`, as many as the retired row and the
/// new row advance main by; returns the second one's commit id, the feed's
/// start, so the polled commit is the one `Document` load that follows.
async fn load_aba_markers(db: &Session) -> String {
    let mut last = None;
    for marker in ["m1", "m2"] {
        let receipt = db
            .load_with_receipt(
                "feature",
                &format!(r#"{{"type":"Marker","data":{{"name":"{marker}"}}}}"#),
                LoadMode::Replace,
            )
            .await
            .unwrap();
        last = Some(receipt.commit.graph_commit_id);
    }
    last.expect("two markers were loaded")
}

/// Table opening and byte comparison can take much longer than
/// resolving a pair of snapshots. A sweep must protect this pair while
/// making progress on the rest of the graph.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn change_feed_releases_capture_before_opening_blob_images() {
    use omnigraph::changes::{
        ChangeFeedContinuation, ChangeFeedPosition, ChangeFeedRequest, ChangeFeedStart,
    };
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let control = helpers::session(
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
    let row = |value: &str| {
        format!(r#"{{"type":"Document","data":{{"title":"doc","payload":"base64:{value}"}}}}"#)
    };
    control
        .load("main", &row("QQ=="), LoadMode::Replace)
        .await
        .unwrap();
    let update = control
        .load_with_receipt("main", &row("Qg=="), LoadMode::Replace)
        .await
        .unwrap()
        .commit;
    let reader = helpers::session(Omnigraph::open(uri).await.unwrap());
    let request = ChangeFeedRequest {
        branch: None,
        position: ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(
            update.parent_commit_id.unwrap(),
        )),
        scope: Default::default(),
        max_changes: None,
        max_bytes: None,
        max_commits: None,
    };
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::CHANGE_FEED_PRE_TABLE_OPEN);
    let poll = tokio::spawn(async move { reader.poll_change_feed(request).await });
    rendezvous.wait_until_reached().await;
    let swept = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        control
            .load("main", &row("Qw=="), LoadMode::Replace)
            .await?;
        control.cleanup_as(keep_one_at_any_age(), None).await
    })
    .await;
    rendezvous.release();
    let result = poll.await.unwrap();
    swept.expect("feed selection blocked cleanup").unwrap();
    let page = result.unwrap();
    assert!(matches!(
        page.continuation,
        ChangeFeedContinuation::AtBlockBoundary {
            caught_up: true,
            ..
        }
    ));
    assert_eq!(page.blocks.len(), 1);
    assert_eq!(page.blocks[0].cause.graph_commit_id, update.graph_commit_id);
    let changes = &page.blocks[0].changes;
    assert_eq!(changes.len(), 1);
    assert_eq!(
        changes[0].before.as_ref().unwrap().properties["payload"],
        "base64:QQ=="
    );
    assert_eq!(
        changes[0].after.as_ref().unwrap().properties["payload"],
        "base64:Qg=="
    );
}

/// The feed re-proves each commit's manifest head (`commit_snapshot`), but then
/// opens the per-table datasets SEPARATELY by (branch path, numeric version). A
/// branch delete/recreate AFTER the head proof but before the table open would
/// retarget the physical open to the replacement branch's rows. Two witnesses
/// close that second window: `open_at_entry_verified`'s per-table e_tag
/// comparison (defense-in-depth; exercised here — on local FS the synthetic
/// e_tag changes on recreation, so this arm fires first) and the logical
/// post-open `reprove_named_branch_heads` (exercised by the e_tag-less twin
/// below). The `CHANGE_FEED_POST_CAPTURE` test above covers the first window
/// (pre-`commit_snapshot`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn change_feed_poll_refuses_delete_recreate_aba_before_table_open() {
    use omnigraph::changes::{
        ChangeFeedPosition, ChangeFeedRequest, ChangeFeedScope, ChangeFeedStart,
    };

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let setup = helpers::session(Omnigraph::init(&uri, ABA_SCHEMA).await.unwrap());
    // Isolate a SINGLE commit (the feature-authored one) so its manifest head is
    // proven BEFORE the failpoint and only the per-table open can catch the ABA;
    // start after the base commit so a later commit's `commit_snapshot` (the
    // first-window guard) is not the one that catches it.
    setup
        .load(
            "main",
            r#"{"type":"Document","data":{"title":"aba","content":"base"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    setup.branch_create("feature").await.unwrap();
    let base_commit_id = load_aba_markers(&setup).await;
    setup
        .load(
            "feature",
            r#"{"type":"Document","data":{"title":"aba","content":"old"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    drop(setup);

    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let control = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let old_entry = control
        .snapshot_of(ReadTarget::branch("feature"))
        .await
        .unwrap()
        .dataset("node:Document")
        .unwrap()
        .clone();

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::CHANGE_FEED_PRE_TABLE_OPEN);
    let request = ChangeFeedRequest {
        branch: Some("feature".to_string()),
        position: ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(base_commit_id)),
        scope: ChangeFeedScope::default(),
        max_changes: None,
        max_bytes: None,
        max_commits: None,
    };
    let poll_task = tokio::spawn(async move { reader.poll_change_feed(request).await });
    rendezvous.wait_until_reached().await;

    let replacement = async {
        control.branch_delete("feature").await?;
        control.branch_create("feature").await?;
        control
            .load(
                "feature",
                r#"{"type":"Document","data":{"title":"aba","content":"new"}}"#,
                LoadMode::Replace,
            )
            .await?;
        control.snapshot_of(ReadTarget::branch("feature")).await
    }
    .await;
    rendezvous.release();

    let new_snapshot = replacement.expect("delete/recreate replacement must complete");
    let new_entry = new_snapshot.dataset("node:Document").unwrap();
    assert_eq!(
        new_entry.published_dataset_version, old_entry.published_dataset_version,
        "the regression must exercise same-version branch ABA"
    );

    let error = poll_task
        .await
        .unwrap()
        .expect_err("the retargeted table open must not emit the replacement branch's rows");
    assert!(
        matches!(
            error,
            OmniError::Manifest(ref manifest)
                if manifest.kind == ManifestErrorKind::BadRequest
                    && manifest
                        .message
                        .contains("has no persisted native-branch incarnation witness")
        ),
        "in-poll table-open ABA must fail with the incarnation refusal, got {error:?}"
    );
}

/// The second ABA window, on a store that persists no table e_tags: with the
/// `CHANGE_FEED_ETAG_WITNESS` comparison skipped, only the logical post-open
/// witness (`reprove_named_branch_heads`) catches the delete/recreate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn change_feed_poll_refuses_table_open_aba_without_etag_witness() {
    use omnigraph::changes::{
        ChangeFeedPosition, ChangeFeedRequest, ChangeFeedScope, ChangeFeedStart,
    };

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let setup = helpers::session(Omnigraph::init(&uri, ABA_SCHEMA).await.unwrap());
    setup
        .load(
            "main",
            r#"{"type":"Document","data":{"title":"aba","content":"base"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    setup.branch_create("feature").await.unwrap();
    let base_commit_id = load_aba_markers(&setup).await;
    setup
        .load(
            "feature",
            r#"{"type":"Document","data":{"title":"aba","content":"old"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    drop(setup);

    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let control = helpers::session(Omnigraph::open(&uri).await.unwrap());

    // Simulate an e_tag-less store for the whole poll: the per-table e_tag
    // comparison is skipped, exactly as on a store whose persisted version
    // metadata carries no e_tag.
    let _skip_etag = catalog::CHANGE_FEED_ETAG_WITNESS.fire_always();
    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::CHANGE_FEED_PRE_TABLE_OPEN);
    let request = ChangeFeedRequest {
        branch: Some("feature".to_string()),
        position: ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(base_commit_id)),
        scope: ChangeFeedScope::default(),
        max_changes: None,
        max_bytes: None,
        max_commits: None,
    };
    let poll_task = tokio::spawn(async move { reader.poll_change_feed(request).await });
    rendezvous.wait_until_reached().await;

    let replacement = async {
        control.branch_delete("feature").await?;
        control.branch_create("feature").await?;
        control
            .load(
                "feature",
                r#"{"type":"Document","data":{"title":"aba","content":"new"}}"#,
                LoadMode::Replace,
            )
            .await
    }
    .await;
    rendezvous.release();
    replacement.expect("delete/recreate replacement must complete");

    let error = poll_task
        .await
        .unwrap()
        .expect_err("without an e_tag witness the logical post-open re-prove must still refuse");
    assert!(
        matches!(
            error,
            OmniError::Manifest(ref manifest)
                if manifest.kind == ManifestErrorKind::BadRequest
                    && manifest
                        .message
                        .contains("has no persisted native-branch incarnation witness")
        ),
        "the logical post-open witness must produce the incarnation refusal, got {error:?}"
    );
}

/// The THIRD ABA window: after the final post-open logical head witness, no
/// step of the poll may read the branch's numeric-path history live. Version
/// manifests sit at replaceable numeric paths (unlike UUID-named data and
/// transaction files), so a future `(begin, end]` history walk placed after
/// `CHANGE_FEED_POST_HEAD_WITNESS` could classify replacement history. The
/// current adjacent classifier reads the transaction referenced by the pinned
/// child manifest and stores its complete plan before this witness; this cell
/// locks that placement against a future widening. When replacement history at
/// the same versions is row-set-preserving while the ORIGINAL commit carried a
/// delete, a live post-witness classifier would silently omit that delete. The
/// poll may instead fail loudly (reader survival across branch recreation is
/// not promised), but any page it returns must carry the original delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn change_feed_poll_classifies_intervals_before_the_head_witness() {
    use omnigraph::changes::{
        ChangeFeedPosition, ChangeFeedRequest, ChangeFeedScope, ChangeFeedStart, ChangeOpKind,
    };

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let schema = r#"
node Document {
    title: String @key
    content: String
}
"#;
    let setup = helpers::session(Omnigraph::init(&uri, schema).await.unwrap());
    setup
        .load(
            "main",
            r#"{"type":"Document","data":{"title":"base","content":"base"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    setup.branch_create("feature").await.unwrap();
    // One load -> one fragment holding both rows. The follow-up delete then
    // only adds a deletion vector, so across the delete commit's interval the
    // retained manifests' fragment sets are identical — a wrongly-pruned
    // enumeration derives an EMPTY candidate set and emits nothing.
    let insert = setup
        .load_with_receipt(
            "feature",
            concat!(
                r#"{"type":"Document","data":{"title":"keep","content":"kept"}}"#,
                "\n",
                r#"{"type":"Document","data":{"title":"victim","content":"doomed"}}"#,
            ),
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let insert_commit_id = insert.commit.graph_commit_id.clone();
    setup
        .mutate(
            "feature",
            r#"
query remove_victim() {
    delete Document where title = "victim"
}
"#,
            "remove_victim",
            &mixed_params(&[], &[]),
        )
        .await
        .unwrap();
    drop(setup);

    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let control = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let old_entry = control
        .snapshot_of(ReadTarget::branch("feature"))
        .await
        .unwrap()
        .dataset("node:Document")
        .unwrap()
        .clone();

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::CHANGE_FEED_POST_HEAD_WITNESS);
    let request = ChangeFeedRequest {
        branch: Some("feature".to_string()),
        position: ChangeFeedPosition::Start(ChangeFeedStart::AfterCommit(insert_commit_id)),
        scope: ChangeFeedScope::default(),
        max_changes: None,
        max_bytes: None,
        max_commits: None,
    };
    let poll_task = tokio::spawn(async move { reader.poll_change_feed(request).await });
    rendezvous.wait_until_reached().await;

    // Replace the branch with history that is provably row-set-preserving at
    // the same table versions: two marker-carrying keyed loads, landing the
    // replacement's numeric version manifests exactly where the original
    // insert + delete commits left theirs.
    let replacement = async {
        control.branch_delete("feature").await?;
        control.branch_create("feature").await?;
        control
            .load(
                "feature",
                r#"{"type":"Document","data":{"title":"repl-one","content":"one"}}"#,
                LoadMode::Replace,
            )
            .await?;
        control
            .load(
                "feature",
                r#"{"type":"Document","data":{"title":"repl-two","content":"two"}}"#,
                LoadMode::Replace,
            )
            .await?;
        control.snapshot_of(ReadTarget::branch("feature")).await
    }
    .await;
    rendezvous.release();

    let new_snapshot = replacement.expect("delete/recreate replacement must complete");
    let new_entry = new_snapshot.dataset("node:Document").unwrap();
    assert_eq!(
        new_entry.published_dataset_version, old_entry.published_dataset_version,
        "the regression must exercise same-version branch ABA"
    );

    if let Ok(page) = poll_task.await.unwrap() {
        let carries_original_delete = page
            .blocks
            .iter()
            .flat_map(|block| block.changes.iter())
            .any(|change| change.op == ChangeOpKind::Delete && change.id.contains("victim"));
        assert!(
            carries_original_delete,
            "a page returned across the in-poll delete/recreate must still carry the \
             original commit's delete; omitting it silently is the classification ABA \
             this cell pins: {page:?}"
        );
    }
    // A loud refusal is acceptable: reader survival across branch recreation
    // is not promised — only never-silent retargeting.
}

async fn setup_diverged_merge_branches(dir: &tempfile::TempDir) -> (String, usize) {
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(dir).await;
    let main_rows = helpers::count_rows(&db, "node:Person").await;
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    db.mutate(
        "source",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "source-only")], &[("$age", 34)]),
    )
    .await
    .unwrap();
    db.mutate(
        "target",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "old-target-only")], &[("$age", 35)]),
    )
    .await
    .unwrap();
    drop(db);
    (uri, main_rows)
}

/// A branch merge captures source/target authority before it builds a plan.
/// Once captured, native target delete+recreate must not reuse the same name
/// underneath that plan: both operations join the root-shared schema -> branch
/// gate order, so the control operation linearizes after the merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_merge_fences_target_delete_recreate_aba() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, main_rows) = setup_diverged_merge_branches(&dir).await;

    // Open both handles before the merge takes the schema gate. Open itself
    // captures one coherent schema contract under that gate.
    let merge_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let control_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));

    let old_entry = helpers::snapshot_branch(merge_db.as_ref(), "target")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    assert!(
        old_entry.native_dataset_branch.is_none(),
        "the target's write keeps main's registration: branch writes never fork"
    );
    let old_target_ref = helpers::graph_native_ref(&uri, "target").await;
    let target_head_before = branch_head_commit_id(dir.path(), "target").await.unwrap();
    let source_head_before = branch_head_commit_id(dir.path(), "source").await.unwrap();

    let merge_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE);
    let return_rv = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_MERGE_PRE_RETURN);
    let control_rv = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_CONTROL_PRE_GATES);

    let merge_handle = std::sync::Arc::clone(&merge_db);
    // Hold blocks its crossing thread. Keep A off B's runtime so releasing
    // the branch gate cannot queue B in A's non-stealable Tokio LIFO slot
    // immediately before A parks at the return seam.
    let merge_task = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(merge_handle.branch_merge("source", "target"))
    });
    merge_rv.wait_until_reached().await;

    let control_handle = std::sync::Arc::clone(&control_db);
    let mut control_task = tokio::spawn(async move {
        control_handle.branch_delete("target").await?;
        control_handle.branch_create("target").await?;
        control_handle
            .mutate(
                "target",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "replacement-only")], &[("$age", 36)]),
            )
            .await?;
        Ok::<(), OmniError>(())
    });
    control_rv.wait_until_reached().await;
    control_rv.release();

    // The control task is known to be immediately before its gate acquisition.
    // It must remain blocked while merge holds the target-incarnation gate.
    let control_blocked =
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut control_task)
            .await
            .is_err();
    let target_unchanged_while_parked =
        helpers::graph_native_ref(&uri, "target").await == old_target_ref;
    // Always release before assertions so a failed oracle cannot strand the
    // parked callback thread for its 30-second safety bound.
    merge_rv.release();
    assert!(
        control_blocked,
        "target delete+recreate crossed a merge authority window (branch-name ABA)"
    );
    assert!(
        target_unchanged_while_parked,
        "the target ref incarnation changed while merge authority was parked"
    );

    // The operation result survives later control work: once publication has
    // finished, the return boundary must not retain the branch write gates.
    return_rv.wait_until_reached().await;
    let control_result =
        tokio::time::timeout(std::time::Duration::from_secs(10), &mut control_task).await;
    let merge_still_held = !merge_task.is_finished();
    return_rv.release();
    let outcome = merge_task.join().unwrap().unwrap();
    control_result
        .expect("target replacement must finish while the merge receipt is held")
        .unwrap()
        .unwrap();
    assert!(
        merge_still_held,
        "the merge must still be held before returning its receipt"
    );
    assert_eq!(outcome.outcome, omnigraph::db::MergeOutcome::Merged);
    let commit = outcome
        .commit
        .expect("the original merge published a commit");
    assert_eq!(commit.graph_branch.as_deref(), Some("target"));
    assert_eq!(
        commit.parent_commit_id.as_deref(),
        Some(target_head_before.as_str())
    );
    assert_eq!(
        commit.merged_parent_commit_id.as_deref(),
        Some(source_head_before.as_str())
    );
    assert_ne!(
        commit.graph_commit_id,
        branch_head_commit_id(dir.path(), "target").await.unwrap(),
        "the receipt must not identify the replacement branch's later writer"
    );

    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&reopened, "source", "node:Person").await,
        main_rows + 1,
        "source branch retains the source-only row"
    );
    assert_eq!(
        helpers::count_rows_branch(&reopened, "target", "node:Person").await,
        main_rows + 1,
        "the recreated target must contain only main plus its replacement row"
    );
    let target_names = helpers::collect_column_strings(
        &helpers::read_table_branch(&reopened, "target", "node:Person").await,
        "name",
    );
    assert!(
        target_names.iter().any(|name| name == "replacement-only")
            && !target_names.iter().any(|name| name == "source-only")
            && !target_names.iter().any(|name| name == "old-target-only"),
        "recreated target leaked state from the deleted target incarnation: {target_names:?}"
    );
    assert_ne!(
        helpers::graph_native_ref(&uri, "target").await,
        old_target_ref,
        "delete+recreate must mint a new target incarnation"
    );
    let new_entry = helpers::snapshot_branch(&reopened, "target")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    assert_eq!(
        (&new_entry.dataset_path, new_entry.published_dataset_version),
        (&old_entry.dataset_path, old_entry.published_dataset_version),
        "the regression fixture must exercise same-path/same-version ABA"
    );

    // A fault at the same return boundary can lose an already-published
    // result. It must not masquerade as an ordinary pre-effect refusal.
    drop(return_rv);
    let before_lost_receipt = branch_head_commit_id(dir.path(), "target").await.unwrap();
    let lost = {
        let _failure = catalog::BRANCH_MERGE_PRE_RETURN.fail_once_at(1);
        reopened.branch_merge("source", "target").await.unwrap_err()
    };
    assert_eq!(
        lost.completion_evidence(),
        Some(CompletionEvidence::Uncertain),
        "post-publication receipt failure must retain uncertainty: {lost}"
    );
    assert_ne!(
        branch_head_commit_id(dir.path(), "target").await.unwrap(),
        before_lost_receipt,
        "the injected receipt failure must follow a real publication"
    );
}

/// `sync_branch` replaces a handle's active coordinator. It must join the same
/// schema authority gate held by branch merge, so the handle's binding remains
/// stable throughout the captured operation and its publication.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_merge_fences_concurrent_sync_on_same_handle() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, main_rows) = setup_diverged_merge_branches(&dir).await;
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    db.branch_create("other").await.unwrap();
    let db = std::sync::Arc::new(db);
    let merge_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE);

    let merge_handle = std::sync::Arc::clone(&db);
    let merge_task =
        tokio::spawn(async move { merge_handle.branch_merge("source", "target").await });
    merge_rv.wait_until_reached().await;

    let sync_handle = std::sync::Arc::clone(&db);
    let mut sync_task = tokio::spawn(async move { sync_handle.sync_branch("other").await });
    let sync_blocked = tokio::time::timeout(std::time::Duration::from_millis(250), &mut sync_task)
        .await
        .is_err();
    merge_rv.release();
    assert!(
        sync_blocked,
        "sync replaced the active coordinator inside merge's authority window"
    );

    assert_eq!(
        merge_task.await.unwrap().unwrap().outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    sync_task.await.unwrap().unwrap();
    assert_eq!(
        helpers::count_rows_branch(&db, "target", "node:Person").await,
        main_rows + 2,
        "merge must publish both divergent rows to target before sync takes effect"
    );
}

/// The post-table-gate merge check must read storage, not a warm
/// coordinator's cached snapshot. Advance the target branch while merge is
/// parked after authority capture; the legacy publish seam moves both the
/// table pin and graph lineage, so fresh authority comparison catches the
/// stale plan before any merge effect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_merge_rejects_fresh_target_manifest_change_before_effects() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, _) = setup_diverged_merge_branches(&dir).await;
    let merge_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let target_writer = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let target_published = helpers::snapshot_branch(&target_writer, "target")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    let merge_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE);

    let merge_handle = std::sync::Arc::clone(&merge_db);
    let merge_task =
        tokio::spawn(async move { merge_handle.branch_merge("source", "target").await });
    merge_rv.wait_until_reached().await;

    let before = helpers::version_branch(&merge_db, "target").await.unwrap();
    forge_linear_head_from_pin(&target_writer, "target", "node:Person", target_published).await;
    let publish_result = target_writer
        .failpoint_publish_table_head_without_index_rebuild_for_test("target", "node:Person", None)
        .await;
    let after_result = helpers::version_branch(&target_writer, "target").await;
    // Release before asserting fixture setup so an unexpected setup error does
    // not strand the parked callback thread.
    merge_rv.release();
    publish_result.unwrap();
    let after = after_result.unwrap();
    assert!(after > before, "fixture must advance the target manifest");

    let error = merge_task
        .await
        .unwrap()
        .expect_err("merge must discard a plan prepared from the old target manifest");
    let OmniError::Manifest(manifest_error) = error else {
        panic!("expected a typed read-set conflict");
    };
    assert!(matches!(
        manifest_error.details,
        Some(omnigraph::error::ManifestConflictDetails::ReadSetChanged {
            ref member,
            ..
        }) if member == "graph_head:target"
    ));
    assert!(
        !dir.path().join("__recovery").exists()
            || std::fs::read_dir(dir.path().join("__recovery"))
                .unwrap()
                .next()
                .is_none(),
        "pre-effect revalidation must fail before merge arms recovery"
    );
}

/// A branch delete publishes its retired row in `main`'s catalog and leaves
/// `main`'s head, schema and table pins as they were. It takes the deleted
/// branch's gate, not `main`'s, so on one handle, as in one server, it lands
/// while a merge into `main` sits between its capture and its publication.
/// The merge must then land too, as a mutation on `main` does: what it read
/// of the target is the target's authority and tables, not `main`'s manifest
/// version. Both checks are covered: a delete parked before the input-capture
/// probe makes that probe stale, and one parked after it reaches only the
/// final re-read before effects.
// contract: merge+branch is not a refused pair (Concurrent operations)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_merge_into_main_lands_over_a_concurrent_branch_delete() {
    let _scenario = FailScenario::setup();
    for seam in [
        &catalog::BRANCH_MERGE_POST_INPUT_TAGS_PRE_PROBE,
        &catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE,
    ] {
        assert_merge_into_main_lands_over_a_branch_delete_at(seam).await;
    }
}

async fn assert_merge_into_main_lands_over_a_branch_delete_at(
    seam: &'static omnigraph::seams::DecideSeam,
) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let main_rows = {
        let db = init_and_load(&dir).await;
        db.branch_create("source").await.unwrap();
        db.branch_create("doomed").await.unwrap();
        for (branch, name) in [("source", "source-only"), ("main", "main-only")] {
            db.mutate(
                branch,
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", name)], &[("$age", 40)]),
            )
            .await
            .unwrap();
        }
        count_rows(&db, "node:Person").await
    };
    let db = Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let main_head = branch_head_commit_id(dir.path(), "main").await.unwrap();
    let merge_rv = helpers::failpoint::Rendezvous::park_first(seam);

    let merge_handle = Arc::clone(&db);
    let merge_task = tokio::spawn(async move { merge_handle.branch_merge("source", "main").await });
    merge_rv.wait_until_reached().await;

    let before = version_main(&db).await.unwrap();
    let delete = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        db.branch_delete("doomed"),
    )
    .await;
    let after = version_main(&db).await;
    // Release before asserting the fixture so a setup failure does not strand
    // the parked merge.
    merge_rv.release();
    delete
        .expect("the branch delete waited for the parked merge")
        .unwrap();
    assert!(
        after.unwrap() > before,
        "the branch delete must publish on main's catalog"
    );
    assert_eq!(
        branch_head_commit_id(dir.path(), "main").await.unwrap(),
        main_head,
        "the branch delete must leave main's head where the merge captured it"
    );

    let merged = merge_task.await.unwrap().unwrap_or_else(|error| {
        panic!(
            "a branch delete at {} refused a merge into main: {error}",
            seam.name()
        )
    });
    assert_eq!(merged.outcome, omnigraph::db::MergeOutcome::Merged);
    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        count_rows(&reopened, "node:Person").await,
        main_rows + 1,
        "the source's row must be on main"
    );
    assert!(
        !reopened
            .branch_list()
            .await
            .unwrap()
            .iter()
            .any(|branch| branch == "doomed")
    );
}

/// Source is a captured immutable input, not part of the target publisher's
/// atomic read set. A later commit on the same source incarnation must not make
/// the merge substitute the newer source head (or reject an otherwise-valid
/// captured snapshot).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_merge_source_advance_keeps_captured_source_parent() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, main_rows) = setup_diverged_merge_branches(&dir).await;
    let merge_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let source_writer = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let source_published = helpers::snapshot_branch(&source_writer, "source")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    let captured_source_head = branch_head_commit_id(dir.path(), "source").await.unwrap();
    let merge_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE);

    let merge_handle = std::sync::Arc::clone(&merge_db);
    let merge_task =
        tokio::spawn(async move { merge_handle.branch_merge("source", "target").await });
    merge_rv.wait_until_reached().await;

    forge_linear_head_from_pin(&source_writer, "source", "node:Person", source_published).await;
    source_writer
        .failpoint_publish_table_head_without_index_rebuild_for_test("source", "node:Person", None)
        .await
        .unwrap();
    let advanced_source_head = branch_head_commit_id(dir.path(), "source").await.unwrap();
    assert_ne!(advanced_source_head, captured_source_head);
    merge_rv.release();

    assert_eq!(
        merge_task.await.unwrap().unwrap().outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&reopened, "target", "node:Person").await,
        main_rows + 2
    );
    let target_head = branch_head_commit_id(dir.path(), "target").await.unwrap();
    let merge_commit = reopened.get_commit(&target_head).await.unwrap();
    assert_eq!(
        merge_commit.merged_parent_commit_id.as_deref(),
        Some(captured_source_head.as_str()),
        "merge lineage must name the source commit captured before planning"
    );
    assert_ne!(
        merge_commit.merged_parent_commit_id.as_deref(),
        Some(advanced_source_head.as_str()),
        "a later source head must never be substituted at publish time"
    );
}

/// A captured merge input may be superseded while another process collects.
/// An acknowledged pointer switch must still name a readable detached pin.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_merge_captured_source_survives_concurrent_cleanup() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(
        Omnigraph::init(
            &uri,
            "node Person {\n    name: String @key\n    age: I32\n}",
        )
        .await
        .unwrap(),
    );
    db.load(
        "main",
        r#"{"type":"Person","data":{"name":"p","age":0}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    for age in [1, 2] {
        db.load(
            "source",
            &format!(r#"{{"type":"Person","data":{{"name":"p","age":{age}}}}}"#),
            LoadMode::Replace,
        )
        .await
        .unwrap();
    }
    let captured = pinned_version(&db, "source", "node:Person").await;
    let person_uri = node_table_uri(&db, "Person").await;
    let captured_path =
        std::path::Path::new(&person_uri).join(format!("_versions/d{captured}.manifest"));
    assert!(captured_path.is_file());
    let captured_source_head = branch_head_commit_id(dir.path(), "source").await.unwrap();
    let merge_db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let rendezvous = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_CANDIDATE_VALIDATION,
    );
    let _no_table_effect = catalog::BRANCH_MERGE_POST_TABLE_EFFECT.fire_always();
    let merge = tokio::spawn(async move { merge_db.branch_merge("source", "target").await });
    rendezvous.wait_until_reached().await;
    let child_uri = uri.clone();
    let child = tokio::task::spawn_blocking(move || {
        run_rfc023_external_writer_action(
            child_uri,
            LoadMode::Replace,
            r#"{"type":"Person","data":{"name":"p","age":3}}"#.to_string(),
            "collector_advance_merge_source",
        )
    })
    .await;
    let captured_survived = captured_path.is_file();
    rendezvous.release();
    let merged = merge.await.unwrap();
    child.unwrap().unwrap();
    eprintln!(
        "captured pin {captured}: present after cleanup={captured_survived}; merge={merged:?}"
    );
    assert_eq!(
        merged.unwrap().outcome,
        omnigraph::db::MergeOutcome::FastForward
    );

    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let published = pinned_version(&reader, "target", "node:Person").await;
    assert_eq!(
        published, captured,
        "the merge is a captured-source pointer switch"
    );
    assert_ne!(
        pinned_version(&reader, "source", "node:Person").await,
        captured
    );
    let target_head = branch_head_commit_id(dir.path(), "target").await.unwrap();
    assert_eq!(
        reader
            .get_commit(&target_head)
            .await
            .unwrap()
            .merged_parent_commit_id
            .as_deref(),
        Some(captured_source_head.as_str()),
    );
    let snapshot = helpers::snapshot_branch(&reader, "target").await.unwrap();
    let person = snapshot.open_dataset("node:Person").await.expect(
        "an acknowledged pointer switch must not publish a detached pin reclaimed during merge",
    );
    assert_eq!(
        person
            .count_rows(Some("age = 2".to_string()))
            .await
            .unwrap(),
        1
    );
}

/// A delete parked at its primary-delete point is overtaken by a concurrent
/// update on the same table from another handle: its first attempt's staging
/// is never published, it reruns on the new head and deletes the row, the
/// linear history never moves, and no sidecar exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn inline_delete_overtaken_reruns_without_publishing_its_first_staging_issue_1331() {
    use std::sync::Arc;

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    let person_uri = node_table_uri(&db, "Person").await;
    let (head_before, pin_before) = person_head_and_published(&db, "main").await;
    {
        let rv = helpers::failpoint::Rendezvous::park_first(
            &catalog::MUTATION_DELETE_NODE_PRE_PRIMARY_DELETE,
        );
        let del_db = Arc::clone(&db);
        let delete = tokio::spawn(async move {
            let delete_params = helpers::params(&[("$name", "Alice")]);
            del_db
                .mutate("main", MUTATION_QUERIES, "remove_person", &delete_params)
                .await
        });
        rv.wait_until_reached().await;
        let concurrent = helpers::session(Omnigraph::open(&uri).await.unwrap());
        mutate_main(
            &concurrent,
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Bob")], &[("$age", 26)]),
        )
        .await
        .expect("concurrent update must land while the delete is parked");
        rv.release();
        delete
            .await
            .unwrap()
            .expect("the overtaken delete reruns on the new head");
    }
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        count_rows(&fresh, "node:Person").await,
        3,
        "the rerun removed Alice"
    );
    assert_eq!(
        person_ages(&fresh, "Bob").await,
        vec![26],
        "the update stays"
    );
    let (_, pin) = person_head_and_published(&fresh, "main").await;
    assert_eq!(
        pin,
        pin_before + 2,
        "the update and the rerun each published one pin"
    );
    assert_person_pin_detached(&fresh, "main", head_before).await;
    assert_eq!(
        helpers::open_dataset_head(&person_uri, None)
            .await
            .version()
            .version,
        head_before,
        "no writer moved the linear history"
    );
}

/// Issue #554 under ADR 0067: a write that dies after its detached effect
/// and before publication leaves no sidecar and no drift; the next writes
/// proceed, the failed row never appears, and every pin stays detached.
#[tokio::test]
#[serial]
async fn interrupted_write_leaves_main_writable_without_recovery_issue_554() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let before = count_rows(&db, "node:Person").await;
    let head_before = helpers::open_dataset_head(&person_uri, None)
        .await
        .version()
        .version;
    {
        let _failpoint = catalog::MUTATION_POST_TABLE_COMMIT.fire_always();
        let err = mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "Eve")], &[("$age", 22)]),
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("injected failpoint triggered: mutation.post_table_commit"),
            "unexpected error: {err}"
        );
    }
    assert!(
        sidecar_operation_ids(dir.path()).is_empty(),
        "a detached effect arms no recovery sidecar"
    );
    assert_eq!(
        count_rows(&db, "node:Person").await,
        before,
        "the failed write is invisible"
    );
    assert_eq!(
        helpers::open_dataset_head(&person_uri, None)
            .await
            .version()
            .version,
        head_before,
        "a detached effect never moves the linear head"
    );

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Frank")], &[("$age", 23)]),
    )
    .await
    .unwrap();
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    mutate_main(
        &fresh,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Grace")], &[("$age", 24)]),
    )
    .await
    .unwrap();
    let names = collect_column_strings(&read_table(&fresh, "node:Person").await, "name");
    assert!(!names.iter().any(|name| name == "Eve"), "{names:?}");
    assert!(
        names.iter().any(|name| name == "Frank") && names.iter().any(|name| name == "Grace"),
        "{names:?}"
    );
    assert_eq!(count_rows(&fresh, "node:Person").await, before + 2);
    assert_person_pin_detached(&fresh, "main", head_before).await;
    assert!(sidecar_operation_ids(dir.path()).is_empty());
}

/// Linear HEAD and published version of a branch's Person table.
async fn person_head_and_published(db: &Omnigraph, branch: &str) -> (u64, u64) {
    let snapshot = if branch == "main" {
        helpers::snapshot_main(db).await.unwrap()
    } else {
        helpers::snapshot_branch(db, branch).await.unwrap()
    };
    let entry = snapshot.dataset("node:Person").unwrap();
    let uri = node_table_uri(db, "Person").await;
    let head = helpers::open_dataset_head_exact(&uri, entry.native_dataset_branch.as_deref()).await;
    (head.version().version, entry.published_dataset_version)
}

/// The branch's Person pin is a detached version and the linear HEAD is
/// still `head_before`: no writer moves it under the detached-only switch.
async fn assert_person_pin_detached(db: &Omnigraph, branch: &str, head_before: u64) {
    let (head, _) = person_head_and_published(db, branch).await;
    assert_eq!(
        head, head_before,
        "{branch}: no writer moves the linear HEAD"
    );
    let pinned = pinned_version(db, branch, "node:Person").await;
    assert!(
        is_detached_version(pinned),
        "{branch}: the Person pin {pinned} is a detached version"
    );
}

/// Publish one Person insert on `branch` and prove its pin is detached.
async fn write_detached_person_pin(db: &Session, branch: &str, name: &str) {
    let (head_before, _) = person_head_and_published(db, branch).await;
    db.mutate(
        branch,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", name)], &[("$age", 30)]),
    )
    .await
    .unwrap();
    assert_person_pin_detached(db, branch, head_before).await;
}

/// A failure between the detached index commit and publication leaves the
/// graph unchanged: no sidecar, no linear movement, no pin; the next pass
/// rebuilds and publishes a detached pin.
#[tokio::test]
#[serial]
async fn ensure_indices_failure_before_publish_leaves_no_residue() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = graph_with_unbuilt_indexes(dir.path().to_str().unwrap()).await;
    let before = person_head_and_published(&db, "main").await;
    let version = helpers::version_main(&db).await.unwrap();
    {
        let _failpoint = catalog::ENSURE_INDICES_POST_TABLE_EFFECT.fire_always();
        let err = db.ensure_indices_as(None).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("injected failpoint triggered: ensure_indices.post_table_effect"),
            "unexpected error: {err}"
        );
    }
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    assert_eq!(person_head_and_published(&db, "main").await, before);
    assert_eq!(helpers::version_main(&db).await.unwrap(), version);

    db.ensure_indices_as(None).await.unwrap();
    assert_person_pin_detached(&db, "main", before.0).await;
    assert_eq!(
        person_head_and_published(&db, "main").await.1,
        before.1 + 1,
        "the retry publishes one index pin"
    );
}

const SEARCH_SCHEMA: &str = include_str!("fixtures/search.pg");
const SEARCH_DATA: &str = include_str!("fixtures/search.jsonl");
const SEARCH_QUERIES: &str = include_str!("fixtures/search.gq");

/// HEAD and published version of the Doc table on `branch`.
async fn doc_head_and_published(db: &Omnigraph, branch: &str) -> (u64, u64) {
    let snapshot = if branch == "main" {
        helpers::snapshot_main(db).await.unwrap()
    } else {
        helpers::snapshot_branch(db, branch).await.unwrap()
    };
    let entry = snapshot.dataset("node:Doc").unwrap();
    let uri = node_table_uri(db, "Doc").await;
    let head = helpers::open_dataset_head_exact(&uri, entry.native_dataset_branch.as_deref()).await;
    (head.version().version, entry.published_dataset_version)
}

async fn search_titles(db: &Session, branch: &str, term: &str) -> Vec<String> {
    let result = if branch == "main" {
        helpers::query_main(db, SEARCH_QUERIES, "text_search", &params(&[("$q", term)]))
            .await
            .unwrap()
    } else {
        helpers::query_branch(
            db,
            branch,
            SEARCH_QUERIES,
            "text_search",
            &params(&[("$q", term)]),
        )
        .await
        .unwrap()
    };
    let mut titles = helpers::first_column_sorted(&result);
    titles.sort();
    titles
}

/// A full-text rebuild on a branch stages on the inherited Doc table: the
/// branch keeps main's registration shape with its own detached pin, and
/// main is untouched.
#[tokio::test]
#[serial]
async fn full_text_rebuild_on_a_branch_stages_on_the_inherited_table() {
    use omnigraph::loader::LoadMode;
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, SEARCH_SCHEMA).await.unwrap());
    db.load_jsonl(SEARCH_DATA, LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    db.branch_create("rebuild").await.unwrap();
    let main_before = doc_head_and_published(&db, "main").await;
    let main_entry = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Doc")
        .unwrap()
        .clone();
    let main_pin = pinned_version(&db, "main", "node:Doc").await;
    let branch_version = helpers::version_branch(&db, "rebuild").await.unwrap();

    db.rebuild_full_text_indices_on_as("rebuild", None)
        .await
        .expect("a branch rebuild stages on the inherited table and never forks");
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    let rebuilt = helpers::snapshot_branch(&db, "rebuild").await.unwrap();
    let rebuilt_entry = rebuilt.dataset("node:Doc").unwrap();
    assert_eq!(rebuilt_entry.dataset_path, main_entry.dataset_path);
    assert_eq!(
        rebuilt_entry.native_dataset_branch, main_entry.native_dataset_branch,
        "the branch keeps the inherited registration: the rebuild never forks"
    );
    assert!(main_entry.native_dataset_branch.is_none());
    assert!(helpers::version_branch(&db, "rebuild").await.unwrap() > branch_version);
    let rebuilt_pin = pinned_version(&db, "rebuild", "node:Doc").await;
    assert!(is_detached_version(rebuilt_pin), "{rebuilt_pin}");
    assert_ne!(
        rebuilt_pin, main_pin,
        "the rebuild publishes its own detached pin"
    );
    assert_eq!(
        doc_head_and_published(&db, "rebuild").await.0,
        main_before.0,
        "the rebuild never moves the linear HEAD"
    );
    assert_eq!(doc_head_and_published(&db, "main").await, main_before);
    assert_eq!(pinned_version(&db, "main", "node:Doc").await, main_pin);
    assert!(!search_titles(&db, "rebuild", "Machine").await.is_empty());
}

/// The next write extends a published detached pin after a lost acknowledgement.
async fn assert_write_detached_pin_survives_next_write(uri: &str) {
    let db = helpers::session(Omnigraph::init(uri, helpers::TEST_SCHEMA).await.unwrap());
    let head_before = person_head_and_published(&db, "main").await.0;
    {
        let _failpoint = catalog::GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT.fire_once_at(1);
        let error = db
            .load_jsonl(
                r#"{"type":"Person","data":{"name":"Alice","age":30}}
{"type":"Company","data":{"name":"Acme"}}
"#,
                LoadMode::Replace,
            )
            .await
            .expect_err("publication landed before its acknowledgement was lost");
        assert!(
            error
                .to_string()
                .contains("graph_publish.after_manifest_commit"),
            "the publication boundary must be reached: {error}"
        );
    }
    assert_person_pin_detached(&db, "main", head_before).await;
    let first_pin = pinned_version(&db, "main", "node:Person").await;
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 1);
    assert_eq!(helpers::count_rows(&db, "node:Company").await, 1);

    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"Bob","age":25}}
"#,
        LoadMode::Replace,
    )
    .await
    .expect("the next write extends the detached pin");
    assert_person_pin_detached(&db, "main", head_before).await;
    assert_ne!(pinned_version(&db, "main", "node:Person").await, first_pin);
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 2);
    assert_eq!(helpers::count_rows(&db, "node:Company").await, 1);

    drop(db);
    let db = helpers::session(Omnigraph::open(uri).await.unwrap());
    assert_person_pin_detached(&db, "main", head_before).await;
    assert_eq!(helpers::count_rows(&db, "node:Person").await, 2);
    assert_eq!(helpers::count_rows(&db, "node:Company").await, 1);
}

/// Compaction and a later write keep their detached pins across a lost acknowledgement.
async fn assert_optimize_detached_pin_survives_next_write(uri: &str) {
    let db = helpers::session(Omnigraph::init(uri, helpers::TEST_SCHEMA).await.unwrap());
    db.load_jsonl(helpers::TEST_DATA, LoadMode::Overwrite)
        .await
        .unwrap();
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
    let rows = helpers::count_rows(&db, "node:Person").await;
    let head_before = person_head_and_published(&db, "main").await.0;
    let before_pin = pinned_version(&db, "main", "node:Person").await;
    {
        let _failpoint = catalog::GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT.fire_once_at(1);
        let error = db
            .optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .expect_err("compaction published before its acknowledgement was lost");
        assert!(
            error
                .to_string()
                .contains("graph_publish.after_manifest_commit"),
            "the publication boundary must be reached: {error}"
        );
    }
    assert_person_pin_detached(&db, "main", head_before).await;
    let compacted_pin = pinned_version(&db, "main", "node:Person").await;
    assert_ne!(compacted_pin, before_pin, "Person must actually compact");
    assert_eq!(helpers::count_rows(&db, "node:Person").await, rows);

    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"AfterOptimize","age":25}}
"#,
        LoadMode::Replace,
    )
    .await
    .expect("the next write extends the compacted detached pin");
    assert_person_pin_detached(&db, "main", head_before).await;
    assert_ne!(
        pinned_version(&db, "main", "node:Person").await,
        compacted_pin
    );
    assert_eq!(helpers::count_rows(&db, "node:Person").await, rows + 1);

    drop(db);
    let db = helpers::session(Omnigraph::open(uri).await.unwrap());
    assert_eq!(helpers::count_rows(&db, "node:Person").await, rows + 1);
    assert_person_pin_detached(&db, "main", head_before).await;
}

/// A Blob put and a Blob clear whose publication acknowledgement is lost are
/// published exactly once: the caller's retry with its old validator is
/// refused, the cell reads the same from the writer's handle and a fresh
/// one, and the same handle writes again once the fault stops.
#[tokio::test]
#[serial]
async fn blob_put_and_clear_publish_once_through_a_lost_acknowledgement() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = seed_blob_write_graph(&uri).await;
    let original = blob_etag(&db, "main", readme("content")).await;
    let before = main_commit_count(&db).await;

    {
        let _failpoint = catalog::GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT.fire_once_at(1);
        let error = db
            .put_blob_at_as(
                "main",
                readme("content"),
                Bytes::from_static(b"Published"),
                Some(BlobPrecondition::Tags(vec![original.clone()])),
                None,
            )
            .await
            .expect_err("the acknowledgement is lost after publication");
        assert!(
            error
                .to_string()
                .contains("graph_publish.after_manifest_commit"),
            "the publication boundary must be reached: {error}"
        );
    }
    assert_eq!(
        main_commit_count(&db).await,
        before + 1,
        "published exactly once"
    );
    let published = blob_etag(&db, "main", readme("content")).await;
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        blob_etag(&fresh, "main", readme("content")).await,
        published
    );
    for handle in [&db, &fresh] {
        assert_eq!(
            read_managed_blob_bytes(handle, ReadTarget::branch("main"), readme("content")).await,
            b"Published"
        );
    }
    let retry = db
        .put_blob_at_as(
            "main",
            readme("content"),
            Bytes::from_static(b"Published"),
            Some(BlobPrecondition::Tags(vec![original])),
            None,
        )
        .await
        .expect_err("a retry with the old validator finds the published value");
    assert!(
        matches!(&retry, OmniError::BlobWritePreconditionFailed { current_etag: Some(current) }
            if current == published.as_str()),
        "{retry:?}"
    );
    assert_eq!(
        main_commit_count(&db).await,
        before + 1,
        "the retry published nothing"
    );

    {
        let _failpoint = catalog::GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT.fire_once_at(1);
        db.clear_blob_at_as(
            "main",
            readme("content"),
            Some(BlobPrecondition::Tags(vec![published.clone()])),
            None,
        )
        .await
        .expect_err("the clear's acknowledgement is lost after publication");
    }
    assert_eq!(
        main_commit_count(&db).await,
        before + 2,
        "the clear published exactly once"
    );
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    for handle in [&db, &fresh] {
        let error = handle
            .read_blob_at(ReadTarget::branch("main"), readme("content"))
            .await
            .expect_err("a cleared cell has no value and no validator");
        assert!(
            matches!(&error, OmniError::Manifest(manifest) if manifest.kind == ManifestErrorKind::NotFound),
            "{error:?}"
        );
    }
    let retry = db
        .put_blob_at_as(
            "main",
            readme("content"),
            Bytes::from_static(b"again"),
            Some(BlobPrecondition::Tags(vec![published])),
            None,
        )
        .await
        .expect_err("the cleared cell rejects its old validator");
    assert!(
        matches!(
            &retry,
            OmniError::BlobWritePreconditionFailed { current_etag: None }
        ),
        "{retry:?}"
    );
    assert!(matches!(
        db.clear_blob_at_as("main", readme("content"), None, None)
            .await
            .unwrap(),
        BlobWriteOutcome::Null { commit: None }
    ));
    assert_eq!(
        main_commit_count(&db).await,
        before + 2,
        "no duplicate clear"
    );

    let BlobWriteOutcome::Managed { etag, .. } = db
        .put_blob_at_as(
            "main",
            readme("content"),
            Bytes::from_static(b"Next"),
            None,
            None,
        )
        .await
        .expect("the same handle writes again once the fault stops")
    else {
        panic!("a put stores a managed value");
    };
    assert_eq!(etag, blob_etag(&fresh, "main", readme("content")).await);
    assert_eq!(
        read_managed_blob_bytes(&fresh, ReadTarget::branch("main"), readme("preview")).await,
        b"P0",
        "every write carried the preview"
    );
}

/// Exercise both shared backend contracts locally even without configured cloud fixtures.
#[tokio::test]
#[serial]
async fn local_detached_backend_contracts_survive_lost_ack_and_next_write() {
    let _scenario = FailScenario::setup();
    let write = tempfile::tempdir().unwrap();
    assert_write_detached_pin_survives_next_write(write.path().to_str().unwrap()).await;
    let optimize = tempfile::tempdir().unwrap();
    assert_optimize_detached_pin_survives_next_write(optimize.path().to_str().unwrap()).await;
}

/// Detached write retention on RustFS/S3, when its existing test bucket is configured.
#[tokio::test]
#[serial]
async fn s3_write_detached_pin_survives_next_write() {
    let Some(uri) = helpers::s3_test_graph_uri("failpoints") else {
        eprintln!(
            "skipping s3_write_detached_pin_survives_next_write: OMNIGRAPH_S3_TEST_BUCKET is not set"
        );
        return;
    };
    let _scenario = FailScenario::setup();
    assert_write_detached_pin_survives_next_write(&uri).await;
}

/// Detached compaction retention on RustFS/S3, when its test bucket is configured.
#[tokio::test]
#[serial]
async fn s3_optimize_detached_pin_survives_next_write() {
    let Some(uri) = helpers::s3_test_graph_uri("failpoints") else {
        eprintln!(
            "skipping s3_optimize_detached_pin_survives_next_write: OMNIGRAPH_S3_TEST_BUCKET is not set"
        );
        return;
    };
    let _scenario = FailScenario::setup();
    assert_optimize_detached_pin_survives_next_write(&uri).await;
}

/// A fresh graph root under the configured Azurite container.
fn azure_test_graph_uri(name: &str) -> Option<String> {
    let container = std::env::var("OMNIGRAPH_AZURE_TEST_CONTAINER").ok()?;
    Some(format!(
        "az://{container}/engine-failpoints/{name}-{}",
        ulid::Ulid::new()
    ))
}

/// Delete the fixture's graph prefix from the configured Azurite container.
async fn delete_azure_graph(uri: &str) {
    omnigraph_storage::storage_for_uri(uri)
        .unwrap()
        .delete_prefix(uri)
        .await
        .unwrap();
}

/// Detached write retention on configured Azure/Azurite, followed by fixture cleanup.
#[tokio::test]
#[serial]
async fn azure_write_detached_pin_survives_next_write() {
    let Some(uri) = azure_test_graph_uri("write-detached-pin") else {
        eprintln!("skipping Azure write detached pin: OMNIGRAPH_AZURE_TEST_CONTAINER is not set");
        return;
    };
    let _scenario = FailScenario::setup();
    assert_write_detached_pin_survives_next_write(&uri).await;
    delete_azure_graph(&uri).await;
}

/// Detached compaction retention on configured Azure/Azurite, followed by fixture cleanup.
#[tokio::test]
#[serial]
async fn azure_optimize_detached_pin_survives_next_write() {
    let Some(uri) = azure_test_graph_uri("optimize-detached-pin") else {
        eprintln!(
            "skipping Azure optimize detached pin: OMNIGRAPH_AZURE_TEST_CONTAINER is not set"
        );
        return;
    };
    let _scenario = FailScenario::setup();
    assert_optimize_detached_pin_survives_next_write(&uri).await;
    delete_azure_graph(&uri).await;
}
/// Atomic schema publication on configured Azure/Azurite, followed by fixture cleanup.
#[tokio::test]
#[serial]
async fn azure_schema_apply_post_commit_failure_leaves_readable_contract() {
    let Some(uri) = azure_test_graph_uri("schema-apply-post-commit") else {
        eprintln!(
            "skipping Azure atomic schema publication: OMNIGRAPH_AZURE_TEST_CONTAINER is not set"
        );
        return;
    };
    let _scenario = FailScenario::setup();
    assert_schema_apply_post_commit_failure_leaves_readable_contract(&uri).await;
    delete_azure_graph(&uri).await;
}

/// Person HEAD and published version on `branch`, with the linear HEAD read
/// from the ref the entry names.
async fn person_versions(db: &Omnigraph, branch: &str) -> (u64, u64) {
    person_head_and_published(db, branch).await
}

/// ADR 0067: a merge failure anywhere between its first detached chunk and
/// its publication leaves the target exactly as it was: no sidecar, no
/// linear movement, no pin; the chain is reclaimable garbage and the retry
/// publishes the complete delta. `scenario` selects the fast-forward adopt
/// path or the three-way rewrite path; `seam` the window.
async fn assert_partial_merge_leaves_no_residue(
    scenario: MergeScenario,
    seam: &'static omnigraph::seams::DecideSeam,
) {
    let carol_ages = |batches: &[RecordBatch]| {
        batches
            .iter()
            .flat_map(|batch| {
                let names = batch
                    .column_by_name("name")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let ages = batch
                    .column_by_name("age")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .filter(|&row| names.value(row) == "carol")
                    .map(|row| ages.value(row))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    // Seed main {alice, carol, dave}; on `feature` add bob, bump carol, remove
    // dave. For Rewrite, also move main past base so the table classifies
    // RewriteMerged instead of a fast-forward AdoptWithDelta.
    let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"Person\",\"data\":{\"name\":\"alice\",\"age\":30}}\n\
         {\"type\":\"Person\",\"data\":{\"name\":\"carol\",\"age\":50}}\n\
         {\"type\":\"Person\",\"data\":{\"name\":\"dave\",\"age\":60}}\n",
        LoadMode::Append,
    )
    .await
    .unwrap();
    db.branch_create("feature").await.unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "bob")], &[("$age", 40)]),
    )
    .await
    .unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "carol")], &[("$age", 55)]),
    )
    .await
    .unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "remove_person",
        &mixed_params(&[("$name", "dave")], &[]),
    )
    .await
    .unwrap();
    if matches!(scenario, MergeScenario::Rewrite) {
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "alice")], &[("$age", 35)]),
        )
        .await
        .unwrap();
    }
    let before = person_versions(&db, "main").await;
    assert!(
        is_detached_version(pinned_version(&db, "main", "node:Person").await),
        "fixture main's pin is a detached version"
    );

    {
        let _fp = seam.fire_always();
        let err = db.branch_merge("feature", "main").await.unwrap_err();
        assert!(
            err.to_string().contains(seam.name()),
            "expected the injected failpoint {}, got: {err}",
            seam.name()
        );
        assert!(
            !matches!(err, OmniError::RecoveryRequired { .. }),
            "a failed detached merge owns no recovery: {err}"
        );
    }
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    assert_eq!(
        person_versions(&db, "main").await,
        before,
        "the chain moved neither HEAD nor the pin at {}",
        seam.name()
    );
    assert_eq!(
        sorted_person_names(&db).await,
        vec!["alice", "carol", "dave"],
        "main is unchanged after a failure at {}",
        seam.name()
    );
    assert_eq!(carol_ages(&read_table(&db, "node:Person").await), [50]);

    db.branch_merge("feature", "main").await.unwrap();
    assert_eq!(
        sorted_person_names(&db).await,
        vec!["alice", "bob", "carol"],
        "the retry after {} applies the full delta",
        seam.name()
    );
    assert_eq!(carol_ages(&read_table(&db, "node:Person").await), [55]);
    let after = person_versions(&db, "main").await;
    assert_person_pin_detached(&db, "main", before.0).await;
    assert!(after.1 > before.1);
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        sorted_person_names(&fresh).await,
        vec!["alice", "bob", "carol"]
    );
}

/// A merge onto an unadvanced main is a pointer switch: `seam`, a window of
/// the materializing adopt chain, is never reached, nothing is staged, and
/// main takes the source's pin with its `dataset_path` unchanged.
async fn assert_merge_onto_main_is_a_pointer_switch(seam: &'static omnigraph::seams::DecideSeam) {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(Omnigraph::init(&uri, helpers::TEST_SCHEMA).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"Person\",\"data\":{\"name\":\"alice\",\"age\":30}}\n\
         {\"type\":\"Person\",\"data\":{\"name\":\"carol\",\"age\":50}}\n\
         {\"type\":\"Person\",\"data\":{\"name\":\"dave\",\"age\":60}}\n",
        LoadMode::Append,
    )
    .await
    .unwrap();
    db.branch_create("feature").await.unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "bob")], &[("$age", 40)]),
    )
    .await
    .unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "set_age",
        &mixed_params(&[("$name", "carol")], &[("$age", 55)]),
    )
    .await
    .unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "remove_person",
        &mixed_params(&[("$name", "dave")], &[]),
    )
    .await
    .unwrap();
    let source_entry = helpers::snapshot_branch(&db, "feature")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    let source_pin = pinned_version(&db, "feature", "node:Person").await;
    let main_entry = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    let before = person_versions(&db, "main").await;

    let probes = MergeWriteProbes::default();
    {
        let _fp = seam.fire_always();
        assert_eq!(
            with_merge_write_probes(probes.clone(), db.branch_merge("feature", "main"))
                .await
                .unwrap()
                .outcome,
            omnigraph::db::MergeOutcome::FastForward,
            "a merge onto main never reaches {}",
            seam.name()
        );
    }
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    assert_eq!(probes.stage_append_calls(), 0);
    assert_eq!(probes.stage_merge_insert_calls(), 0);
    assert_eq!(probes.stage_fenced_insert_calls(), 0);
    assert_eq!(probes.stage_known_present_update_calls(), 0);
    let merged_entry = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    assert_eq!(merged_entry.dataset_path, main_entry.dataset_path);
    assert_eq!(
        merged_entry.published_dataset_version,
        source_entry.published_dataset_version
    );
    assert_eq!(
        pinned_version(&db, "main", "node:Person").await,
        source_pin,
        "main takes the source's detached pin"
    );
    assert_person_pin_detached(&db, "main", before.0).await;
    assert_eq!(
        sorted_person_names(&db).await,
        vec!["alice", "bob", "carol"]
    );
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        sorted_person_names(&fresh).await,
        vec!["alice", "bob", "carol"]
    );
}

#[tokio::test]
#[serial]
async fn branch_merge_onto_main_never_reaches_adopt_after_append() {
    assert_merge_onto_main_is_a_pointer_switch(
        &catalog::BRANCH_MERGE_ADOPT_AFTER_APPEND_PRE_UPSERT,
    )
    .await;
}

#[tokio::test]
#[serial]
async fn branch_merge_onto_main_never_reaches_adopt_after_upsert() {
    assert_merge_onto_main_is_a_pointer_switch(
        &catalog::BRANCH_MERGE_ADOPT_AFTER_UPSERT_PRE_DELETE,
    )
    .await;
}

#[tokio::test]
#[serial]
async fn branch_merge_rewrite_partial_after_insert_leaves_no_residue() {
    assert_partial_merge_leaves_no_residue(
        MergeScenario::Rewrite,
        &catalog::BRANCH_MERGE_REWRITE_AFTER_INSERT_PRE_UPDATE,
    )
    .await;
}

#[tokio::test]
#[serial]
async fn branch_merge_rewrite_partial_after_merge_leaves_no_residue() {
    assert_partial_merge_leaves_no_residue(
        MergeScenario::Rewrite,
        &catalog::BRANCH_MERGE_REWRITE_AFTER_MERGE_PRE_DELETE,
    )
    .await;
}

#[tokio::test]
#[serial]
async fn branch_merge_rewrite_partial_after_delete_leaves_no_residue() {
    assert_partial_merge_leaves_no_residue(
        MergeScenario::Rewrite,
        &catalog::BRANCH_MERGE_REWRITE_AFTER_DELETE_PRE_CONFIRM,
    )
    .await;
}

#[tokio::test]
#[serial]
async fn branch_merge_failure_after_table_effects_leaves_no_residue() {
    assert_partial_merge_leaves_no_residue(
        MergeScenario::Rewrite,
        &catalog::BRANCH_MERGE_POST_TABLE_EFFECT,
    )
    .await;
}

#[tokio::test]
#[serial]
async fn branch_merge_failure_before_publish_leaves_no_residue() {
    assert_partial_merge_leaves_no_residue(
        MergeScenario::Adopt,
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    )
    .await;
}

/// A multi-chunk merge onto an unadvanced main is a pointer switch: the
/// between-chunk `seam` is never reached and main takes the source's pin
/// without moving the linear HEAD.
async fn assert_multichunk_merge_onto_main_is_a_pointer_switch(
    uri: &str,
    person_uri: &str,
    seam: &'static omnigraph::seams::DecideSeam,
    rows_before: usize,
    rows_after: usize,
) {
    let dir = std::path::Path::new(uri);
    let db = helpers::session(Omnigraph::open(uri).await.unwrap());
    let source_entry = helpers::snapshot_branch(&db, "feature")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    let source_pin = pinned_version(&db, "feature", "node:Person").await;
    let main_path = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .dataset_path
        .clone();
    let head_before = helpers::open_dataset_head_exact(person_uri, None)
        .await
        .version()
        .version;
    assert_eq!(helpers::count_rows(&db, "node:Person").await, rows_before);
    {
        let _fp = seam.fire_always();
        assert_eq!(
            db.branch_merge("feature", "main").await.unwrap().outcome,
            omnigraph::db::MergeOutcome::FastForward,
            "a merge onto main never reaches {}",
            seam.name()
        );
    }
    assert!(sidecar_operation_ids(dir).is_empty());
    assert_eq!(helpers::count_rows(&db, "node:Person").await, rows_after);
    let merged_entry = helpers::snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    assert_eq!(merged_entry.dataset_path, main_path);
    assert_eq!(
        merged_entry.published_dataset_version,
        source_entry.published_dataset_version
    );
    assert_eq!(
        pinned_version(&db, "main", "node:Person").await,
        source_pin,
        "main takes the source's detached pin"
    );
    assert_person_pin_detached(&db, "main", head_before).await;
}

#[tokio::test]
#[serial]
async fn branch_merge_multichunk_insert_onto_main_never_reaches_the_chunk_seam() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, person_uri, _) = setup_branch_merge_multichunk_adopt(&dir).await;
    assert_multichunk_merge_onto_main_is_a_pointer_switch(
        &uri,
        &person_uri,
        &catalog::BRANCH_MERGE_ADOPT_BETWEEN_INSERT_CHUNKS,
        1,
        8192 + 2,
    )
    .await;
}

#[tokio::test]
#[serial]
async fn branch_merge_multichunk_delete_onto_main_never_reaches_the_chunk_seam() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, person_uri, _) = setup_branch_merge_multichunk_delete(&dir).await;
    assert_multichunk_merge_onto_main_is_a_pointer_switch(
        &uri,
        &person_uri,
        &catalog::BRANCH_MERGE_BETWEEN_DELETE_CHUNKS,
        8192 + 2,
        1,
    )
    .await;
}

/// A target that advances after the merge's detached effects makes the merge
/// lose its manifest CAS: the winner's state stays, the chain is garbage, no
/// sidecar exists, and a retry merges over the winner. The winner publishes
/// through the test-only publisher that bypasses the process-local queues
/// the parked merge holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_merge_loses_the_manifest_cas_after_detached_effects() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, main_rows) = setup_diverged_merge_branches(&dir).await;
    let merge_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let winner = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let before = person_versions(&winner, "target").await;

    let merge_rv = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    );
    let merge_handle = std::sync::Arc::clone(&merge_db);
    let merge_task =
        tokio::spawn(async move { merge_handle.branch_merge("source", "target").await });
    merge_rv.wait_until_reached().await;
    let winner_head = forge_linear_head_from_pin(&winner, "target", "node:Person", before.1).await;
    winner
        .failpoint_publish_table_head_without_index_rebuild_for_test("target", "node:Person", None)
        .await
        .unwrap();
    merge_rv.release();

    let error = merge_task
        .await
        .unwrap()
        .expect_err("a target advance after the detached effects loses the merge's CAS");
    assert!(
        matches!(&error, OmniError::Manifest(manifest) if manifest.kind == ManifestErrorKind::Conflict),
        "{error}"
    );
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    assert_eq!(
        helpers::count_rows_branch(&winner, "target", "node:Person").await,
        main_rows + 1,
        "only the fixture's target row is visible"
    );
    let after = person_versions(&winner, "target").await;
    assert_eq!(
        after,
        (winner_head, winner_head),
        "the winner's linear pin stands"
    );

    merge_db.branch_merge("source", "target").await.unwrap();
    assert_eq!(
        helpers::count_rows_branch(&winner, "target", "node:Person").await,
        main_rows + 2
    );
    assert_person_pin_detached(&winner, "target", winner_head).await;
}

/// A foreign linear commit that lands on the target's table after the
/// merge's detached effects does not block the merge: the merge publishes
/// one detached pin, and no later write moves the linear history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_merge_foreign_linear_commit_after_effects_does_not_block_the_merge() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, main_rows) = setup_diverged_merge_branches(&dir).await;
    let merge_db = std::sync::Arc::new(helpers::session(Omnigraph::open(&uri).await.unwrap()));
    let observer = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let before = person_versions(&observer, "target").await;
    let person_uri = node_table_uri(&observer, "Person").await;

    let merge_rv = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    );
    let merge_handle = std::sync::Arc::clone(&merge_db);
    let merge_task =
        tokio::spawn(async move { merge_handle.branch_merge("source", "target").await });
    merge_rv.wait_until_reached().await;
    let mut raw = helpers::open_dataset_head_exact(&person_uri, None).await;
    helpers::lance_delete_inline(&mut raw, "1 = 2").await;
    let foreign = raw.version().version;
    assert_eq!(
        foreign,
        before.0 + 1,
        "the foreign commit is linear history"
    );
    merge_rv.release();

    merge_task
        .await
        .unwrap()
        .expect("the merge publishes over a foreign linear commit");
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    let after = person_versions(&observer, "target").await;
    assert_eq!(after.1, before.1 + 1, "the merge publishes one pin");
    assert_person_pin_detached(&observer, "target", foreign).await;
    assert_eq!(
        helpers::count_rows_branch(&observer, "target", "node:Person").await,
        main_rows + 2,
        "reads serve the merged rows through the pin"
    );

    observer
        .mutate(
            "target",
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "behind-the-block")], &[("$age", 45)]),
        )
        .await
        .unwrap();
    assert_eq!(
        helpers::count_rows_branch(&observer, "target", "node:Person").await,
        main_rows + 3
    );
    let later = person_versions(&observer, "target").await;
    assert_eq!(later.0, after.0, "the later write moves no linear history");
    assert_eq!(later.1, after.1 + 1, "the later write publishes one pin");
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&fresh, "target", "node:Person").await,
        main_rows + 3
    );
}

/// A three-way merge into a named target stages on the inherited table: the
/// target keeps the inherited registration shape under its own detached pin.
#[tokio::test]
#[serial]
async fn branch_merge_into_a_named_target_stages_on_the_inherited_table() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    let main_rows = helpers::count_rows(&db, "node:Person").await;
    db.branch_create("source").await.unwrap();
    db.branch_create("donor").await.unwrap();
    db.mutate(
        "donor",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "target-inherited")], &[("$age", 38)]),
    )
    .await
    .unwrap();
    db.branch_create_from(ReadTarget::branch("donor"), "target")
        .await
        .unwrap();
    let inherited = helpers::snapshot_branch(&db, "target").await.unwrap();
    let inherited_entry = inherited.dataset("node:Person").unwrap().clone();
    db.mutate(
        "source",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "source-first-touch")], &[("$age", 37)]),
    )
    .await
    .unwrap();

    let inherited_pin = pinned_version(&db, "target", "node:Person").await;
    let (head_before, _) = person_versions(&db, "target").await;
    assert_eq!(
        db.branch_merge("source", "target").await.unwrap().outcome,
        omnigraph::db::MergeOutcome::Merged,
        "a merge into a named target whose target advanced is a three-way merge"
    );
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    let merged = helpers::snapshot_branch(&db, "target").await.unwrap();
    let merged_entry = merged.dataset("node:Person").unwrap();
    assert!(inherited_entry.native_dataset_branch.is_none());
    assert_eq!(
        merged_entry.native_dataset_branch, inherited_entry.native_dataset_branch,
        "the target keeps the inherited registration: the merge never forks"
    );
    assert_eq!(merged_entry.dataset_path, inherited_entry.dataset_path);
    assert!(merged_entry.published_dataset_version > inherited_entry.published_dataset_version);
    assert_ne!(
        pinned_version(&db, "target", "node:Person").await,
        inherited_pin,
        "the merge publishes its own detached pin"
    );
    assert_person_pin_detached(&db, "target", head_before).await;
    assert_eq!(
        helpers::count_rows_branch(&db, "target", "node:Person").await,
        main_rows + 2
    );
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&fresh, "target", "node:Person").await,
        main_rows + 2
    );
}

/// A fast-forward pointer merge adopts the source's entry as it is: the same
/// detached pin is then registered on both branches, reads on the target
/// serve it, and the next writer of the target writes behind it.
#[tokio::test]
#[serial]
async fn branch_merge_pointer_adoption_carries_the_source_pin() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::init_and_load(&dir).await;
    let main_rows = helpers::count_rows(&db, "node:Person").await;
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    write_detached_person_pin(&db, "source", "pointer-source").await;
    let source_entry = helpers::snapshot_branch(&db, "source")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    let source_pin = pinned_version(&db, "source", "node:Person").await;

    assert_eq!(
        db.branch_merge("source", "target").await.unwrap().outcome,
        omnigraph::db::MergeOutcome::FastForward
    );
    assert!(sidecar_operation_ids(dir.path()).is_empty());
    let target_entry = helpers::snapshot_branch(&db, "target")
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    assert_eq!(
        target_entry.native_dataset_branch,
        source_entry.native_dataset_branch
    );
    assert_eq!(
        target_entry.published_dataset_version,
        source_entry.published_dataset_version
    );
    assert_eq!(
        helpers::count_rows_branch(&db, "target", "node:Person").await,
        main_rows + 1,
        "the target serves the source's pin"
    );
    assert_eq!(
        pinned_version(&db, "target", "node:Person").await,
        source_pin,
        "the adopted pin is the source's detached version"
    );

    db.mutate(
        "target",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "target-writer")], &[("$age", 21)]),
    )
    .await
    .unwrap();
    let fresh = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&fresh, "target", "node:Person").await,
        main_rows + 2
    );
    assert_eq!(
        helpers::count_rows_branch(&fresh, "source", "node:Person").await,
        main_rows + 1
    );
}

// Review-only repros for the ADR 0067 stack. Reuse the failure-window fixtures.

/// ADR 0067: a handle whose snapshot predates another handle's write holds
/// a stale read set: its write reprepares from the current manifest instead
/// of being refused as a conflict.
#[tokio::test]
#[serial]
async fn rfc_0067_stale_handle_write_after_another_write_reprepares() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let first = init_and_load(&dir).await;
    let second = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let stale = helpers::snapshot_main(&second).await.unwrap();
    write_detached_person_pin(&first, "main", "first-writer").await;
    let (_, published) = person_head_and_published(&first, "main").await;
    assert_eq!(
        published,
        stale
            .dataset("node:Person")
            .unwrap()
            .published_dataset_version
            + 1,
        "the first write published one pin past the stale handle's registration"
    );
    mutate_main(
        &second,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "second-writer")], &[("$age", 31)]),
    )
    .await
    .expect("a stale handle reprepares instead of refusing with drift");
    let names = collect_column_strings(&read_table(&second, "node:Person").await, "name");
    assert!(names.contains(&"first-writer".to_string()), "{names:?}");
    assert!(names.contains(&"second-writer".to_string()), "{names:?}");
}

#[tokio::test]
#[serial]
async fn rfc_0067_detached_pin_diff_keeps_the_acknowledged_insert() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before = helpers::snapshot_id(&db, "main").await.unwrap();
    write_detached_person_pin(&db, "main", "detached-diff").await;
    assert!(
        collect_column_strings(&read_table(&db, "node:Person").await, "name")
            .contains(&"detached-diff".to_string())
    );
    let after = helpers::snapshot_id(&db, "main").await.unwrap();
    let changes = helpers::graph_diff(
        &db,
        before.as_str(),
        after.as_str(),
        &omnigraph::changes::ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        changes.stats.inserts, 1,
        "acknowledged insert absent from public diff: {changes:?}"
    );
}

#[tokio::test]
#[serial]
async fn rfc_0067_foreign_linear_commit_diff_keeps_the_acknowledged_insert() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    write_detached_person_pin(&db, "main", "blocked-diff-first").await;
    let person_uri = node_table_uri(&db, "Person").await;
    let mut raw = helpers::open_dataset_head_exact(&person_uri, None).await;
    helpers::lance_delete_inline(&mut raw, "1 = 2").await;
    let before = helpers::snapshot_id(&db, "main").await.unwrap();
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "blocked-diff-second")], &[("$age", 31)]),
    )
    .await
    .unwrap();
    let after = helpers::snapshot_id(&db, "main").await.unwrap();
    assert!(
        collect_column_strings(&read_table(&db, "node:Person").await, "name")
            .contains(&"blocked-diff-second".to_string())
    );
    let changes = helpers::graph_diff(
        &db,
        before.as_str(),
        after.as_str(),
        &omnigraph::changes::ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        changes.stats.inserts, 1,
        "acknowledged chain insert absent from public diff: {changes:?}"
    );
}

#[tokio::test]
#[serial]
async fn rfc_0067_cleanup_reaps_aged_surplus_detached_manifests() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    for name in ["reap-one", "reap-two", "reap-three"] {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", 31)]),
        )
        .await
        .unwrap();
    }
    let person_uri = node_table_uri(&db, "Person").await;
    let raw = helpers::open_dataset_head_exact(&person_uri, None).await;
    let before = raw.list_detached_manifests().await.unwrap();
    assert!(before.len() >= 3);
    for entry in std::fs::read_dir(std::path::Path::new(&person_uri).join("_versions")).unwrap() {
        let path = entry.unwrap().path();
        if path.file_name().unwrap().to_string_lossy().starts_with('d') {
            std::fs::File::open(path)
                .unwrap()
                .set_times(
                    std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH),
                )
                .unwrap();
        }
    }
    for _ in 0..2 {
        db.cleanup_as(
            omnigraph::db::CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: Some(std::time::Duration::ZERO),
            },
            None,
        )
        .await
        .unwrap();
    }
    let pinned = pinned_version(&db, "main", "node:Person").await;
    let remaining = raw
        .list_detached_manifests()
        .await
        .unwrap()
        .into_iter()
        .map(|manifest| manifest.version)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        remaining,
        std::collections::BTreeSet::from([pinned]),
        "two cleanups reap every aged surplus detached manifest and keep main's pin; before={}",
        before.len()
    );
}

/// Unpublished staging retains its manifest and data regardless of age: cleanup
/// has no durable evidence that the writer has stopped.
#[tokio::test]
#[serial]
async fn rfc_0067_zero_age_cleanup_keeps_a_fresh_unpublished_detached_manifest() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let versions_dir = std::path::Path::new(&person_uri).join("_versions");
    let detached_files = || -> std::collections::BTreeSet<String> {
        std::fs::read_dir(&versions_dir)
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name().to_string_lossy().into_owned();
                (name.starts_with('d') && name.ends_with(".manifest")).then_some(name)
            })
            .collect()
    };

    let pre = detached_files();
    // Strand an unpublished detached manifest: the insert stages its detached
    // Person commit, then dies at the post-table-commit window before it can
    // publish a pin — exactly a parked writer's residue.
    let stranded = {
        let _fp = catalog::MUTATION_POST_TABLE_COMMIT.fail_once_at(1);
        let outcome = mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "parked")], &[("$age", 41)]),
        )
        .await;
        assert!(
            outcome.is_err(),
            "the seam must fail the write before publish"
        );
        let post = detached_files();
        &post - &pre
    };
    assert!(
        !stranded.is_empty(),
        "the interrupted write must strand at least one detached manifest"
    );

    db.cleanup_as(
        omnigraph::db::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: Some(std::time::Duration::ZERO),
        },
        None,
    )
    .await
    .unwrap();
    let after = detached_files();
    assert!(
        stranded.is_subset(&after),
        "zero-age cleanup reaped a fresh unpublished detached manifest; stranded={stranded:?} after={after:?}"
    );

    // Aging cannot establish that a writer has stopped.
    for name in &stranded {
        std::fs::File::open(versions_dir.join(name))
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))
            .unwrap();
    }
    db.cleanup_as(
        omnigraph::db::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: Some(std::time::Duration::ZERO),
        },
        None,
    )
    .await
    .unwrap();
    let aged = detached_files();
    assert!(
        stranded.is_subset(&aged),
        "an aged unpublished detached manifest must be retained; stranded={stranded:?} still={aged:?}"
    );
}

#[test]
#[ignore = "environment: OMNIGRAPH_RFC0067_CLEANUP_URI; subprocess helper"]
fn rfc_0067_external_cleanup_process() {
    let Ok(uri) = std::env::var("OMNIGRAPH_RFC0067_CLEANUP_URI") else {
        return;
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let db = Omnigraph::open(&uri).await.unwrap();
            db.cleanup_as(
                omnigraph::db::CleanupPolicyOptions {
                    keep_versions: Some(1),
                    older_than: Some(std::time::Duration::ZERO),
                },
                None,
            )
            .await
            .unwrap();
        });
}

#[tokio::test]
#[serial]
async fn rfc_0067_cleanup_keeps_a_live_aged_detached_write() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let graph_uri = dir.path().to_str().unwrap().to_string();
    let versions_dir = std::path::Path::new(&person_uri).join("_versions");
    let before: std::collections::BTreeSet<_> = std::fs::read_dir(&versions_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    let data_dir = std::path::Path::new(&person_uri).join("data");
    let old_data: std::collections::BTreeSet<_> = std::fs::read_dir(&data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    let _observe = catalog::MUTATION_POST_TABLE_COMMIT.observe(move || {
        // Age only this writer's staging, beyond Lance's unverified-file grace.
        let mut aged_data = 0;
        for file in std::fs::read_dir(&data_dir).unwrap() {
            let file = file.unwrap();
            if !old_data.contains(&file.file_name()) && file.path().is_file() {
                aged_data += 1;
                std::fs::File::open(file.path())
                    .unwrap()
                    .set_times(
                        std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH),
                    )
                    .unwrap();
            }
        }
        assert!(aged_data > 0, "must exercise aged referenced data too");
        let mut staged = 0;
        for file in std::fs::read_dir(&versions_dir).unwrap() {
            let file = file.unwrap();
            if !before.contains(&file.file_name())
                && file.file_name().to_string_lossy().starts_with('d')
            {
                staged += 1;
                std::fs::File::open(file.path())
                    .unwrap()
                    .set_times(
                        std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH),
                    )
                    .unwrap();
            }
        }
        assert!(
            staged > 0,
            "the live write must have staged a new detached manifest"
        );
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "rfc_0067_external_cleanup_process",
                "--ignored",
                "--nocapture",
            ])
            .env("OMNIGRAPH_RFC0067_CLEANUP_URI", &graph_uri)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "cleanup child: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    });
    let outcome = {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "aged-in-flight")], &[("$age", 42)]),
        )
        .await
    };
    outcome.expect("the graph write was acknowledged");
    let reopened = Omnigraph::open_read_only(dir.path().to_str().unwrap())
        .await
        .unwrap();
    let snapshot = reopened
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap();
    let opened = snapshot.open_dataset("node:Person").await;
    assert!(
        opened.is_ok(),
        "acknowledged table is unreadable after cleanup reaped live staging: {opened:?}"
    );
    let names = collect_column_strings(&read_table(&reopened, "node:Person").await, "name");
    assert_eq!(
        names
            .iter()
            .filter(|name| name.as_str() == "aged-in-flight")
            .count(),
        1
    );
}

/// ADR 0067 ambiguity read-back: when the `__manifest` merge-insert commits
/// durably but its acknowledgement is lost, the write is already graph-visible,
/// so the publisher must recognize it as success rather than returning an
/// opaque failure (which a non-idempotent retry would double-apply). The
/// `publish.post_merge_pre_ack` seam models the lost ack of a durable commit;
/// the insert must succeed and its row must be visible and durable.
#[tokio::test]
#[serial]
async fn rfc_0067_lost_ack_of_a_durable_publish_reads_back_as_success() {
    assert_lost_ack_reads_back_as_success(false).await;
}

#[tokio::test]
#[serial]
async fn rfc_0067_lost_ack_after_another_publish_reads_back_as_success() {
    assert_lost_ack_reads_back_as_success(true).await;
}

struct AdvanceBeforeLostAck {
    uri: String,
    fired: std::sync::atomic::AtomicBool,
}
impl omnigraph::seams::Behavior for AdvanceBeforeLostAck {}
impl omnigraph::seams::Decide for AdvanceBeforeLostAck {
    fn decide(&self, _: &'static str) -> omnigraph::seams::Decision {
        if self.fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return omnigraph::seams::Decision::Pass;
        }
        run_rfc023_external_writer(
            self.uri.clone(),
            LoadMode::Replace,
            r#"{"type":"Company","data":{"name":"later-writer"}}"#.to_string(),
        )
        .unwrap();
        omnigraph::seams::Decision::Fire(omnigraph::seams::Effect::Fail)
    }
}

async fn assert_lost_ack_reads_back_as_success(advance_head: bool) {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let outcome = {
        let _guard = if advance_head {
            catalog::PUBLISH_POST_MERGE_PRE_ACK.install(Arc::new(AdvanceBeforeLostAck {
                uri: dir.path().to_str().unwrap().to_string(),
                fired: std::sync::atomic::AtomicBool::new(false),
            }))
        } else {
            catalog::PUBLISH_POST_MERGE_PRE_ACK.fail_once_at(1)
        };
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "ack-overtaken")], &[("$age", 42)]),
        )
        .await
    };
    let reopened = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let names = collect_column_strings(&read_table(&reopened, "node:Person").await, "name");
    assert!(
        names.contains(&"ack-overtaken".to_string()),
        "first commit must be durable"
    );
    let companies = collect_column_strings(&read_table(&reopened, "node:Company").await, "name");
    assert_eq!(
        companies.contains(&"later-writer".to_string()),
        advance_head,
        "external-writer schedule must be exercised"
    );
    assert!(
        outcome.is_ok(),
        "durable write was misreported after another writer advanced HEAD: {outcome:?}"
    );
    assert_eq!(
        names
            .iter()
            .filter(|name| name.as_str() == "ack-overtaken")
            .count(),
        1
    );
    assert_eq!(count_rows(&db, "node:Person").await, names.len());
    assert_eq!(count_rows(&db, "node:Company").await, companies.len());
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "same-handle-next")], &[("$age", 43)]),
    )
    .await
    .unwrap();
    let fresh = Omnigraph::open_read_only(dir.path().to_str().unwrap())
        .await
        .unwrap();
    assert_eq!(count_rows(&fresh, "node:Person").await, names.len() + 1);
    assert_eq!(count_rows(&fresh, "node:Company").await, companies.len());
}

#[tokio::test]
#[serial]
async fn rfc_0067_unavailable_ack_readback_is_indeterminate_without_replay() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before = count_rows(&db, "node:Person").await;
    let outcome = {
        let _ack = catalog::PUBLISH_POST_MERGE_PRE_ACK.fail_once_at(1);
        let _read = catalog::PUBLISH_READ_BACK.fail_once_at(1);
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "indeterminate")], &[("$age", 42)]),
        )
        .await
    };
    let error = outcome.unwrap_err().to_string();
    assert!(error.contains("outcome is in doubt"), "{error}");
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "after_indeterminate")], &[("$age", 43)]),
    )
    .await
    .expect("same handle continues before any read refresh");
    let fresh = Omnigraph::open_read_only(dir.path().to_str().unwrap())
        .await
        .unwrap();
    assert_eq!(
        count_rows(&fresh, "node:Person").await,
        before + 2,
        "no automatic replay"
    );
    let people = read_table(&fresh, "node:Person").await;
    let names = collect_column_strings(&people, "name");
    for expected in ["indeterminate", "after_indeterminate"] {
        assert_eq!(
            names
                .iter()
                .filter(|name| name.as_str() == expected)
                .count(),
            1
        );
    }
    assert_eq!(count_rows(&db, "node:Person").await, before + 2);
}

/// GENERALIZED LIVENESS, persistent pre-publish faults: the same live handle
/// keeps writing once faults stop, without reopening. A persistent seam
/// failure before the effect gates fails every write with nothing durable;
/// dropping the guard models the fault source stopping, and the very next
/// write on the SAME handle must succeed. This replaces the old
/// RecoveryRequired-specific check: the wedge class it watched is gone, but
/// the liveness contract it enforced is general.
#[tokio::test]
#[serial]
async fn live_handle_keeps_writing_after_persistent_prepublish_faults_stop() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before = count_rows(&db, "node:Person").await;

    {
        let _fault = catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE.fire_always();
        for attempt in 0..2 {
            let outcome = mutate_main(
                &db,
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(
                    &[("$name", format!("dead{attempt}").as_str())],
                    &[("$age", 20)],
                ),
            )
            .await;
            assert!(
                outcome.is_err(),
                "attempt {attempt} must fail under the fault"
            );
        }
    }
    assert_eq!(
        count_rows(&db, "node:Person").await,
        before,
        "pre-publish failures leave nothing visible"
    );

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "revive")], &[("$age", 21)]),
    )
    .await
    .expect("the same handle must write again once faults stop, without reopening");
    assert_eq!(count_rows(&db, "node:Person").await, before + 1);

    let fresh = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    assert_eq!(
        count_rows(&fresh, "node:Person").await,
        before + 1,
        "a fresh handle agrees with the never-reopened one"
    );
}

/// Persistent lost acknowledgements: every write's manifest commit lands but
/// the caller sees an error; once the faults stop the SAME handle writes
/// again, and every acknowledged-then-denied row is present exactly once.
#[tokio::test]
#[serial]
async fn live_handle_keeps_writing_after_persistent_ack_loss_stops() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before = count_rows(&db, "node:Person").await;

    {
        let _fault = catalog::GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT.fire_always();
        for attempt in 0..2 {
            let outcome = mutate_main(
                &db,
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(
                    &[("$name", format!("denied{attempt}").as_str())],
                    &[("$age", 30)],
                ),
            )
            .await;
            assert!(
                outcome.is_err(),
                "attempt {attempt} must report the lost acknowledgement"
            );
        }
    }

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "revive_ack")], &[("$age", 31)]),
    )
    .await
    .expect("the same handle must write again once faults stop, without reopening");

    // Both denied writes were durably published (an acknowledged write is
    // never lost) and nothing double-applied.
    let names = collect_column_strings(&read_table(&db, "node:Person").await, "name");
    for expected in ["denied0", "denied1", "revive_ack"] {
        assert_eq!(
            names.iter().filter(|name| *name == expected).count(),
            1,
            "{expected} must be present exactly once"
        );
    }
    assert_eq!(count_rows(&db, "node:Person").await, before + 3);
    let fresh = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    assert_eq!(
        count_rows(&fresh, "node:Person").await,
        before + 3,
        "a fresh handle agrees with the never-reopened one"
    );
}

/// GENERALIZED LIVENESS, the write-family sweep: for every write-path seam
/// family the failure-window matrix does not already cover with its
/// same-handle actor, fail the family's driver once at the seam on a live
/// handle, then prove the SAME handle's next ordinary write succeeds —
/// without reopening. Most driver outcomes are recorded (some seams absorb,
/// some drivers may not reach an armed seam); the post-archive deletion row
/// also owns its completion evidence. The liveness insert is the common contract.
#[tokio::test]
#[serial]
async fn live_handle_writes_after_every_write_family_seam_failure() {
    #[derive(Clone, Copy, Debug)]
    enum Driver {
        Insert,
        DeletePerson,
        NoEffectUpdate,
        BranchCreate,
        BranchDelete,
        BranchMutate,
        LoadFork,
        LoadTwoTables,
        Merge,
        SchemaApply,
        EnsureIndices,
        Optimize,
        Cleanup,
        Refresh,
    }
    // Matrix-covered families (mutation/load/merge/schema/optimize/indices
    // windows of the ten writers) are deliberately absent; these are the
    // remaining write-path seams. init.*/open.* have no live handle by
    // definition; blob/change-feed read seams cannot arm write state.
    let cells: &[(&str, Driver)] = &[
        ("branch_control.pre_gates", Driver::BranchCreate),
        ("branch_create.post_ref", Driver::BranchCreate),
        ("branch_create.post_row", Driver::BranchCreate),
        ("branch_create.post_tree", Driver::BranchCreate),
        ("branch_delete.post_table_gates", Driver::BranchDelete),
        ("branch_delete.pre_tombstone", Driver::BranchDelete),
        ("branch_delete.post_tombstone", Driver::BranchDelete),
        ("branch_delete.post_retired_row", Driver::BranchDelete),
        ("load.post_branch_create_pre_stage", Driver::LoadFork),
        ("load.between_table_stages", Driver::LoadTwoTables),
        ("fork.before_classify", Driver::BranchMutate),
        (
            "mutation.delete_node_pre_primary_delete",
            Driver::DeletePerson,
        ),
        ("mutation.post_no_effect_pre_gate", Driver::NoEffectUpdate),
        ("graph_publish.before_commit_append", Driver::Insert),
        ("graph_publish.after_manifest_commit", Driver::Insert),
        ("publish.post_merge_pre_ack", Driver::Insert),
        ("read.refresh_post_state_pre_lineage", Driver::Refresh),
        ("optimize.before_compact", Driver::Optimize),
        (
            "optimize.post_authority_capture_pre_gates",
            Driver::Optimize,
        ),
        ("cleanup.pre_gates", Driver::Cleanup),
        ("cleanup.table_gc", Driver::Cleanup),
        (
            catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE.name(),
            Driver::Merge,
        ),
        (
            catalog::BRANCH_MERGE_POST_CANDIDATE_VALIDATION.name(),
            Driver::Merge,
        ),
        ("schema_apply.post_lock_pre_effect", Driver::SchemaApply),
        ("graph_publish.before_commit_append", Driver::SchemaApply),
        ("schema_apply.after_manifest_commit", Driver::SchemaApply),
        (
            "ensure_indices.post_stage_pre_commit_btree",
            Driver::EnsureIndices,
        ),
    ];

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    // Cumulative schema state: apply rows only ever add optional properties
    // (and the one @index the ensure row needs), so every apply is additive
    // over the last.
    let mut schema_props: Vec<String> = Vec::new();
    let mut age_indexed = false;
    let render_schema = |props: &[String], indexed: bool| {
        let age = if indexed {
            "age: I32? @index"
        } else {
            "age: I32?"
        };
        let mut schema = helpers::TEST_SCHEMA.replace("age: I32?", age);
        if !props.is_empty() {
            schema = schema.replace(
                "    age: I32?",
                &format!("    age: I32?\n    {}", props.join("\n    ")),
            );
        }
        schema
    };

    for (index, (seam, driver)) in cells.iter().enumerate() {
        // Schema rows need the engine's mono-branch restriction satisfied:
        // earlier rows deliberately leave branches behind (including a failed
        // load's surviving fork), so clear every non-main branch first, on
        // the same live handle, before arming.
        if matches!(driver, Driver::SchemaApply | Driver::EnsureIndices) {
            for branch in db.branch_list().await.expect("sweep branch listing") {
                if branch != "main" {
                    db.branch_delete(&branch)
                        .await
                        .unwrap_or_else(|error| panic!("sweep delete of {branch}: {error}"));
                }
            }
        }
        let armed = catalog::decide(seam)
            .unwrap_or_else(|| panic!("sweep names unknown seam {seam}"))
            .fail_once_at(1);
        let outcome: std::result::Result<(), String> = match driver {
            Driver::Insert => mutate_main(
                &db,
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", format!("drv{index}").as_str())], &[("$age", 40)]),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
            Driver::DeletePerson => mutate_main(
                &db,
                MUTATION_QUERIES,
                "remove_person",
                &params(&[("$name", "live_0")]),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
            Driver::NoEffectUpdate => mutate_main(
                &db,
                MUTATION_QUERIES,
                "set_age",
                &mixed_params(&[("$name", "nobody-here")], &[("$age", 1)]),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
            Driver::BranchCreate => db
                .branch_create(&format!("lv_b{index}"))
                .await
                .map_err(|error| error.to_string()),
            Driver::BranchDelete => {
                let name = format!("lv_d{index}");
                db.branch_create(&name).await.expect("delete-row setup");
                let commits_before = db.list_commits(Some("main")).await.unwrap();
                let result = db.branch_delete(&name).await;
                if *seam == "branch_delete.post_retired_row" {
                    result
                        .as_ref()
                        .expect_err("the fault after the retired row is reached");
                    assert!(
                        !db.branch_list().await.unwrap().contains(&name),
                        "the retired row landed before the fault"
                    );
                    assert_eq!(db.list_commits(Some("main")).await.unwrap(), commits_before);
                }
                result.map_err(|error| error.to_string())
            }
            Driver::BranchMutate => {
                let name = format!("lv_m{index}");
                db.branch_create(&name).await.expect("mutate-row setup");
                db.mutate(
                    &name,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(
                        &[("$name", format!("br{index}").as_str())],
                        &[("$age", 41)],
                    ),
                )
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
            }
            Driver::LoadFork => db
                .load_as(
                    &format!("lv_l{index}"),
                    Some("main"),
                    &format!(
                        "{{\"type\": \"Person\", \"data\": {{\"name\": \"lf{index}\", \"age\": 42}}}}"
                    ),
                    LoadMode::Replace,
                    None,
                )
                .await
                .map(|_| ())
                .map_err(|error| error.to_string()),
            Driver::LoadTwoTables => db
                .load_jsonl(
                    &format!(
                        "{{\"type\": \"Person\", \"data\": {{\"name\": \"lt{index}\", \"age\": 43}}}}\n\
                         {{\"type\": \"Company\", \"data\": {{\"name\": \"lc{index}\"}}}}"
                    ),
                    LoadMode::Replace,
                )
                .await
                .map(|_| ())
                .map_err(|error| error.to_string()),
            Driver::Merge => {
                let name = format!("lv_s{index}");
                db.branch_create(&name).await.expect("merge-row setup");
                db.mutate(
                    &name,
                    MUTATION_QUERIES,
                    "insert_person",
                    &mixed_params(
                        &[("$name", format!("mg{index}").as_str())],
                        &[("$age", 44)],
                    ),
                )
                .await
                .expect("merge-row source write");
                Box::pin(db.branch_merge(&name, "main"))
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            }
            Driver::SchemaApply => {
                schema_props.push(format!("liveprop{index}: I64?"));
                db.apply_schema(&render_schema(&schema_props, age_indexed))
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            }
            Driver::EnsureIndices => {
                age_indexed = true;
                db.apply_schema(&render_schema(&schema_props, age_indexed))
                    .await
                    .expect("ensure-row schema setup");
                db.ensure_indices_as(None)
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            }
            Driver::Optimize => db
                .optimize_as(None, omnigraph::db::OptimizeRequest::default())
                .await
                .map(|_| ())
                .map_err(|error| error.to_string()),
            Driver::Cleanup => Box::pin(db.cleanup_as(omnigraph::db::CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            }, None))
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
            Driver::Refresh => db.refresh().await.map_err(|error| error.to_string()),
        };
        drop(armed);
        println!(
            "liveness sweep [{seam} driver={driver:?}]: {}",
            match &outcome {
                Ok(()) => "driver absorbed or seam unreached".to_string(),
                Err(error) => format!("driver failed: {}", error.lines().next().unwrap_or("")),
            }
        );

        // The contract: whatever the fault did, the same live handle's next
        // ordinary write succeeds without reopening.
        let live = format!("live_{index}");
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", live.as_str())], &[("$age", 45)]),
        )
        .await
        .unwrap_or_else(|error| panic!("liveness violated after {seam} ({driver:?}): {error}"));
        let names = collect_column_strings(&read_table(&db, "node:Person").await, "name");
        assert!(
            names.contains(&live),
            "liveness write after {seam} must be visible on the same handle"
        );
    }

    let fresh = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let mut same: Vec<String> =
        collect_column_strings(&read_table(&db, "node:Person").await, "name");
    let mut other: Vec<String> =
        collect_column_strings(&read_table(&fresh, "node:Person").await, "name");
    same.sort();
    other.sort();
    assert_eq!(
        same, other,
        "fresh-handle view diverged from the live handle"
    );
}

#[tokio::test]
#[serial]
async fn rfc_0067_merge_diff_keeps_every_chunk() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (uri, _, _) = setup_branch_merge_multichunk_adopt(&dir).await;
    let db = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let before = helpers::snapshot_id(&db, "main").await.unwrap();
    let before_rows = count_rows(&db, "node:Person").await;
    {
        db.branch_merge("feature", "main").await.unwrap();
    }
    let after = helpers::snapshot_id(&db, "main").await.unwrap();
    let after_rows = count_rows(&db, "node:Person").await;
    let changes = helpers::graph_diff(
        &db,
        before.as_str(),
        after.as_str(),
        &omnigraph::changes::ChangeFeedScope::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        changes.stats.inserts,
        after_rows - before_rows,
        "diff omitted acknowledged merge chunks: {} inserts for {} added rows",
        changes.stats.inserts,
        after_rows - before_rows
    );
    db.branch_delete("feature").await.unwrap();
    db.cleanup_as(
        omnigraph::db::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: Some(std::time::Duration::ZERO),
        },
        None,
    )
    .await
    .unwrap();
    let person_uri = node_table_uri(&db, "Person").await;
    let pinned = pinned_version(&db, "main", "node:Person").await;
    assert_eq!(
        detached_versions(&person_uri).await,
        std::collections::BTreeSet::from([pinned]),
        "once the source branch is gone every chain intermediate is reclaimed; main's pin stays"
    );
    let fresh = Omnigraph::open_read_only(&uri).await.unwrap();
    assert_eq!(count_rows(&fresh, "node:Person").await, after_rows);
}

#[tokio::test]
#[serial]
async fn rfc_0067_cleanup_window_keeps_version_gc_on_a_written_table() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    for name in ["window-one", "window-two", "window-three"] {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", 31)]),
        )
        .await
        .unwrap();
    }
    let person_uri = node_table_uri(&db, "Person").await;
    let detached_before = detached_versions(&person_uri).await;
    assert!(
        detached_before.len() >= 3,
        "every write leaves its detached version"
    );
    let pins = pins_in_history(&db, "main", "node:Person").await;

    for pass in 0..2 {
        let stats = db
            .cleanup_as(
                omnigraph::db::CleanupPolicyOptions {
                    keep_versions: Some(1),
                    older_than: Some(std::time::Duration::from_secs(7 * 24 * 60 * 60)),
                },
                None,
            )
            .await
            .unwrap();
        let person = stats
            .iter()
            .find(|row| row.type_key == "node:Person")
            .unwrap();
        assert!(
            person.error.is_none(),
            "pass {pass}: proven copies inside the age window must not defer version GC: {person:?}"
        );
    }

    // Every pinned version is a young proven copy and stays; only the first
    // load's effect beneath its full-text declaration, a link no commit pins,
    // is reclaimed.
    assert_eq!(
        detached_versions(&person_uri).await,
        &detached_before & &pins,
        "young proven copies are kept, not reaped"
    );
    let fresh = Omnigraph::open_read_only(dir.path().to_str().unwrap())
        .await
        .unwrap();
    let names = collect_column_strings(&read_table(&fresh, "node:Person").await, "name");
    for name in ["window-one", "window-two", "window-three"] {
        assert!(
            names.contains(&name.to_string()),
            "{name} must survive cleanup"
        );
    }
}

/// Detached-only collector, fixture 2 of its `blocked_on` 2: an unpublished
/// staging left by the mutation's pre-publication window is live while the
/// branch's head stands and dead once it moves.
#[tokio::test]
#[serial]
async fn collector_keeps_live_staging_and_reclaims_it_once_the_head_moves() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person_uri).await;
    {
        let _fp = catalog::MUTATION_POST_TABLE_COMMIT.fail_once_at(1);
        let outcome = mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", "parked")], &[("$age", 30)]),
        )
        .await;
        assert!(outcome.is_err(), "the seam fails the write before publish");
    }
    let stranded = &detached_versions(&person_uri).await - &before;
    assert!(
        !stranded.is_empty(),
        "the interrupted write strands its staging"
    );

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    for version in &stranded {
        assert!(!plan.published_set.contains(version));
        let staging = plan
            .unpublished
            .iter()
            .find(|manifest| manifest.version == *version)
            .unwrap_or_else(|| panic!("{version} is unpublished staging: {:?}", plan.unpublished));
        assert_eq!(
            staging.verdict,
            StagingVerdict::Live,
            "its recorded head is the branch's head"
        );
        assert!(staging.bytes > 0);
    }
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert_eq!(
        row.unpublished_manifests as usize,
        stranded.len(),
        "{row:?}"
    );
    assert!(row.unpublished_bytes > 0, "{row:?}");

    insert_person(&db, "main", "after").await;
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    for version in &stranded {
        let staging = plan
            .unpublished
            .iter()
            .find(|manifest| manifest.version == *version)
            .unwrap();
        assert!(
            matches!(staging.verdict, StagingVerdict::Dead(_)),
            "the head moved past the recorded one: {:?}",
            staging.verdict
        );
    }
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(row.error.is_none(), "{row:?}");
    assert!(
        row.manifests_removed >= stranded.len() as u64,
        "the dead staging is reclaimed with the pruned pins: {row:?}"
    );
    let remaining = detached_versions(&person_uri).await;
    for version in &stranded {
        assert!(
            !remaining.contains(version),
            "the dead staging {version} is gone: {remaining:?}"
        );
    }
}

/// A write parked between staging its data file and its detached commit,
/// whose staged file the store dates past the unverified-object age: a
/// `cleanup` meanwhile collects the file as an orphan, and the write, once
/// released, must refuse with a typed error before publication. It must not
/// publish a head whose pin names the missing file. The head, its commit and
/// the table's pin stay where they were, and the table still reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_write_whose_staged_file_cleanup_collected_is_refused_issue_1619() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), KEY_SCORE_SCHEMA)
            .await
            .unwrap(),
    );
    insert_scored(&db, "a").await;
    let person_uri = table_uri(&db, "Person").await;
    let data_dir = std::path::Path::new(&person_uri).join("data");
    let data_files = || {
        std::fs::read_dir(&data_dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before_files = data_files();
    let head_before = branch_head_commit_id(dir.path(), "main").await.unwrap();
    let pin_before = pinned_version(&db, "main", "node:Person").await;
    let rows_before = count_rows(&db, "node:Person").await;

    let (guard, hold) = catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE.hold();
    let writer = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
    let write = tokio::spawn(async move {
        writer
            .mutate(
                "main",
                "query insert_scored($name: String) {\n    insert Person { name: $name, score: 2 }\n}\n",
                "insert_scored",
                &params(&[("$name", "b")]),
            )
            .await
    });
    let reached = hold.clone();
    tokio::task::spawn_blocking(move || reached.wait_until_reached())
        .await
        .unwrap();
    let staged: Vec<_> = (&data_files() - &before_files).into_iter().collect();
    assert_eq!(staged.len(), 1, "the parked write staged one data file");
    // The store dates the staged file eight days back: what it reports after
    // a writer stalls that long, or to a cleanup host whose clock runs ahead.
    let eight_days_ago =
        std::time::SystemTime::now() - std::time::Duration::from_secs(8 * 24 * 3600);
    std::fs::File::options()
        .write(true)
        .open(&staged[0])
        .unwrap()
        .set_modified(eight_days_ago)
        .unwrap();
    db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(
        !staged[0].exists(),
        "cleanup collects the unnamed, store-dated-old staged file as an orphan"
    );

    hold.release();
    let outcome = write.await.unwrap();
    drop(guard);
    assert!(!hold.timed_out(), "the hold was released, not timed out");
    let error =
        outcome.expect_err("a write whose staged file cleanup collected must refuse, not publish");
    assert_staged_object_expired(error, &staged[0], false);

    let reader = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
    assert_eq!(
        branch_head_commit_id(dir.path(), "main").await.unwrap(),
        head_before,
        "the refused write published no commit"
    );
    assert_eq!(
        pinned_version(&reader, "main", "node:Person").await,
        pin_before,
        "the table's pin did not move"
    );
    assert_eq!(
        count_rows(&reader, "node:Person").await,
        rows_before,
        "the head's pin still opens and reads every file it names"
    );
}

fn assert_staged_object_expired(error: OmniError, path: &std::path::Path, present: bool) {
    use omnigraph::error::ManifestConflictDetails;

    let (cause, evidence) = error.into_completion_evidence();
    assert_eq!(evidence, Some(CompletionEvidence::Unpublished));
    let OmniError::Manifest(ref conflict) = cause else {
        panic!("expected a staged object conflict, got {cause:?}");
    };
    assert_eq!(conflict.kind, ManifestErrorKind::Conflict);
    let Some(ManifestConflictDetails::StagedObjectExpired(expiry)) = &conflict.details else {
        panic!("expected staged object expiry, got {conflict:?}");
    };
    assert!(path.ends_with(&expiry.object), "{path:?} vs {expiry:?}");
    assert_eq!(expiry.written_at.is_some(), present);
}

/// Cleanup can collect both the data file and the sidecar whose descriptors
/// it holds. A truncated sidecar must cover the second packed range too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn invalid_blob_sidecar_prevents_publication_issue_1619() {
    let _scenario = FailScenario::setup();
    enum State {
        Expired,
        Collected,
        CollectedWithParent,
        Truncated,
    }
    for state in [
        State::Expired,
        State::Collected,
        State::CollectedWithParent,
        State::Truncated,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = seed_blob_write_graph(dir.path().to_str().unwrap()).await;
        let uri = table_uri(&db, "Document").await;
        let data = std::path::Path::new(&uri).join("data");
        let before = helpers::files_under(&data);
        let head = branch_head_commit_id(dir.path(), "main").await.unwrap();
        let pin = pinned_version(&db, "main", "node:Document").await;
        let (guard, hold) = catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE.hold();
        let writer = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
        let write = tokio::spawn(async move {
            let row = BLOB_WRITE_SEED.replace("SGVsbG8=", &"YWJj".repeat(40 * 1024));
            let other = row.replace("readme", "other");
            writer
                .load_jsonl(&format!("{row}\n{other}"), LoadMode::Overwrite)
                .await
        });
        let reached = hold.clone();
        tokio::task::spawn_blocking(move || reached.wait_until_reached())
            .await
            .unwrap();
        let staged = &helpers::files_under(&data) - &before;
        let sidecars: Vec<_> = staged
            .iter()
            .filter(|p| p.extension().is_some_and(|ext| ext == "blob"))
            .collect();
        assert_eq!(sidecars.len(), 1);
        let path = sidecars[0];
        let parent = staged
            .iter()
            .find(|p| p.extension().is_some_and(|ext| ext == "lance"))
            .unwrap();
        let file = std::fs::File::options().write(true).open(path).unwrap();
        if matches!(state, State::Truncated) {
            let size = file.metadata().unwrap().len();
            assert!(size >= 2 * 120 * 1024);
            file.set_len(size - 1).unwrap();
        } else {
            file.set_modified(std::time::SystemTime::UNIX_EPOCH)
                .unwrap();
            if matches!(state, State::CollectedWithParent) {
                std::fs::File::options()
                    .write(true)
                    .open(parent)
                    .unwrap()
                    .set_modified(std::time::SystemTime::UNIX_EPOCH)
                    .unwrap();
            }
            let report = db.cleanup_plan(keep_one()).await.unwrap();
            let plan = main_plan(&report, "node:Document");
            let relative = path.strip_prefix(&uri).unwrap().to_str().unwrap();
            assert!(plan.orphan_paths.contains(relative));
            if matches!(state, State::Collected | State::CollectedWithParent) {
                db.cleanup_as(keep_one(), None).await.unwrap();
                assert!(!path.exists());
                assert_eq!(parent.exists(), matches!(state, State::Collected));
            } else {
                assert!(!std::fs::read(path).unwrap().is_empty());
            }
        }
        drop(file);
        hold.release();
        let result = write.await.unwrap();
        drop(guard);
        assert!(!hold.timed_out());
        let error = result.expect_err("invalid sidecar must prevent publication");
        match state {
            State::Truncated => {
                assert_eq!(
                    error.completion_evidence(),
                    Some(CompletionEvidence::Unpublished)
                );
                assert!(
                    error
                        .to_string()
                        .contains("staged Blob range exceeds sidecar size"),
                    "{error:?}"
                );
            }
            State::CollectedWithParent => assert_staged_object_expired(error, parent, false),
            State::Collected => assert_staged_object_expired(error, path, false),
            State::Expired => assert_staged_object_expired(error, path, true),
        }
        let reader = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
        assert_eq!(
            branch_head_commit_id(dir.path(), "main").await.unwrap(),
            head
        );
        assert_eq!(pinned_version(&reader, "main", "node:Document").await, pin);
        assert_eq!(
            read_managed_blob_bytes(&reader, ReadTarget::branch("main"), readme("content")).await,
            b"Hello"
        );
    }
}

/// The report-only plan writes nothing to the graph's storage, so read access
/// is enough, while a sweep reads the store's clock by writing one object
/// beside `main`'s `__manifest`. `cleanup_plan` dates unreferenced objects by
/// the host clock it is given, never by the store's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cleanup_plan_writes_nothing_and_a_sweep_reads_the_store_clock_issue_1619() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), KEY_SCORE_SCHEMA)
            .await
            .unwrap(),
    );
    insert_scored(&db, "a").await;
    let clock_objects = || {
        helpers::files_under(dir.path())
            .into_iter()
            .filter(|path| path.to_string_lossy().contains("collector_clock"))
            .count()
    };
    let before = helpers::files_under(dir.path());
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    assert_eq!(report.cost.clock_reads, 0, "a plan reads no store clock");
    assert_eq!(
        helpers::files_under(dir.path()),
        before,
        "a plan writes no object"
    );
    assert_eq!(clock_objects(), 0);

    db.cleanup_as(keep_one(), None).await.unwrap();
    assert_eq!(clock_objects(), 1, "a sweep wrote the store's clock object");
}

/// A write whose detached manifest's store time cannot be read is refused
/// before publication, `Unpublished`, with the graph unchanged; sent again
/// without the fault, it publishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_write_whose_manifest_head_fails_publishes_nothing_issue_1619() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), KEY_SCORE_SCHEMA)
            .await
            .unwrap(),
    );
    insert_scored(&db, "a").await;
    let head_before = branch_head_commit_id(dir.path(), "main").await.unwrap();
    let pin_before = pinned_version(&db, "main", "node:Person").await;
    let rows_before = count_rows(&db, "node:Person").await;

    let fault = catalog::STAGED_VERIFY_MANIFEST_HEAD.fail_always();
    let error = db
        .mutate(
            "main",
            "query insert_scored($name: String) {\n    insert Person { name: $name, score: 2 }\n}\n",
            "insert_scored",
            &params(&[("$name", "b")]),
        )
        .await
        .expect_err("a failed manifest HEAD must refuse the write, not publish it");
    drop(fault);
    assert_eq!(
        error.completion_evidence(),
        Some(CompletionEvidence::Unpublished),
        "the refusal says nothing was published: {error:?}"
    );
    assert_eq!(
        branch_head_commit_id(dir.path(), "main").await.unwrap(),
        head_before
    );
    assert_eq!(pinned_version(&db, "main", "node:Person").await, pin_before);
    assert_eq!(count_rows(&db, "node:Person").await, rows_before);

    insert_scored(&db, "b").await;
    assert_eq!(count_rows(&db, "node:Person").await, rows_before + 1);
}

/// A publication between the graph cut and final validation refuses cleanup;
/// a fresh run retains the published pin.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn collector_refuses_a_publication_during_capture_and_retries_with_new_roots() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person_uri).await;

    let (guard, hold) = catalog::CLEANUP_COLLECTOR_POST_SNAPSHOT.hold();
    let planner = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
    let plan = tokio::spawn(async move { planner.cleanup_plan(keep_one()).await });
    let reached = hold.clone();
    tokio::task::spawn_blocking(move || reached.wait_until_reached())
        .await
        .unwrap();
    insert_person(&db, "main", "late").await;
    let late = staged_since(&person_uri, &before).await;
    hold.release();
    let error = plan.await.unwrap().unwrap_err();
    drop(guard);
    assert!(!hold.timed_out(), "the hold was released, not timed out");
    assert!(matches!(error, OmniError::Manifest(_)), "{error:?}");
    assert!(
        error.to_string().contains("changed during capture"),
        "{error}"
    );
    assert!(
        detached_versions(&person_uri).await.contains(&late),
        "a rejected capture must retain the late publication"
    );

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(
        plan.roots.contains(&late),
        "the next run pins it: {:?}",
        plan.roots
    );
    assert!(
        plan.unpublished
            .iter()
            .all(|manifest| manifest.version != late)
    );
}

/// Changed publication cuts refuse sweeping; a late retired branch's failed
/// staging is reclaimable when no live publication changed the original cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn collector_keeps_pins_published_by_a_late_branch_in_another_process() {
    for action in [
        "collector_late_live",
        "collector_late_retired",
        "collector_late_stranded",
    ] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        let person_uri = node_table_uri(&db, "Person").await;
        let before = detached_versions(&person_uri).await;
        let data_files = || {
            std::fs::read_dir(std::path::Path::new(&person_uri).join("data"))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect::<std::collections::BTreeSet<_>>()
        };
        let data_before = data_files();
        let expected_rows = count_rows(&db, "node:Person").await + 1;
        let cleaner = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
        let (guard, hold) = catalog::CLEANUP_COLLECTOR_POST_SNAPSHOT.hold();
        let cleanup = tokio::spawn(async move { cleaner.cleanup_as(keep_one(), None).await });
        let reached = hold.clone();
        tokio::task::spawn_blocking(move || reached.wait_until_reached())
            .await
            .unwrap();
        let uri = db.uri().to_string();
        let child = tokio::task::spawn_blocking(move || {
            run_rfc023_external_writer_action(
                uri,
                LoadMode::Append,
                r#"{"type":"Person","data":{"name":"collector-late","age":40}}"#.to_string(),
                action,
            )
        })
        .await
        .unwrap();
        let added = &detached_versions(&person_uri).await - &before;
        let added_data = &data_files() - &data_before;
        hold.release();
        let result = cleanup.await.unwrap();
        drop(guard);
        child.unwrap();
        assert!(
            !hold.timed_out(),
            "the child finished before releasing cleanup"
        );
        let reader = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
        if action == "collector_late_stranded" {
            let rows = result.unwrap();
            assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
            assert_eq!(added.len(), 1, "one failed write must leave staging");
            assert!(
                added.is_disjoint(&detached_versions(&person_uri).await),
                "post-inventory revocation can reclaim staging when the graph cut is unchanged"
            );
            assert!(!added_data.is_empty());
            for path in added_data {
                assert!(
                    !path.exists(),
                    "the revoked staging data must be reclaimed: {}",
                    path.display()
                );
            }
            let retry = reader.cleanup_as(keep_one(), None).await.unwrap();
            assert!(retry.iter().all(|row| row.error.is_none()), "{retry:?}");
            assert_eq!(count_rows(&reader, "node:Person").await, expected_rows - 1);
            continue;
        }
        let error = result.expect_err("a changed graph cut must refuse cleanup before sweeping");
        assert!(
            matches!(error, OmniError::Manifest(ref details) if details.kind == ManifestErrorKind::Conflict),
            "{error}"
        );
        assert!(added.is_subset(&detached_versions(&person_uri).await));
        assert!(added_data.iter().all(|path| path.exists()));
        let branch = if action == "collector_late_live" {
            "collector-late"
        } else {
            "main"
        };
        let pin = pinned_version(&reader, branch, "node:Person").await;
        assert!(
            detached_versions(&person_uri).await.contains(&pin),
            "{action}: cleanup deleted the current published pin {pin}"
        );
        assert_eq!(
            helpers::count_rows_branch(&reader, branch, "node:Person").await,
            expected_rows,
            "{action}: a fresh reader sees the acknowledged row"
        );
    }
}

/// Revalidation refuses a cut whose later branch imports an unseen publication
/// or disappears after listing. In either case cleanup must report a retryable
/// conflict before deleting anything, and a fresh attempt must converge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn collector_refuses_mixed_branch_captures_before_deleting() {
    for action in ["collector_mixed", "collector_retired"] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        db.branch_create("collector-existing").await.unwrap();
        let person_uri = node_table_uri(&db, "Person").await;
        let before = detached_versions(&person_uri).await;
        let expected_rows =
            count_rows(&db, "node:Person").await + usize::from(action == "collector_mixed");
        let cleaner = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
        let (guard, hold) = catalog::CLEANUP_COLLECTOR_MID_BRANCH_READ.hold();
        let cleanup = tokio::spawn(async move { cleaner.cleanup_as(keep_one(), None).await });
        let reached = hold.clone();
        tokio::task::spawn_blocking(move || reached.wait_until_reached())
            .await
            .unwrap();
        let uri = db.uri().to_string();
        let child = tokio::task::spawn_blocking(move || {
            run_rfc023_external_writer_action(
                uri,
                LoadMode::Append,
                r#"{"type":"Person","data":{"name":"collector-main","age":40}}"#.to_string(),
                action,
            )
        })
        .await
        .unwrap();
        hold.release();
        let result = cleanup.await.unwrap();
        drop(guard);
        child.unwrap();
        assert!(
            !hold.timed_out(),
            "the child finished before releasing cleanup"
        );
        let error = result.expect_err("a mixed capture must fail before sweeping");
        assert!(
            matches!(error, OmniError::Manifest(ref details) if details.kind == ManifestErrorKind::Conflict),
            "{action}: {error:?}"
        );
        assert!(error.to_string().contains("collector branch"), "{error}");
        assert!(
            before.is_subset(&detached_versions(&person_uri).await),
            "{action}: a refused capture must not delete any table version"
        );
        let reader = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
        let pin = pinned_version(&reader, "main", "node:Person").await;
        assert!(detached_versions(&person_uri).await.contains(&pin));
        assert_eq!(count_rows(&reader, "node:Person").await, expected_rows);
        let retry = reader.cleanup_as(keep_one(), None).await.unwrap();
        assert!(retry.iter().all(|row| row.error.is_none()), "{retry:?}");
        assert!(detached_versions(&person_uri).await.contains(&pin));
    }
}

/// Detached-only collector, fixture 7: a pass interrupted inside its sweep
/// reports the window and counts what it deleted, and the retry sweeps the
/// rest; report-only, the interrupted plan counts nothing and the retry replans.
#[tokio::test]
#[serial]
async fn collector_pass_interrupted_mid_sweep_counts_nothing_and_retries_whole() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let (db, person_uri, chain) = merge_three_chunk_chain(&dir).await;

    let stats = {
        let _fp = catalog::CLEANUP_SWEEP_BETWEEN_MANIFESTS.fail_once_at(1);
        db.cleanup_as(keep_one(), None).await.unwrap()
    };
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(
        row.error
            .as_deref()
            .is_some_and(|error| error.contains("cleanup.sweep_between_manifests")),
        "the interrupted pass reports the window: {row:?}"
    );
    assert_eq!(
        row.manifests_removed, 1,
        "the pass stopped after its first manifest: {row:?}"
    );
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(row.error.is_none(), "{row:?}");
    assert_eq!(
        row.manifests_removed, 3,
        "the retry sweeps what the first pass left of the two links, main's pruned base pin and the \
         base load's effect beneath its full-text declaration: {row:?}"
    );
    let remaining = detached_versions(&person_uri).await;
    for link in &chain[..2] {
        assert!(!remaining.contains(link), "{link} is gone: {remaining:?}");
    }
    assert!(remaining.contains(&chain[2]), "the pinned tip stays");
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert!(plan.would_remove().is_empty(), "{:?}", plan.would_remove());
    assert_eq!(plan.roots, std::collections::BTreeSet::from([chain[2]]));
}

/// Whether an object lies under `path` of the table at `table_uri`, on any
/// backend: an index directory exists while it holds a file.
async fn table_path_exists(db: &Omnigraph, table_uri: &str, path: &str) -> bool {
    omnigraph_storage::storage_for_uri(db.uri())
        .unwrap()
        .exists(&omnigraph_storage::join_uri(table_uri, path))
        .await
        .unwrap()
}

/// A historical read succeeds until its manifest is removed, then returns
/// a typed reclamation. GQT cannot interrupt a table sweep.
async fn assert_collector_hides_manifests_before_files(uri: &str) {
    let db = graph_with_unbuilt_indexes(uri).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let loaded = version_main(&db).await.unwrap();
    let first = pinned_version(&db, "main", "node:Person").await;
    db.ensure_indices_as(None).await.unwrap();
    db.load_jsonl(
        &format!("{}\n{}", helpers::TEST_DATA, person_row("Zoe")),
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let rows = count_rows(&db, "node:Person").await;
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.sweep.contains(&first), "{:?}", plan.sweep);
    assert!(
        plan.sweep_paths
            .iter()
            .any(|path| path.starts_with("data/"))
    );
    assert!(
        plan.sweep_paths
            .iter()
            .any(|path| path.starts_with("_indices/"))
    );

    let stats = {
        let _fp = catalog::CLEANUP_SWEEP_PRE_MANIFEST_DELETE.fire_always();
        db.cleanup_as(keep_one(), None).await.unwrap()
    };
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(
        row.error
            .as_deref()
            .is_some_and(|error| error.contains("cleanup.sweep_pre_manifest_delete")),
        "{row:?}"
    );
    assert!(detached_versions(&person_uri).await.contains(&first));
    let reader = Omnigraph::open(uri).await.unwrap();
    assert!(
        reader
            .entity_at("node:Person", "Alice", loaded)
            .await
            .unwrap()
            .is_some(),
        "a visible version must still have its rows"
    );
    drop(reader);
    assert_eq!(
        (row.manifests_removed, row.bytes_removed),
        (0, 0),
        "{row:?}"
    );
    let replanned = db.cleanup_plan(keep_one()).await.unwrap();
    let replanned = main_plan(&replanned, "node:Person");
    assert_eq!(
        (replanned.would_remove(), &replanned.sweep_paths),
        (plan.would_remove(), &plan.sweep_paths)
    );

    let stats = {
        let _fp = catalog::CLEANUP_SWEEP_PRE_FILE_DELETE.fire_always();
        db.cleanup_as(keep_one(), None).await.unwrap()
    };
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(
        row.error
            .as_deref()
            .is_some_and(|error| error.contains("cleanup.sweep_pre_file_delete")),
        "{row:?}"
    );
    assert_eq!(row.manifests_removed as usize, plan.would_remove().len());
    let remaining = detached_versions(&person_uri).await;
    assert!(plan.sweep.iter().all(|pin| !remaining.contains(pin)));
    let reader = Omnigraph::open(uri).await.unwrap();
    let error = reader
        .entity_at("node:Person", "Alice", loaded)
        .await
        .unwrap_err();
    assert!(
        matches!(error, OmniError::HistoricalVersionReclaimed { published_dataset_version } if published_dataset_version == first),
        "{error:?}"
    );
    assert_eq!(count_rows(&reader, "node:Person").await, rows);
    drop(reader);

    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(
        stats
            .iter()
            .all(|row| row.error.is_none() && row.manifests_removed == 0),
        "{stats:?}"
    );
    for path in &plan.sweep_paths {
        assert!(
            table_path_exists(&db, &person_uri, path).await,
            "young orphan missing: {path}"
        );
    }
    let retry = db.cleanup_plan(keep_one()).await.unwrap();
    for table in &retry.tables {
        assert!(
            table.errors.is_empty() && table.would_remove().is_empty(),
            "{table:?}"
        );
    }
    assert!(
        db.cleanup_plan_missing_paths(&report)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(count_rows(&db, "node:Person").await, rows);

    // Local storage lets us age the actual interrupted data, index and
    // transaction files beyond the store's orphan threshold.
    let base = std::path::Path::new(&person_uri);
    if base.is_absolute() {
        fn age(path: &std::path::Path) {
            if path.is_dir() {
                for entry in std::fs::read_dir(path).unwrap() {
                    age(&entry.unwrap().path());
                }
            } else {
                std::fs::File::options()
                    .write(true)
                    .open(path)
                    .unwrap()
                    .set_modified(std::time::SystemTime::UNIX_EPOCH)
                    .unwrap();
            }
        }
        for path in &plan.sweep_paths {
            age(&base.join(path));
        }
        let stats = db.cleanup_as(keep_one(), None).await.unwrap();
        assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
        for path in &plan.sweep_paths {
            assert!(
                !table_path_exists(&db, &person_uri, path).await,
                "aged orphan remains: {path}"
            );
        }
        assert!(
            db.cleanup_plan_missing_paths(&report)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(count_rows(&db, "node:Person").await, rows);
    }
}

#[tokio::test]
#[serial]
async fn collector_retry_hides_manifests_before_files_issue_1094() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    assert_collector_hides_manifests_before_files(dir.path().to_str().unwrap()).await;
}

/// A pass stopped between two manifests has deleted just the first
/// manifest. Even files shared by several swept versions must still exist.
async fn assert_collector_retry_after_a_pass_stopped_between_manifests_finishes_the_sweep(
    uri: &str,
    scoped: bool,
) {
    let db = helpers::init_and_load_at(uri, helpers::TEST_SCHEMA).await;
    // Serving scopes file I/O through Lance's file-object-store provider,
    // whose list/delete path also removes the directory and can return NotFound.
    let db = if scoped {
        helpers::session(
            Omnigraph::open_with_io_scope(uri, omnigraph::storage::StorageIoScope::new())
                .await
                .unwrap(),
        )
    } else {
        db
    };
    let person_uri = node_table_uri(&db, "Person").await;
    insert_person(&db, "main", "between-first").await;
    insert_person(&db, "main", "between-second").await;
    let rows = count_rows(&db, "node:Person").await;

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    let swept = plan.would_remove();
    assert!(
        swept.len() >= 2,
        "the fixture must sweep a manifest after its first: {swept:?}"
    );
    let swept_indices: Vec<_> = plan
        .sweep_paths
        .iter()
        .filter(|path| path.starts_with("_indices/"))
        .cloned()
        .collect();
    assert!(
        !swept_indices.is_empty(),
        "the fixture must sweep an index directory: {:?}",
        plan.sweep_paths
    );

    let stats = {
        let _fp = catalog::CLEANUP_SWEEP_BETWEEN_MANIFESTS.fire_always();
        db.cleanup_as(keep_one(), None).await.unwrap()
    };
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(
        row.error
            .as_deref()
            .is_some_and(|error| error.contains("cleanup.sweep_between_manifests")),
        "the interrupted pass reports the window: {row:?}"
    );
    assert_eq!(
        row.manifests_removed, 1,
        "the pass stopped after its first manifest: {row:?}"
    );
    let remaining = detached_versions(&person_uri).await;
    assert!(!remaining.contains(&swept[0]), "{remaining:?}");
    for version in &swept[1..] {
        assert!(
            remaining.contains(version),
            "{version} outlives the interrupted pass: {remaining:?}"
        );
    }
    for path in &plan.sweep_paths {
        assert!(
            table_path_exists(&db, &person_uri, path).await,
            "a visible manifest can still name {path}"
        );
    }

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert_eq!(
        plan.would_remove()
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        swept[1..].iter().copied().collect(),
        "the next pass plans the manifests the interrupted one left"
    );
    assert!(
        swept_indices
            .iter()
            .any(|path| plan.sweep_paths.contains(path)),
        "the next pass must still reclaim an index directory: {:?}",
        plan.sweep_paths
    );

    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert_eq!(row.manifests_removed as usize, swept.len() - 1, "{row:?}");
    for path in &plan.sweep_paths {
        assert!(
            !table_path_exists(&db, &person_uri, path).await,
            "retry left {path}"
        );
    }
    let remaining = detached_versions(&person_uri).await;
    for version in &swept {
        assert!(!remaining.contains(version), "{version} is gone");
    }
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    for plan in &report.tables {
        assert!(plan.errors.is_empty(), "{:?}", plan.errors);
        assert!(
            plan.would_remove().is_empty(),
            "{}: {:?}",
            plan.location,
            plan.would_remove()
        );
    }
    assert_eq!(
        db.cleanup_plan_missing_paths(&report).await.unwrap(),
        Vec::<(String, String)>::new(),
        "every retained root's paths still exist"
    );
    assert_eq!(count_rows(&db, "node:Person").await, rows);
}

#[tokio::test]
#[serial]
async fn collector_retry_after_a_pass_stopped_between_manifests_finishes_the_sweep() {
    let _scenario = FailScenario::setup();
    for scoped in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        assert_collector_retry_after_a_pass_stopped_between_manifests_finishes_the_sweep(
            dir.path().to_str().unwrap(),
            scoped,
        )
        .await;
    }
}

/// A dead staging must keep its files while its manifest is still visible.
/// A retry can still trace it and remove its private index directories.
async fn assert_collector_retry_after_a_pass_stopped_before_the_dead_manifests_removes_them(
    uri: &str,
) {
    let db = graph_with_unbuilt_indexes(uri).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person_uri).await;
    {
        let _fp = catalog::ENSURE_INDICES_POST_PHASE_B_PRE_MANIFEST_COMMIT.fire_always();
        let outcome = db.ensure_indices_as(None).await;
        assert!(
            outcome.is_err(),
            "the seam fails the index build before publish"
        );
    }
    let stranded = &detached_versions(&person_uri).await - &before;
    assert!(
        !stranded.is_empty(),
        "the interrupted index build strands its staging"
    );
    insert_person(&db, "main", "after").await;
    let rows = count_rows(&db, "node:Person").await;

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert_eq!(
        plan.dead_stagings()
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        stranded,
        "the head moved past the staging's recorded one: {:?}",
        plan.unpublished
    );
    let dead_indices: Vec<_> = plan
        .dead_paths
        .iter()
        .filter(|path| path.starts_with("_indices/"))
        .cloned()
        .collect();
    assert!(
        !dead_indices.is_empty(),
        "the fixture must reclaim an index directory only the dead staging names: {:?}",
        plan.dead_paths
    );

    let stats = {
        let _fp = catalog::CLEANUP_SWEEP_PRE_DEAD_MANIFEST_DELETE.fire_always();
        db.cleanup_as(keep_one(), None).await.unwrap()
    };
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(
        row.error
            .as_deref()
            .is_some_and(|error| error.contains("cleanup.sweep_pre_dead_manifest_delete")),
        "the interrupted pass reports the window: {row:?}"
    );
    assert!(
        stranded.is_subset(&detached_versions(&person_uri).await),
        "the dead manifests outlive the interrupted pass"
    );
    for path in &plan.dead_paths {
        assert!(
            table_path_exists(&db, &person_uri, path).await,
            "a visible manifest can still name {path}"
        );
    }

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert_eq!(
        plan.dead_stagings()
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        stranded,
        "the next pass judges the stagings dead again: {:?}",
        plan.unpublished
    );
    assert!(
        dead_indices
            .iter()
            .any(|path| plan.dead_paths.contains(path)),
        "the next pass must still reclaim an index directory: {:?}",
        plan.dead_paths
    );

    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert_eq!(
        row.manifests_removed as usize,
        stranded.len(),
        "the interrupted pass swept the published manifests; the retry removes the dead ones: {row:?}"
    );
    let remaining = detached_versions(&person_uri).await;
    for version in &stranded {
        assert!(!remaining.contains(version), "{version} is gone");
    }
    for path in &plan.dead_paths {
        assert!(
            !table_path_exists(&db, &person_uri, path).await,
            "retry left {path}"
        );
    }
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    for plan in &report.tables {
        assert!(plan.errors.is_empty(), "{:?}", plan.errors);
        assert!(
            plan.would_remove().is_empty() && plan.unpublished.is_empty(),
            "{}: {:?} {:?}",
            plan.location,
            plan.would_remove(),
            plan.unpublished
        );
    }
    assert_eq!(
        db.cleanup_plan_missing_paths(&report).await.unwrap(),
        Vec::<(String, String)>::new(),
        "every retained root's paths still exist"
    );
    assert_eq!(count_rows(&db, "node:Person").await, rows);
}

#[tokio::test]
#[serial]
async fn collector_retry_after_a_pass_stopped_before_the_dead_manifests_removes_them() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    assert_collector_retry_after_a_pass_stopped_before_the_dead_manifests_removes_them(
        dir.path().to_str().unwrap(),
    )
    .await;
}

/// The sweep's crash windows on RustFS/S3, when its test bucket is
/// configured. Each file fixture above runs on a fresh graph root.
#[tokio::test]
#[serial]
async fn s3_collector_retry_converges_after_every_sweep_window() {
    let roots = [
        "failpoints/sweep-before-manifests",
        "failpoints/sweep-between",
        "failpoints/sweep-dead",
    ]
    .map(helpers::s3_test_graph_uri);
    let [Some(before_manifests), Some(between), Some(dead)] = roots else {
        eprintln!(
            "skipping s3_collector_retry_converges_after_every_sweep_window: OMNIGRAPH_S3_TEST_BUCKET is not set"
        );
        return;
    };
    let _scenario = FailScenario::setup();
    assert_collector_hides_manifests_before_files(&before_manifests).await;
    assert_collector_retry_after_a_pass_stopped_between_manifests_finishes_the_sweep(
        &between, false,
    )
    .await;
    assert_collector_retry_after_a_pass_stopped_before_the_dead_manifests_removes_them(&dead).await;
}

/// The sweep's crash windows on configured Azure/Azurite. Each file
/// fixture above runs on a fresh graph root, followed by fixture cleanup.
#[tokio::test]
#[serial]
async fn azure_collector_retry_converges_after_every_sweep_window() {
    let roots = ["sweep-before-manifests", "sweep-between", "sweep-dead"].map(azure_test_graph_uri);
    let [Some(before_manifests), Some(between), Some(dead)] = roots else {
        eprintln!("skipping Azure sweep crash windows: OMNIGRAPH_AZURE_TEST_CONTAINER is not set");
        return;
    };
    let _scenario = FailScenario::setup();
    assert_collector_hides_manifests_before_files(&before_manifests).await;
    assert_collector_retry_after_a_pass_stopped_between_manifests_finishes_the_sweep(
        &between, false,
    )
    .await;
    assert_collector_retry_after_a_pass_stopped_before_the_dead_manifests_removes_them(&dead).await;
    for root in [before_manifests, between, dead] {
        delete_azure_graph(&root).await;
    }
}

/// A failed publish acknowledgement and unavailable readback leave publication
/// indeterminate. Its input protection survives the returned error until cleanup
/// observes the target publication and can safely expire the old witness.
#[tokio::test]
#[serial]
async fn branch_merge_in_doubt_keeps_input_tags_until_cleanup() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    db.load(
        "source",
        r#"{"type":"Person","data":{"name":"merge-indeterminate","age":42}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let source_pin = pinned_version(&db, "source", "node:Person").await;
    let source_rows = helpers::count_rows_branch(&db, "source", "node:Person").await;
    let native = helpers::open_dataset_head_exact(&format!("{uri}/__manifest"), None).await;
    let outcome = {
        let _ack = catalog::PUBLISH_POST_MERGE_PRE_ACK.fail_once_at(1);
        let _read = catalog::PUBLISH_READ_BACK.fail_once_at(1);
        db.branch_merge("source", "target").await
    };
    let error = outcome.unwrap_err();
    assert!(
        matches!(&error, OmniError::Manifest(manifest) if manifest.kind == ManifestErrorKind::Internal),
        "unknown publication remains an internal outcome: {error:?}"
    );
    assert!(error.to_string().contains("outcome is in doubt"), "{error}");
    // Census the pins while held. The normal CLI journey can see only the
    // post-merge tree, after these transient objects have been released.
    let format = &omnigraph_formats::catalog::merge_input_tag::FORMAT;
    let omnigraph_formats::Location::Graph(template) = format.location else {
        panic!("merge pins must have a graph location");
    };
    let protected = native.tags().list().await.unwrap();
    let pins: Vec<_> = protected
        .keys()
        .filter(|name| name.starts_with(omnigraph_formats::catalog::MERGE_INPUT_PREFIX))
        .map(|name| {
            assert!(
                omnigraph_core::branch_names::merge_input_owner(name)
                    .unwrap()
                    .is_some()
            );
            let path = dir.path().join(template.replace("<name>", name));
            assert!(path.is_file(), "missing {} at {path:?}", format.id);
            path
        })
        .collect();
    assert_eq!(
        pins.len(),
        2,
        "the acknowledged source and target guards must survive an in-doubt fast-forward"
    );

    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    assert!(pins.iter().all(|path| !path.exists()));
    assert!(
        !native
            .tags()
            .list()
            .await
            .unwrap()
            .keys()
            .any(|name| name.starts_with(omnigraph_formats::catalog::MERGE_INPUT_PREFIX)),
        "cleanup observes the landed publication and releases its expired input guards"
    );
    let reopened = helpers::session(Omnigraph::open(uri).await.unwrap());
    assert_eq!(
        pinned_version(&reopened, "target", "node:Person").await,
        source_pin
    );
    assert_eq!(
        helpers::count_rows_branch(&reopened, "target", "node:Person").await,
        source_rows,
        "the landed merge remains readable without replay"
    );
}

/// A failed authority probe after the proposal tag of a merge `as commit`
/// exists releases the observed tag but keeps the merge input holds: an
/// earlier tag create may still land. Rust, not `.gqt`: the observable is
/// native tags and uncertainty for a write that returned no id.
#[tokio::test]
#[serial]
async fn merge_as_commit_probe_failure_retains_inputs_issue_1067() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    db.load(
        "source",
        r#"{"type":"Person","data":{"name":"probe-failed","age":42}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let native = helpers::open_dataset_head_exact(&format!("{uri}/__manifest"), None).await;
    let target_pin = pinned_version(&db, "target", "node:Person").await;
    let outcome = {
        let _probe = catalog::PROPOSE_POST_TAG_PRE_PROBE.fail_once_at(1);
        db.branch_merge_as_with_options("source", "target", None, true)
            .await
    };
    let error = outcome.unwrap_err();
    assert!(
        error.is_manifest_publish_in_doubt(),
        "a released tag does not fence a pending duplicate create: {error}"
    );
    assert!(
        error.to_string().contains("propose.post_tag_pre_probe"),
        "{error}"
    );
    assert_eq!(
        error.completion_evidence(),
        Some(CompletionEvidence::Uncertain)
    );
    assert_eq!(
        pinned_version(&db, "target", "node:Person").await,
        target_pin
    );
    let tags = native.tags().list().await.unwrap();
    assert!(
        !tags.keys().any(|name| name.starts_with("unpublished_")),
        "rollback removed the observed proposal tag: {tags:?}"
    );
    assert_eq!(
        tags.keys()
            .filter(|name| name.starts_with("__omnigraph_merge_input_v1_"))
            .count(),
        2,
        "an uncertain proposal keeps both merge inputs: {tags:?}"
    );
    assert!(
        db.list_unpublished_commits(None).await.unwrap().is_empty(),
        "the deleted proposal is absent until any delayed create lands"
    );
}

const UNATTACHED_ROOT_QUERY: &str = r#"
query insert_root($name: String, $age: I32) as unattached branch {
    insert Person { name: $name, age: $age }
}
"#;

const UNATTACHED_CHILD_QUERY: &str = r#"
query insert_child($name: String, $age: I32, $base: String) as unattached branch on $base {
    insert Person { name: $name, age: $age }
}
"#;

/// The child declaration with its base spelled as a literal.
fn unattached_child_on(base: &str) -> String {
    format!(
        r#"
query insert_child($name: String, $age: I32) as unattached branch on "{base}" {{
    insert Person {{ name: $name, age: $age }}
}}
"#
    )
}

/// The parameters of one Person insert, with the base id of a child written
/// by parameter.
fn person_params(name: &str, age: i64, base: Option<&str>) -> omnigraph_compiler::ir::ParamMap {
    let mut strings = vec![("$name", name)];
    if let Some(base) = base {
        strings.push(("$base", base));
    }
    mixed_params(&strings, &[("$age", age)])
}

async fn person_count_at(db: &Omnigraph, target: ReadTarget) -> usize {
    db.snapshot_of(target)
        .await
        .unwrap()
        .open_dataset("node:Person")
        .await
        .unwrap()
        .count_rows(None)
        .await
        .unwrap()
}

fn manifest_kind(error: &OmniError) -> Option<ManifestErrorKind> {
    match error {
        OmniError::Manifest(error) => Some(error.kind),
        _ => None,
    }
}

/// The engine path of RFC "Unattached graph branches" end to end, in Rust
/// until the GQT runner substitutes `on "${name}"` (plan step 8): root,
/// children by literal and parameter, reads, refusals, publish refusal, drop.
#[tokio::test]
#[serial]
async fn unattached_root_and_child_write_read_refuse_publish_and_drop() {
    use omnigraph::db::GraphCommitKind;
    use omnigraph::error::ManifestConflictDetails;

    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let main_before = person_count_at(&db, ReadTarget::branch("main")).await;
    let main_commits = db.list_commits(Some("main")).await.unwrap();
    let main_head = main_commits[0].graph_commit_id.clone();

    let root = db
        .mutate_with_receipt(
            "main",
            UNATTACHED_ROOT_QUERY,
            "insert_root",
            &person_params("root", 1, None),
        )
        .await
        .unwrap();
    assert_eq!(root.branch, "main");
    assert_eq!(root.result.affected_nodes, 1);
    let root = root
        .commit
        .expect("an effectful root write reports its snapshot");
    assert_eq!(root.kind, GraphCommitKind::Unattached);
    assert!(!root.published);
    assert_eq!(
        root.root_commit_id.as_deref(),
        Some(root.graph_commit_id.as_str())
    );
    assert_eq!(root.parent_commit_id.as_deref(), Some(main_head.as_str()));
    assert_eq!(root.graph_branch, None);
    assert!(is_detached_version(root.graph_manifest_version));

    let child = db
        .mutate_with_receipt(
            "main",
            &unattached_child_on(&root.graph_commit_id),
            "insert_child",
            &person_params("child", 2, None),
        )
        .await
        .unwrap();
    assert_eq!(child.branch, "main");
    let child = child
        .commit
        .expect("an effectful child write reports its snapshot");
    assert_eq!(child.kind, GraphCommitKind::Unattached);
    assert_eq!(child.root_commit_id, root.root_commit_id);
    assert_eq!(
        child.parent_commit_id.as_deref(),
        Some(root.graph_commit_id.as_str())
    );
    assert_ne!(child.graph_commit_id, root.graph_commit_id);

    let grandchild = db
        .mutate_with_receipt(
            "main",
            UNATTACHED_CHILD_QUERY,
            "insert_child",
            &person_params("grandchild", 3, Some(&child.graph_commit_id)),
        )
        .await
        .unwrap()
        .commit
        .expect("a child by parameter reports its snapshot");
    assert_eq!(grandchild.root_commit_id, root.root_commit_id);
    assert_eq!(
        grandchild.parent_commit_id.as_deref(),
        Some(child.graph_commit_id.as_str())
    );

    let at = |id: &str| ReadTarget::snapshot(SnapshotId::new(id.to_string()));
    assert_eq!(
        person_count_at(&db, at(&root.graph_commit_id)).await,
        main_before + 1
    );
    assert_eq!(
        person_count_at(&db, at(&child.graph_commit_id)).await,
        main_before + 2
    );
    assert_eq!(
        person_count_at(&db, at(&grandchild.graph_commit_id)).await,
        main_before + 3
    );
    assert_eq!(
        person_count_at(&db, ReadTarget::branch("main")).await,
        main_before
    );
    assert_eq!(db.list_commits(Some("main")).await.unwrap(), main_commits);
    assert_eq!(db.get_commit(&child.graph_commit_id).await.unwrap(), child);
    assert!(db.list_unpublished_commits(None).await.unwrap().is_empty());
    let listed: Vec<String> = db
        .list_unattached_commits(None)
        .await
        .unwrap()
        .into_iter()
        .map(|commit| commit.graph_commit_id)
        .collect();
    assert_eq!(
        listed,
        [
            grandchild.graph_commit_id.clone(),
            child.graph_commit_id.clone(),
            root.graph_commit_id.clone()
        ],
        "live snapshots list newest first"
    );
    assert_eq!(
        db.commit_target_branch(&child.graph_commit_id)
            .await
            .unwrap(),
        "main"
    );

    let refused = db
        .mutate_with_receipt(
            "feature",
            &unattached_child_on(&root.graph_commit_id),
            "insert_child",
            &person_params("elsewhere", 4, None),
        )
        .await
        .unwrap_err();
    assert_eq!(manifest_kind(&refused), Some(ManifestErrorKind::BadRequest));
    assert!(
        refused.to_string().contains("is not the recorded target"),
        "{refused}"
    );
    let refused = db
        .mutate_with_receipt(
            "main",
            &unattached_child_on(&main_head),
            "insert_child",
            &person_params("published-base", 4, None),
        )
        .await
        .unwrap_err();
    assert_eq!(manifest_kind(&refused), Some(ManifestErrorKind::BadRequest));
    assert!(
        refused
            .to_string()
            .contains("is not an unattached snapshot"),
        "{refused}"
    );
    let refused = db
        .mutate_with_receipt(
            "main",
            &unattached_child_on("01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            "insert_child",
            &person_params("unknown-base", 4, None),
        )
        .await
        .unwrap_err();
    assert_eq!(manifest_kind(&refused), Some(ManifestErrorKind::NotFound));
    let refused = db
        .mutate_with_receipt(
            "main",
            UNATTACHED_CHILD_QUERY,
            "insert_child",
            &person_params("no-base", 4, None),
        )
        .await
        .unwrap_err();
    assert_eq!(manifest_kind(&refused), Some(ManifestErrorKind::BadRequest));
    assert!(refused.to_string().contains("is missing"), "{refused}");

    for id in [&root.graph_commit_id, &child.graph_commit_id] {
        let refused = db.publish_commit_as(id, None).await.unwrap_err();
        assert_eq!(
            refused.to_string(),
            format!("commit '{id}' is unattached and cannot publish")
        );
        let OmniError::Manifest(manifest_error) = refused else {
            panic!("a publish refusal is a typed manifest conflict");
        };
        assert_eq!(manifest_error.kind, ManifestErrorKind::Conflict);
        assert_eq!(
            manifest_error.details,
            Some(ManifestConflictDetails::UnattachedCannotPublish {
                graph_commit_id: id.clone()
            })
        );
    }
    assert_eq!(db.list_commits(Some("main")).await.unwrap(), main_commits);

    db.drop_commit_as(&root.graph_commit_id, None)
        .await
        .unwrap();
    for id in [
        &root.graph_commit_id,
        &child.graph_commit_id,
        &grandchild.graph_commit_id,
    ] {
        let missing = db.snapshot_of(at(id)).await.unwrap_err();
        assert_eq!(manifest_kind(&missing), Some(ManifestErrorKind::NotFound));
        assert!(missing.to_string().contains("not found"), "{missing}");
    }
    assert!(db.list_unattached_commits(None).await.unwrap().is_empty());
    let repeated = db
        .drop_commit_as(&root.graph_commit_id, None)
        .await
        .unwrap_err();
    assert_eq!(manifest_kind(&repeated), Some(ManifestErrorKind::NotFound));
    assert_eq!(
        person_count_at(&db, ReadTarget::branch("main")).await,
        main_before
    );
    assert_eq!(db.list_commits(Some("main")).await.unwrap(), main_commits);
}

/// A child write whose base is dropped between its resolution and its effect
/// gates refuses under the gates, before any detached table commit: the
/// table's detached manifests and main are as they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn unattached_child_refuses_after_its_base_is_dropped_before_the_gates() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    let main_before = person_count_at(&db, ReadTarget::branch("main")).await;
    let root = db
        .mutate_with_receipt(
            "main",
            UNATTACHED_ROOT_QUERY,
            "insert_root",
            &person_params("root", 1, None),
        )
        .await
        .unwrap()
        .commit
        .unwrap();
    let person_uri = node_table_uri(&db, "Person").await;
    let staged_before = detached_versions(&person_uri).await;

    let parked =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let writer = {
        let db = Arc::clone(&db);
        let query = unattached_child_on(&root.graph_commit_id);
        tokio::spawn(async move {
            db.mutate_with_receipt(
                "main",
                &query,
                "insert_child",
                &person_params("child", 2, None),
            )
            .await
        })
    };
    parked.wait_until_reached().await;
    let dropper = helpers::session(Omnigraph::open(&uri).await.unwrap());
    dropper
        .drop_commit_as(&root.graph_commit_id, None)
        .await
        .unwrap();
    parked.release();
    let refused = writer.await.unwrap().unwrap_err();
    assert_eq!(manifest_kind(&refused), Some(ManifestErrorKind::NotFound));
    assert!(
        refused.to_string().contains("dropped before the write"),
        "{refused}"
    );
    assert_eq!(
        detached_versions(&person_uri).await,
        staged_before,
        "the refused child committed no detached table version"
    );
    assert!(db.list_unattached_commits(None).await.unwrap().is_empty());
    assert_eq!(
        person_count_at(&db, ReadTarget::branch("main")).await,
        main_before
    );
}

/// A root and a child of it on main, written through the engine.
async fn write_unattached_root_and_child(
    db: &Session,
) -> (omnigraph::db::GraphCommit, omnigraph::db::GraphCommit) {
    let root = db
        .mutate_with_receipt(
            "main",
            UNATTACHED_ROOT_QUERY,
            "insert_root",
            &person_params("root", 1, None),
        )
        .await
        .unwrap()
        .commit
        .expect("an effectful root write reports its snapshot");
    let child = db
        .mutate_with_receipt(
            "main",
            &unattached_child_on(&root.graph_commit_id),
            "insert_child",
            &person_params("child", 2, None),
        )
        .await
        .unwrap()
        .commit
        .expect("an effectful child write reports its snapshot");
    (root, child)
}

/// The detached Person version the snapshot `id` pins.
async fn person_pin_at(db: &Omnigraph, id: &str) -> u64 {
    db.snapshot_of(ReadTarget::snapshot(SnapshotId::new(id.to_string())))
        .await
        .unwrap()
        .open_dataset("node:Person")
        .await
        .unwrap()
        .published_dataset_version()
}

/// Keep one `__manifest` version per branch and reap at any age: what the
/// collector roots is the only thing that survives.
fn keep_one_at_any_age() -> omnigraph::db::CleanupPolicyOptions {
    omnigraph::db::CleanupPolicyOptions {
        keep_versions: Some(1),
        older_than: Some(std::time::Duration::ZERO),
    }
}

/// Every detached Person manifest aged to the epoch.
fn age_detached_manifests(person_uri: &str) {
    for entry in std::fs::read_dir(std::path::Path::new(person_uri).join("_versions")).unwrap() {
        let path = entry.unwrap().path();
        if path.file_name().unwrap().to_string_lossy().starts_with('d') {
            std::fs::File::open(path)
                .unwrap()
                .set_times(
                    std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH),
                )
                .unwrap();
        }
    }
}

async fn unattached_tags(uri: &str) -> std::collections::BTreeSet<String> {
    helpers::open_dataset_head_exact(&format!("{uri}/__manifest"), None)
        .await
        .tags()
        .list()
        .await
        .unwrap()
        .into_keys()
        .filter(|name| name.starts_with("unattached_"))
        .collect()
}

/// A live chain's complete result pins are roots: a cleanup that reaps at
/// any age keeps the root's and the child's detached Person versions, their
/// tags and their reads (RFC "Unattached graph branches", collector).
#[tokio::test]
#[serial]
async fn unattached_live_chain_pins_are_rooted_and_survive_cleanup() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = db.uri().to_string();
    let main_before = person_count_at(&db, ReadTarget::branch("main")).await;
    let (root, child) = write_unattached_root_and_child(&db).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let root_pin = person_pin_at(&db, &root.graph_commit_id).await;
    let child_pin = person_pin_at(&db, &child.graph_commit_id).await;
    assert_ne!(root_pin, child_pin);
    age_detached_manifests(&person_uri);

    let report = db.cleanup_plan(keep_one_at_any_age()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert!(
        plan.roots.contains(&root_pin) && plan.roots.contains(&child_pin),
        "a live snapshot's pins are roots: {:?}",
        plan.roots
    );
    assert!(report.expired_unattached_tags.is_empty());
    assert_eq!(report.retained_unattached_tags.len(), 2);
    assert!(
        report.retained_unattached_tags.iter().any(|record| {
            record.graph_commit_id == child.graph_commit_id
                && record.parent_commit_id == root.graph_commit_id
                && record.root_commit_id == root.graph_commit_id
        }),
        "{:?}",
        report.retained_unattached_tags
    );

    let rows = db.cleanup_as(keep_one_at_any_age(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    let remaining = detached_versions(&person_uri).await;
    assert!(
        remaining.contains(&root_pin) && remaining.contains(&child_pin),
        "the rooted pins survive the reap: {remaining:?}"
    );
    assert_eq!(unattached_tags(&uri).await.len(), 2);
    let at = |id: &str| ReadTarget::snapshot(SnapshotId::new(id.to_string()));
    assert_eq!(
        person_count_at(&db, at(&root.graph_commit_id)).await,
        main_before + 1
    );
    assert_eq!(
        person_count_at(&db, at(&child.graph_commit_id)).await,
        main_before + 2
    );
    assert_eq!(db.list_unattached_commits(None).await.unwrap().len(), 2);

    let grandchild = db
        .mutate_with_receipt(
            "main",
            &unattached_child_on(&child.graph_commit_id),
            "insert_child",
            &person_params("grandchild", 3, None),
        )
        .await
        .unwrap()
        .commit
        .unwrap();
    let grandchild_pin = person_pin_at(&db, &grandchild.graph_commit_id).await;
    let child_tag = format!(
        "unattached_{}_{}",
        root.graph_commit_id, child.graph_commit_id
    );
    let main = helpers::open_dataset_head_exact(&format!("{uri}/__manifest"), None).await;
    main.tags().delete(&child_tag).await.unwrap();
    insert_person(&db, "main", "after-missing-ancestor").await;
    age_detached_manifests(&person_uri);
    let report = db.cleanup_plan(keep_one_at_any_age()).await.unwrap();
    assert!(report.expired_unattached_tags.is_empty());
    assert_eq!(report.retained_unattached_tags.len(), 2);
    let plan = main_plan(&report, "node:Person");
    assert!(plan.roots.contains(&grandchild_pin));
    assert!(plan.roots.contains(&root_pin));
    let rows = db.cleanup_as(keep_one_at_any_age(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    let remaining = detached_versions(&person_uri).await;
    assert!(remaining.contains(&grandchild_pin));
    assert!(remaining.contains(&root_pin));
    assert_eq!(unattached_tags(&uri).await.len(), 2);
    let refused = db
        .drop_commit_as(&root.graph_commit_id, None)
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("required ancestor"),
        "{refused}"
    );
    assert_eq!(unattached_tags(&uri).await.len(), 2);

    let refused = db
        .snapshot_of(at(&grandchild.graph_commit_id))
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("required ancestor"),
        "{refused}"
    );
}

/// A head advance expires the chain: its pins are no longer roots, cleanup
/// releases the child's tag before the root's with a readback each, and a
/// failure between the two leaves the root addressable for the retry.
#[tokio::test]
#[serial]
async fn cleanup_releases_expired_unattached_tags_descendants_first() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = db.uri().to_string();
    let main_before = person_count_at(&db, ReadTarget::branch("main")).await;
    let (root, child) = write_unattached_root_and_child(&db).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let root_pin = person_pin_at(&db, &root.graph_commit_id).await;
    let child_pin = person_pin_at(&db, &child.graph_commit_id).await;
    let root_tag = format!(
        "unattached_{}_{}",
        root.graph_commit_id, root.graph_commit_id
    );
    let child_tag = format!(
        "unattached_{}_{}",
        root.graph_commit_id, child.graph_commit_id
    );
    assert_eq!(
        unattached_tags(&uri).await,
        std::collections::BTreeSet::from([root_tag.clone(), child_tag.clone()])
    );
    insert_person(&db, "main", "after").await;
    age_detached_manifests(&person_uri);

    let report = db.cleanup_plan(keep_one_at_any_age()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert!(
        !plan.roots.contains(&root_pin) && !plan.roots.contains(&child_pin),
        "an expired snapshot roots nothing: {:?}",
        plan.roots
    );
    assert!(report.retained_unattached_tags.is_empty());
    let order: Vec<&str> = omnigraph::db::unattached_release_order(
        &report.expired_unattached_tags,
        &report.retained_unattached_tags,
    )
    .into_iter()
    .map(|record| record.name.as_str())
    .collect();
    assert_eq!(order, [child_tag.as_str(), root_tag.as_str()]);

    let interrupted = {
        let _fp = catalog::CLEANUP_POST_UNATTACHED_RELEASE.fail_once_at(1);
        db.cleanup_as(keep_one_at_any_age(), None)
            .await
            .unwrap_err()
    };
    assert!(
        interrupted
            .to_string()
            .contains("cleanup.post_unattached_release"),
        "{interrupted}"
    );
    assert_eq!(
        unattached_tags(&uri).await,
        std::collections::BTreeSet::from([root_tag.clone()]),
        "the child's tag went first; the root's stays for the retry"
    );

    let rows = db.cleanup_as(keep_one_at_any_age(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    assert!(unattached_tags(&uri).await.is_empty());
    let at = |id: &str| ReadTarget::snapshot(SnapshotId::new(id.to_string()));
    for id in [&root.graph_commit_id, &child.graph_commit_id] {
        let missing = db.snapshot_of(at(id)).await.unwrap_err();
        assert_eq!(manifest_kind(&missing), Some(ManifestErrorKind::NotFound));
    }
    assert!(db.list_unattached_commits(None).await.unwrap().is_empty());
    let remaining = detached_versions(&person_uri).await;
    assert!(
        !remaining.contains(&root_pin) && !remaining.contains(&child_pin),
        "the unrooted pins are reaped: {remaining:?}"
    );
    assert_eq!(
        person_count_at(&db, ReadTarget::branch("main")).await,
        main_before + 1
    );
    let rows = db.cleanup_as(keep_one_at_any_age(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
}

/// Cancellation preserves accepted inputs until the target's exact publication
/// witness changes. A later cleanup then releases the abandoned protection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn abandoned_merge_input_tags_expire_after_target_advances_issue_1589() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(
        Omnigraph::init(
            &uri,
            "node Person {\n    name: String @key\n    age: I32\n}",
        )
        .await
        .unwrap(),
    );
    db.load(
        "main",
        r#"{"type":"Person","data":{"name":"p","age":0}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    for age in [1, 2] {
        db.load(
            "source",
            &format!(r#"{{"type":"Person","data":{{"name":"p","age":{age}}}}}"#),
            LoadMode::Replace,
        )
        .await
        .unwrap();
    }
    let captured = pinned_version(&db, "source", "node:Person").await;
    let person_uri = node_table_uri(&db, "Person").await;
    let captured_path =
        std::path::Path::new(&person_uri).join(format!("_versions/d{captured}.manifest"));
    let merger = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let parked =
        helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE);
    let merge = tokio::spawn(async move { merger.branch_merge("source", "target").await });
    parked.wait_until_reached().await;
    let native = helpers::open_dataset_head_exact(&format!("{uri}/__manifest"), None).await;
    let tags = native.tags().list().await.unwrap();
    assert!(
        tags.keys()
            .any(|name| name.starts_with("__omnigraph_merge_input_v1_")),
        "accepted merge must have durable input protection"
    );
    merge.abort();
    parked.release();
    assert!(merge.await.unwrap_err().is_cancelled());
    // A second invocation has the same inputs and witness, but its PUTs do
    // not reach storage until after cleanup records the first one's nonces.
    let delayed = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let captured_commit = branch_head_commit_id(dir.path(), "source").await.unwrap();
    let before_puts =
        helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_MERGE_PRE_INPUT_TAGS);
    let late = tokio::spawn(async move { delayed.branch_merge("source", "target").await });
    before_puts.wait_until_reached().await;
    let collected = second_process(
        &uri,
        "collector_advance_merge_source",
        r#"{"type":"Person","data":{"name":"other","age":3}}"#,
    )
    .await;
    before_puts.release();
    collected.unwrap();
    let refused = late
        .await
        .unwrap()
        .unwrap_err()
        .into_completion_evidence()
        .0;
    assert!(
        matches!(&refused, OmniError::SnapshotReleased { graph_commit_id }
            if graph_commit_id == &captured_commit),
        "{refused:?}",
    );
    assert_eq!(
        native
            .tags()
            .list()
            .await
            .unwrap()
            .keys()
            .collect::<std::collections::BTreeSet<_>>(),
        tags.keys().collect::<std::collections::BTreeSet<_>>(),
        "the delayed invocation releases only its own tags",
    );
    assert!(
        captured_path.is_file(),
        "the recorded nonce keeps its exact input on disk"
    );
    db.load(
        "target",
        r#"{"type":"Person","data":{"name":"q","age":4}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    // An epoch-only claim leaves the pins in the inventory unchanged. Transfer
    // main while the collector is planning to unlink the tags and captured version.
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
    let collecting = db.clone();
    let capture =
        helpers::failpoint::Rendezvous::park_first(&catalog::CLEANUP_COLLECTOR_POST_SNAPSHOT);
    let run = tokio::spawn(async move { collecting.cleanup_as(keep_one(), None).await });
    capture.wait_until_reached().await;
    second_process(&uri, "branch_claim", "main=2")
        .await
        .unwrap();
    let before = helpers::files_under(dir.path());
    let tags_before = serde_json::to_value(native.tags().list().await.unwrap()).unwrap();
    capture.release();
    let refused = run
        .await
        .unwrap()
        .expect_err("a displaced main owner cannot collect expired tags or graph history");
    assert_eq!(
        refused.completion_evidence(),
        Some(CompletionEvidence::BeforeEffect)
    );
    assert_eq!(writer_fenced(refused), (Some(1), None, 2));
    assert_eq!(helpers::files_under(dir.path()), before);
    assert!(captured_path.is_file());
    assert_eq!(
        serde_json::to_value(native.tags().list().await.unwrap()).unwrap(),
        tags_before
    );

    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 3);
    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    assert!(
        !captured_path.exists(),
        "revoked target witness releases the old source pin"
    );
    assert!(
        !native
            .tags()
            .list()
            .await
            .unwrap()
            .keys()
            .any(|name| name.starts_with("__omnigraph_merge_input_v1_")),
        "cleanup removes only the expired merge protection tags"
    );
    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&reopened, "target", "node:Person").await,
        2
    );
}

/// A successor inventories a prepared release again. A completed release lets
/// it resume the same sweep without publishing another retention decision.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cleanup_resumes_a_durable_release_after_process_loss_issue_1589() {
    for (crash_at, publications) in [
        ("cleanup.post_release_preparation", 1_u64),
        ("cleanup.post_release_completion", 2),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::init_and_load(&dir).await;
        insert_person(&db, "main", "before").await;
        let obsolete = pinned_version(&db, "main", "node:Person").await;
        insert_person(&db, "main", "after").await;
        let expected_rows = helpers::count_rows_branch(&db, "main", "node:Person").await;
        let table = node_table_uri(&db, "Person").await;
        let pins = detached_versions(&table).await;
        assert!(pins.contains(&obsolete));
        let head = branch_head_commit_id(dir.path(), "main").await.unwrap();
        assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
        let manifest = format!("{uri}/__manifest");
        let version = || async {
            helpers::open_dataset_head_exact(&manifest, None)
                .await
                .version()
                .version
        };
        let before = version().await;
        second_process(uri, "crash_during_cleanup", crash_at)
            .await
            .unwrap();
        assert_eq!(version().await, before + 1 + publications, "{crash_at}");
        let state = omnigraph_catalog::cleanup_release::CleanupRelease::read(
            &helpers::open_dataset_head_exact(&manifest, None).await,
        )
        .await
        .unwrap();
        assert_eq!(state.preparing.is_some(), publications == 1, "{crash_at}");
        assert_eq!(state.completed.is_some(), publications == 2, "{crash_at}");
        assert_eq!(detached_versions(&table).await, pins, "{crash_at}");

        let files = helpers::files_under(dir.path());
        let error = db.cleanup_as(keep_one(), None).await.unwrap_err();
        assert_eq!(writer_fenced(error).2, 2);
        assert_eq!(helpers::files_under(dir.path()), files);
        drop(db);
        let successor = helpers::session(Omnigraph::open(uri).await.unwrap());
        assert_eq!(successor.claim_branch_writer("main").await.unwrap(), 3);
        let resumed_at = version().await;
        if state.preparing.is_some() {
            let _scenario = FailScenario::setup();
            let _fail = catalog::CLEANUP_COLLECTOR_POST_SNAPSHOT.fire_once_at(1);
            successor
                .cleanup_as(keep_one(), None)
                .await
                .expect_err("an interrupted inventory cannot finish a prepared release");
            assert_eq!(version().await, resumed_at);
            assert_eq!(detached_versions(&table).await, pins);
        }
        let rows = successor.cleanup_as(keep_one(), None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        assert!(
            !detached_versions(&table).await.contains(&obsolete),
            "{crash_at}"
        );
        assert_eq!(
            version().await,
            resumed_at + (2 - publications),
            "{crash_at}"
        );
        assert_eq!(
            branch_head_commit_id(dir.path(), "main").await.unwrap(),
            head
        );
        assert_eq!(
            helpers::count_rows_branch(&successor, "main", "node:Person").await,
            expected_rows
        );
        let swept_version = version().await;
        successor.cleanup_as(keep_one(), None).await.unwrap();
        assert_eq!(
            version().await,
            swept_version,
            "unchanged release at {crash_at}"
        );
    }
}

/// Manifest trees first observed after a collector's root cut belong to the
/// next pass, including retired providers of newly published merged parents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cleanup_keeps_a_late_retired_merge_base_provider() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = helpers::session(
        Omnigraph::init(
            &uri,
            "node Person {\n    name: String @key\n    age: I32\n}",
        )
        .await
        .unwrap(),
    );
    for name in ["p", "q"] {
        db.load(
            "main",
            &format!(r#"{{"type":"Person","data":{{"name":"{name}","age":0}}}}"#),
            LoadMode::Replace,
        )
        .await
        .unwrap();
    }
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    let cleaner = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::CLEANUP_TABLE_GC);
    let cleanup = tokio::spawn(async move { cleaner.cleanup_as(keep_one(), None).await });
    parked.wait_until_reached().await;
    let child_uri = uri.clone();
    let child = tokio::task::spawn_blocking(move || {
        run_rfc023_external_writer_action(
            child_uri,
            LoadMode::Replace,
            r#"{"type":"Person","data":{"name":"p","age":1}}"#.to_string(),
            "collector_late_base_carrier",
        )
    })
    .await;
    parked.release();
    let rows = cleanup.await.unwrap().unwrap();
    child.unwrap().unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    for (branch, name) in [("source", "p"), ("target", "q")] {
        reopened
            .load(
                branch,
                &format!(r#"{{"type":"Person","data":{{"name":"{name}","age":2}}}}"#),
                LoadMode::Replace,
            )
            .await
            .unwrap();
    }
    let merger = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        merger
            .branch_merge("source", "target")
            .await
            .unwrap()
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    let snapshot = helpers::snapshot_branch(&merger, "target").await.unwrap();
    let person = snapshot.open_dataset("node:Person").await.unwrap();
    assert_eq!(
        person
            .count_rows(Some("age = 2".to_string()))
            .await
            .unwrap(),
        2
    );
}

/// A storage failure met while planning a read (opening a table for its
/// index facts, or for the scan-access split) reaches the query door as the
/// injected `Manifest` error itself, not a planner-error wrapper.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn planning_source_failures_keep_their_error_class() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::init_and_load(&dir).await;
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Planned")], &[("$age", 7)]),
    )
    .await
    .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    let lookup = params(&[("$name", "Planned")]);
    for seam in [
        &catalog::QUERY_INDEX_FACTS_PRE_LOAD,
        &catalog::QUERY_SCAN_ACCESS_PRE_TABLE_OPEN,
    ] {
        let _failpoint = seam.fire_always();
        let error = db
            .query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "get_person",
                &lookup,
            )
            .await
            .expect_err("the injected planning failure must surface");
        assert!(
            matches!(
                &error,
                OmniError::Manifest(manifest)
                    if manifest.kind == ManifestErrorKind::BadRequest
                        && manifest.message
                            == format!("injected failpoint triggered: {}", seam.name())
            ),
            "{}: {error}",
            seam.name()
        );
    }
    let rows = db
        .query(
            ReadTarget::branch("main"),
            TEST_QUERIES,
            "get_person",
            &lookup,
        )
        .await
        .expect("the next read plans and runs");
    assert_eq!(rows.num_rows(), 1);
}

/// A publish parked on either side of its `__manifest` commit holds no
/// coordinator lock: a read on the same handle completes beside it, binding
/// the installed state, and reads the published row once the publish returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn read_on_the_handle_completes_while_its_publish_is_parked() {
    for (seam, published_while_parked) in [
        (&catalog::GRAPH_PUBLISH_BEFORE_COMMIT_APPEND, false),
        (&catalog::GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT, true),
    ] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(init_and_load(&dir).await);
        let lookup = params(&[("$name", "parked-publish")]);
        let base_version = db
            .snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .graph_manifest_version();

        let rendezvous = helpers::failpoint::Rendezvous::park_first(seam);
        let writer = {
            let db = Arc::clone(&db);
            tokio::spawn(async move { insert_person(&db, "main", "parked-publish").await })
        };
        rendezvous.wait_until_reached().await;

        let snapshot = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db.snapshot_of(ReadTarget::branch("main")),
        )
        .await
        .unwrap_or_else(|_| panic!("{}: snapshot_of waits on the parked publish", seam.name()))
        .unwrap();
        let rows = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db.query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "get_person",
                &lookup,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{}: a query waits on the parked publish", seam.name()))
        .unwrap();
        assert_eq!(
            snapshot.graph_manifest_version() > base_version,
            published_while_parked,
            "{}: the read binds the `__manifest` head as it stands",
            seam.name()
        );
        assert_eq!(
            rows.num_rows(),
            usize::from(published_while_parked),
            "{}",
            seam.name()
        );
        assert!(
            !writer.is_finished(),
            "{}: the publish is still parked",
            seam.name()
        );

        rendezvous.release();
        writer.await.unwrap();
        assert!(
            !rendezvous.timed_out(),
            "{}: released, not timed out",
            seam.name()
        );
        let rows = db
            .query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "get_person",
                &lookup,
            )
            .await
            .unwrap();
        assert_eq!(rows.num_rows(), 1, "{}", seam.name());
    }
}

/// Two reads on one handle refresh a stale coordinator concurrently; the one
/// that read the older `__manifest` version installs last and is refused by
/// `supersedes`, so the installed state stays at the newest version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn concurrent_stale_refreshes_on_one_handle_keep_the_newest_installed() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let writer = init_and_load(&dir).await;
    let reader = Arc::new(helpers::session(
        Omnigraph::open(writer.uri()).await.unwrap(),
    ));
    reader
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap();
    insert_person(&writer, "main", "first-refresh").await;
    let older = writer
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();

    let rendezvous =
        helpers::failpoint::Rendezvous::park_first(&catalog::READ_REFRESH_POST_STATE_PRE_LINEAGE);
    let parked = {
        let reader = Arc::clone(&reader);
        tokio::spawn(async move { reader.snapshot_of(ReadTarget::branch("main")).await })
    };
    rendezvous.wait_until_reached().await;
    insert_person(&writer, "main", "second-refresh").await;
    let newest = writer
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();
    assert!(newest > older);
    let racing = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        reader.snapshot_of(ReadTarget::branch("main")),
    )
    .await
    .expect("a second refresh waits on the parked one")
    .unwrap();
    assert_eq!(racing.graph_manifest_version(), newest);

    rendezvous.release();
    let late = parked.await.unwrap().unwrap();
    assert!(!rendezvous.timed_out(), "released, not timed out");
    assert_eq!(
        late.graph_manifest_version(),
        older,
        "the parked refresh resolves the version it read"
    );

    for name in ["first-refresh", "second-refresh"] {
        let rows = reader
            .query(
                ReadTarget::branch("main"),
                TEST_QUERIES,
                "get_person",
                &params(&[("$name", name)]),
            )
            .await
            .unwrap();
        assert_eq!(rows.num_rows(), 1, "{name} after the newest install");
    }
}

/// Run `action` on `payload` in a second process on `uri`: it holds no writer
/// epoch of its own and shares none of this process's gates.
async fn second_process(
    uri: &str,
    action: &'static str,
    payload: &str,
) -> std::result::Result<(), String> {
    let (uri, payload) = (uri.to_string(), payload.to_string());
    tokio::task::spawn_blocking(move || {
        run_rfc023_external_writer_action(uri, LoadMode::Append, payload, action)
    })
    .await
    .unwrap()
}

/// The epochs of a `WriterFenced` refusal: held, read, current.
fn writer_fenced(error: OmniError) -> (Option<u64>, Option<u64>, u64) {
    match error.into_completion_evidence().0 {
        OmniError::Manifest(manifest) => match manifest.details {
            Some(omnigraph::error::ManifestConflictDetails::WriterFenced {
                held,
                read,
                current,
            }) => (held, read, current),
            details => panic!(
                "not a writer-fenced refusal: {details:?}: {}",
                manifest.message
            ),
        },
        other => panic!("not a writer-fenced refusal: {other:?}"),
    }
}

async fn try_insert(db: &Session, branch: &str, name: &str) -> omnigraph::error::Result<()> {
    db.mutate(
        branch,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", name)], &[("$age", 30)]),
    )
    .await
    .map(|_| ())
}

fn person_row(name: &str) -> String {
    format!(r#"{{"type":"Person","data":{{"name":"{name}","age":50}}}}"#)
}

/// A second process claims `main` while the owner's publish is parked before
/// its `__manifest` put: the publish is refused with nothing written, and the
/// refusal leaves the owner holding nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_fences_a_publish_parked_before_its_put() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
    let people = count_rows(&db, "node:Person").await;

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::PUBLISH_PRE_MERGE);
    let owner = Arc::clone(&db);
    let write = tokio::spawn(async move { try_insert(&owner, "main", "fenced-out").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_claim", "main=2")
        .await
        .unwrap();
    parked.release();

    let refused = write
        .await
        .unwrap()
        .expect_err("a claim landed below the parked put");
    assert_eq!(writer_fenced(refused), (Some(1), None, 2));
    let next = try_insert(&db, "main", "still-fenced")
        .await
        .expect_err("the owner was fenced");
    assert_eq!(
        writer_fenced(next),
        (None, None, 2),
        "the refusal cleared what the owner held"
    );
    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(count_rows(&reader, "node:Person").await, people);
}

/// A claim parked before its put loses that version to a write of the
/// generation it fences: the claim lands one version above, and the next
/// write by a process that holds nothing is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_lands_above_a_late_write_and_fences_the_next() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    let people = count_rows(&db, "node:Person").await;

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::PUBLISH_PRE_MERGE);
    let claimer = Arc::clone(&db);
    let claim = tokio::spawn(async move { claimer.claim_branch_writer("main").await });
    parked.wait_until_reached().await;
    second_process(&uri, "load", &person_row("late-writer"))
        .await
        .unwrap();
    parked.release();
    assert_eq!(claim.await.unwrap().unwrap(), 1);

    let refused = second_process(&uri, "load", &person_row("fenced-writer"))
        .await
        .expect_err("the branch is claimed and that process holds nothing");
    assert!(
        refused.contains("WriterFenced { held: None, read: None, current: 1 }"),
        "{refused}"
    );
    insert_person(&db, "main", "owner-writer").await;
    let names = collect_column_strings(&read_table(&db, "node:Person").await, "name");
    assert_eq!(names.len(), people + 2, "{names:?}");
    for (name, present) in [
        ("late-writer", true),
        ("owner-writer", true),
        ("fenced-writer", false),
    ] {
        assert_eq!(names.iter().any(|row| row == name), present, "{name}");
    }
}

/// Two processes claim `main` at once: the claim that loses the version is
/// refused with the epoch it read, and a later claim is a takeover that lands
/// above the winner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_race_refuses_the_loser_with_the_epoch_it_read() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::PUBLISH_PRE_MERGE);
    let claimer = Arc::clone(&db);
    let claim = tokio::spawn(async move { claimer.claim_branch_writer("main").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_claim", "main=1")
        .await
        .unwrap();
    parked.release();

    let refused = claim
        .await
        .unwrap()
        .expect_err("the other claim took the version");
    assert_eq!(writer_fenced(refused), (None, Some(0), 1));
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 2);
    insert_person(&db, "main", "second-owner").await;
}

/// A branch whose claiming process has exited has no owner: every writer is
/// refused until it claims, and the owner's own claim answers its epoch and
/// writes no version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_is_required_of_every_writer_once_a_branch_is_claimed() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    let keep_all = omnigraph::db::CleanupPolicyOptions {
        keep_versions: Some(u32::MAX),
        older_than: None,
    };
    // Clear obsolete staging from initialization. This run preserves every
    // published commit, and repeating it has no files left to reclaim.
    let rows = db.cleanup_as(keep_all.clone(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    second_process(&uri, "branch_claim", "main=1")
        .await
        .unwrap();

    let before = helpers::files_under(dir.path());
    let refused = db
        .cleanup_as(keep_all.clone(), None)
        .await
        .expect_err("cleanup must check main even when there is nothing to reclaim");
    assert_eq!(writer_fenced(refused), (None, None, 1));
    assert_eq!(helpers::files_under(dir.path()), before);
    let refused = try_insert(&db, "main", "no-owner")
        .await
        .expect_err("the claimer exited and this process holds nothing");
    assert_eq!(writer_fenced(refused), (None, None, 1));
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 2);
    let version = version_main(&db).await.unwrap();
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 2);
    assert_eq!(version_main(&db).await.unwrap(), version);
    let rows = db.cleanup_as(keep_all, None).await.unwrap();
    assert!(
        rows.iter().all(|row| row.error.is_none()
            && row.old_versions_removed == 0
            && row.bytes_removed == 0),
        "{rows:?}"
    );
    insert_person(&db, "main", "owner").await;
}

/// A second process claims `main` while a schema apply is parked before its
/// effects: the apply's publication is refused by the epoch and the schema
/// stays as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_refuses_a_parked_schema_apply() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(helpers::session(
        Omnigraph::init(&uri, SCHEMA_V1).await.unwrap(),
    ));

    let parked =
        helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_APPLY_POST_LOCK_PRE_EFFECT);
    let applier = Arc::clone(&db);
    let apply = tokio::spawn(async move { applier.apply_schema(SCHEMA_V2_ADDED_TYPE).await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_claim", "main=1")
        .await
        .unwrap();
    parked.release();

    let refused = apply
        .await
        .unwrap()
        .expect_err("the claim fenced the applying process");
    assert_eq!(writer_fenced(refused), (None, None, 1));
    let reopened = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert!(!reopened.schema_source().contains("Company"));
}

/// A second process deletes `feature` and creates it again while a claim of
/// it waits to load: the name now names another branch, and the claim is
/// refused on the branch identity it captured.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_refuses_a_branch_recreated_under_its_name() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    db.branch_create("feature").await.unwrap();

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::PUBLISH_LOAD_STATE);
    let claimer = Arc::clone(&db);
    let claim = tokio::spawn(async move { claimer.claim_branch_writer("feature").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_recreate", "feature")
        .await
        .unwrap();
    parked.release();

    let refused = claim
        .await
        .unwrap()
        .expect_err("the incarnation the claim captured is gone");
    assert!(
        matches!(
            refused.into_completion_evidence().0,
            OmniError::Manifest(manifest) if matches!(
                &manifest.details,
                Some(omnigraph::error::ManifestConflictDetails::ReadSetChanged { member, .. })
                    if member == "branch_identifier:feature"
            )
        ),
        "the refusal names the branch identity"
    );
    assert_eq!(db.claim_branch_writer("feature").await.unwrap(), 1);
}

/// A failed schema reload reports only what this call published. The first
/// claim raises the epoch. The same holder's next claim reads it.
/// contract: E4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_reports_a_landed_claim_when_its_schema_reload_fails() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let base = version_main(&db).await.unwrap();
    for evidence in [
        CompletionEvidence::PartlyPublished {
            step_unpublished: true,
        },
        CompletionEvidence::BeforeEffect,
    ] {
        let failure = catalog::SCHEMA_RELOAD_BEFORE_CONTRACT_READ.fail_once_at(1);
        let refused = db
            .claim_branch_writer("main")
            .await
            .expect_err("the reload after the claim fails");
        drop(failure);
        assert_eq!(refused.completion_evidence(), Some(evidence), "{refused}");
        assert_eq!(version_main(&db).await.unwrap(), base + 1);
        let listing = db.branch_list_detailed(&mut |_| true).await.unwrap();
        assert_eq!(
            (listing.details[0].writer_epoch, listing.details[0].held),
            (1, true)
        );
    }
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
}

/// What a process held on a deleted branch does not count on the branch
/// created again under its name, equal epochs included: its publish there is
/// refused as a process that holds nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_of_a_deleted_branch_does_not_count_on_its_successor() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    let people = count_rows(&db, "node:Person").await;
    db.branch_create("feature").await.unwrap();
    assert_eq!(db.claim_branch_writer("feature").await.unwrap(), 1);
    insert_person(&db, "feature", "first-life").await;

    second_process(&uri, "branch_recreate_and_claim", "feature")
        .await
        .unwrap();
    let refused = try_insert(&db, "feature", "second-life")
        .await
        .expect_err("the epoch held on the deleted branch is not this branch's");
    assert_eq!(writer_fenced(refused), (None, None, 1));
    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        helpers::count_rows_branch(&reader, "feature", "node:Person").await,
        people
    );
}

/// A claim whose acknowledgement is lost reads the version it attempted,
/// finds its own attempt there and answers the epoch: the process holds the
/// branch and its next write lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_settles_a_lost_acknowledgement_from_the_version_it_wrote() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let version = version_main(&db).await.unwrap();

    let claimed = {
        let _lost = catalog::PUBLISH_POST_MERGE_PRE_ACK.fail_once_at(1);
        db.claim_branch_writer("main").await
    };
    assert_eq!(claimed.unwrap(), 1);
    assert_eq!(version_main(&db).await.unwrap(), version + 1);
    insert_person(&db, "main", "after-the-lost-acknowledgement").await;
}

/// A claim that can read neither its acknowledgement nor the version it
/// attempted is in doubt and holds nothing; the next claim settles it by
/// landing above it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_in_doubt_is_settled_by_the_next_claim() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let unsettled = {
        let _lost = catalog::PUBLISH_POST_MERGE_PRE_ACK.fail_once_at(1);
        let _unread = catalog::PUBLISH_READ_BACK.fail_once_at(1);
        db.claim_branch_writer("main").await
    }
    .expect_err("neither the acknowledgement nor the version was read");
    assert!(unsettled.is_manifest_publish_in_doubt(), "{unsettled}");
    assert!(
        unsettled
            .to_string()
            .contains("writer epoch claim outcome is in doubt"),
        "{unsettled}"
    );

    let refused = try_insert(&db, "main", "unsettled")
        .await
        .expect_err("the claim landed and this process does not hold it");
    assert_eq!(writer_fenced(refused), (None, None, 1));
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 2);
    insert_person(&db, "main", "settled").await;
}

/// A merge of a claimed fork into its claimed branch keeps the branch's own
/// epoch: the owner's claim answers it and writes no version, and a process
/// that holds nothing is still refused there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_survives_a_merge_of_a_claimed_fork_into_its_branch() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    let people = count_rows(&db, "node:Person").await;
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
    db.branch_create("feature").await.unwrap();
    assert_eq!(db.claim_branch_writer("feature").await.unwrap(), 1);
    insert_person(&db, "feature", "merged-in").await;
    db.branch_merge("feature", "main").await.unwrap();

    let version = version_main(&db).await.unwrap();
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
    assert_eq!(version_main(&db).await.unwrap(), version);
    let refused = second_process(&uri, "load", &person_row("fenced-writer"))
        .await
        .expect_err("the branch is claimed and that process holds nothing");
    assert!(
        refused.contains("WriterFenced { held: None, read: None, current: 1 }"),
        "{refused}"
    );
    let names = collect_column_strings(&read_table(&db, "node:Person").await, "name");
    assert_eq!(names.len(), people + 1, "{names:?}");
    assert!(names.iter().any(|row| row == "merged-in"), "{names:?}");
}

/// A ref delete asserts no epoch: a process that holds nothing deletes a
/// branch another process claimed, and the branch created again under its
/// name is at epoch 0 and takes that process's write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_does_not_refuse_deleting_the_branch() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    let people = count_rows(&db, "node:Person").await;
    db.branch_create("feature").await.unwrap();
    second_process(&uri, "branch_claim", "feature=1")
        .await
        .unwrap();

    db.branch_delete("feature").await.unwrap();
    db.branch_create("feature").await.unwrap();
    insert_person(&db, "feature", "second-life").await;
    assert_eq!(
        helpers::count_rows_branch(&db, "feature", "node:Person").await,
        people + 1
    );
}

/// A merge publishes on its target: a process that holds nothing is refused
/// merging its own unclaimed fork into a branch another process claimed, and
/// that branch keeps the rows it held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_refuses_a_non_holders_merge_into_the_branch() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    second_process(&uri, "branch_claim", "main=1")
        .await
        .unwrap();
    insert_person(&db, "feature", "never-merged").await;
    let held = collect_column_strings(&read_table(&db, "node:Person").await, "name");

    let refused = db
        .branch_merge("feature", "main")
        .await
        .map(|_| ())
        .expect_err("a process holding nothing merged into a claimed branch");
    assert_eq!(writer_fenced(refused), (None, None, 1));
    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    let names = collect_column_strings(&read_table(&reader, "node:Person").await, "name");
    assert_eq!(names, held);
    assert!(!names.iter().any(|row| row == "never-merged"), "{names:?}");
}

/// Insert `name` on `main` and drop the write's future after its `__manifest`
/// commit is durable and before the publisher records it: the acknowledgement
/// is lost and the write is aborted while its read-back is parked.
async fn insert_dropped_after_its_commit(db: &Arc<Session>, name: &'static str) {
    let _lost = catalog::PUBLISH_POST_MERGE_PRE_ACK.fail_once_at(1);
    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::PUBLISH_READ_BACK);
    let owner = Arc::clone(db);
    let write = tokio::spawn(async move { try_insert(&owner, "main", name).await });
    parked.wait_until_reached().await;
    write.abort();
    parked.release();
    let dropped = write.await.expect_err("the write's future ran to its end");
    assert!(dropped.is_cancelled(), "{dropped}");
    assert!(!parked.timed_out(), "released, not timed out");
}

/// A write whose future is dropped after its commit landed is read by the
/// handle that wrote it, and that handle's next write lands, whether or not
/// the process holds the branch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_owner_reads_a_write_whose_future_was_dropped_after_its_commit() {
    for claim in [false, true] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let db = Arc::new(init_and_load(&dir).await);
        if claim {
            assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
        }
        let people = count_rows(&db, "node:Person").await;

        insert_dropped_after_its_commit(&db, "dropped-after-commit").await;
        let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
        assert_eq!(
            count_rows(&reader, "node:Person").await,
            people + 1,
            "claim={claim}: the dropped write committed"
        );

        assert_eq!(
            count_rows(&db, "node:Person").await,
            people + 1,
            "claim={claim}: the writing handle reads the write"
        );
        insert_person(&db, "main", "after-the-dropped-write").await;
        assert_eq!(count_rows(&db, "node:Person").await, people + 2);
    }
}

/// The handle that wrote a row in a write whose future was dropped after its
/// commit deletes that row, whether or not the process holds the branch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_owner_deletes_a_row_whose_write_future_was_dropped() {
    for claim in [false, true] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let db = Arc::new(init_and_load(&dir).await);
        if claim {
            assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
        }
        let people = count_rows(&db, "node:Person").await;

        insert_dropped_after_its_commit(&db, "dropped-after-commit").await;
        let deleted = db
            .mutate(
                "main",
                MUTATION_QUERIES,
                "remove_person",
                &mixed_params(&[("$name", "dropped-after-commit")], &[]),
            )
            .await
            .unwrap();
        assert_eq!(deleted.affected_nodes, 1, "claim={claim}");
        let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
        assert_eq!(
            count_rows(&reader, "node:Person").await,
            people,
            "claim={claim}: the row is gone from the store"
        );
    }
}

/// A second process claims `main` at `epoch` and writes `name` there.
async fn claim_and_write_in_a_second_process(uri: &str, epoch: u64, name: &str) {
    second_process(
        uri,
        "branch_claim_then_load",
        &format!("{epoch}={}", person_row(name)),
    )
    .await
    .unwrap();
}

/// A replaced owner reads from before the claim until a write of its own is
/// refused. Its delete of a row its successor wrote matches nothing in its
/// view and is fenced all the same: the row stays and the stale reads end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_replaced_owner_is_refused_a_delete_that_matches_nothing_in_its_view() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
    let people = count_rows(&db, "node:Person").await;
    claim_and_write_in_a_second_process(&uri, 2, "successor-row").await;
    assert_eq!(
        count_rows(&db, "node:Person").await,
        people,
        "a replaced owner reads from before the claim"
    );

    let refused = db
        .mutate(
            "main",
            MUTATION_QUERIES,
            "remove_person",
            &mixed_params(&[("$name", "successor-row")], &[]),
        )
        .await
        .map(|deleted| deleted.affected_nodes)
        .expect_err("a replaced owner's delete answered from its stale view");
    assert_eq!(writer_fenced(refused), (Some(1), None, 2));
    assert_eq!(
        count_rows(&db, "node:Person").await,
        people + 1,
        "the stale reads end with the refused delete"
    );
    let reader = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(count_rows(&reader, "node:Person").await, people + 1);
}

/// A replaced owner whose next claim stays in doubt holds no version from
/// before that claim: its handle probes from then on, and reads what a later
/// owner writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_in_doubt_withdraws_the_version_a_replaced_owner_held() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 1);
    let people = count_rows(&db, "node:Person").await;
    claim_and_write_in_a_second_process(&uri, 2, "successor-row").await;

    let unsettled = {
        let _lost = catalog::PUBLISH_POST_MERGE_PRE_ACK.fail_once_at(1);
        let _unread = catalog::PUBLISH_READ_BACK.fail_once_at(1);
        db.claim_branch_writer("main").await
    }
    .expect_err("neither the acknowledgement nor the version was read");
    assert!(unsettled.is_manifest_publish_in_doubt(), "{unsettled}");
    claim_and_write_in_a_second_process(&uri, 4, "later-row").await;
    assert_eq!(count_rows(&db, "node:Person").await, people + 2);
}

/// What a read of `feature` on `db` finds for the `Person` named `name`.
async fn people_named_on_feature(
    db: &Session,
    name: &str,
) -> std::result::Result<usize, OmniError> {
    db.query(
        ReadTarget::branch("feature"),
        TEST_QUERIES,
        "get_person",
        &params(&[("$name", name)]),
    )
    .await
    .map(|rows| rows.num_rows())
    .map_err(|error| error.into_completion_evidence().0)
}

/// After a process deletes a branch it holds, a handle bound to the branch
/// probes again: it reads the branch as gone and then the branch created
/// again, as it does when the process never claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_ends_when_its_process_deletes_the_branch() {
    for claim in [false, true] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let db = init_and_load(&dir).await;
        db.branch_create("feature").await.unwrap();
        db.sync_branch("feature").await.unwrap();
        if claim {
            assert_eq!(db.claim_branch_writer("feature").await.unwrap(), 1);
        }
        insert_person(&db, "feature", "first-life").await;

        let sibling = helpers::session(Omnigraph::open(&uri).await.unwrap());
        sibling.branch_delete("feature").await.unwrap();
        let gone = people_named_on_feature(&db, "first-life").await;
        assert!(
            matches!(gone, Err(OmniError::BranchNotFound { .. })),
            "claim={claim}: the bound handle read the deleted branch as {gone:?}"
        );
        sibling.branch_create("feature").await.unwrap();
        assert_eq!(
            people_named_on_feature(&db, "first-life").await.unwrap(),
            0,
            "claim={claim}: the branch created again holds no row of the deleted one"
        );
    }
}

/// Another process's delete of a branch asserts no epoch and reaches the owner
/// by no path but a probe, so a handle bound to the held branch serves the
/// deleted incarnation until a publish of its own loads the branch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_claim_owner_serves_a_bound_branch_deleted_under_it_until_its_next_write() {
    for recreated in [false, true] {
        let _scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let db = init_and_load(&dir).await;
        db.branch_create("feature").await.unwrap();
        db.sync_branch("feature").await.unwrap();
        assert_eq!(db.claim_branch_writer("feature").await.unwrap(), 1);
        insert_person(&db, "feature", "first-life").await;

        let action = if recreated {
            "branch_recreate"
        } else {
            "branch_delete"
        };
        second_process(&uri, action, "feature").await.unwrap();
        assert_eq!(
            people_named_on_feature(&db, "first-life").await.unwrap(),
            1,
            "recreated={recreated}: the owner reads the deleted incarnation"
        );

        let wrote = try_insert(&db, "feature", "next-write").await;
        let first_life = people_named_on_feature(&db, "first-life").await;
        if recreated {
            wrote.expect("the write lands on the branch created again, at epoch 0");
            assert!(
                matches!(first_life, Ok(0)),
                "the handle probes again after its write: {first_life:?}"
            );
            assert_eq!(people_named_on_feature(&db, "next-write").await.unwrap(), 1);
        } else {
            wrote.expect_err("the write finds the branch gone");
            assert!(
                matches!(first_life, Err(OmniError::BranchNotFound { .. })),
                "the handle probes again after its write: {first_life:?}"
            );
        }
    }
}

/// The native name main's rows hold for `logical` now, read fresh.
async fn native_name_now(uri: &str, logical: &str) -> Option<String> {
    let manifest = Dataset::open(&format!("{uri}/__manifest")).await.unwrap();
    helpers::native_ref_for(&manifest, logical).await
}

/// The live rows main holds now, main itself not counted.
async fn live_rows_now(uri: &str) -> usize {
    let manifest = Dataset::open(&format!("{uri}/__manifest")).await.unwrap();
    helpers::branch_rows(&manifest).await.live_count()
}

/// Whether the tree of `native` still has its versions directory.
fn tree_exists(dir: &tempfile::TempDir, native: &str) -> bool {
    dir.path()
        .join("__manifest/tree")
        .join(native)
        .join("_versions")
        .is_dir()
}

/// The history blocks written so far under `__history/blocks`.
fn history_blocks(dir: &tempfile::TempDir) -> usize {
    std::fs::read_dir(dir.path().join("__history/blocks"))
        .map(|entries| entries.count())
        .unwrap_or(0)
}

/// One `cleanup` run: the `__manifest` row's trees and entries removed, a
/// row the run reports only when it removed one of either.
async fn manifest_cleanup(db: &Session) -> (u64, u64) {
    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    rows.iter()
        .find(|row| row.type_key == "__manifest")
        .map_or((0, 0), |row| {
            (row.manifest_trees_removed, row.branch_entries_removed)
        })
}

/// Two creates of one name in two processes race on main's version: the one
/// whose row lands second reloads and refuses `branch_exists`, one live row
/// remains, and no tree is left for the collector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_two_creates_of_one_name_leave_one_live_branch() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_CONTROL_PRE_GATES);
    let creator = Arc::clone(&db);
    let create = tokio::spawn(async move { creator.branch_create("feature").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_create", "feature")
        .await
        .unwrap();
    parked.release();

    let refused = create
        .await
        .unwrap()
        .expect_err("the other process's row landed first");
    assert!(refused.to_string().contains("already exists"), "{refused}");
    assert_eq!(db.branch_list().await.unwrap(), vec!["main", "feature"]);
    assert_eq!(live_rows_now(&uri).await, 1, "one live row under the name");
    assert_eq!(count_rows_branch(&db, "feature", "node:Person").await, 4);
    assert_eq!(
        manifest_cleanup(&db).await,
        (0, 0),
        "the refused create wrote no tree"
    );
}

/// A write parked before its `__manifest` put while another process
/// tombstones the branch is refused `branch_deleted` when its put loses; its
/// staging is unreferenced and the collector reclaims it with the tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_write_parked_before_its_put_is_refused_by_a_second_process_delete() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    db.branch_create("feature").await.unwrap();
    db.sync_branch("feature").await.unwrap();
    let person_uri = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person_uri).await;

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::PUBLISH_PRE_MERGE);
    let writer = Arc::clone(&db);
    let write = tokio::spawn(async move { try_insert(&writer, "feature", "late").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_delete_tombstone_only", "feature")
        .await
        .unwrap();
    parked.release();

    let refused = write
        .await
        .unwrap()
        .expect_err("the tombstone landed below the parked put");
    assert!(refused.to_string().contains("was deleted"), "{refused}");
    assert_eq!(
        db.branch_list().await.unwrap(),
        vec!["main", "feature"],
        "the tombstoned branch lists until its retired row"
    );
    let stranded = &detached_versions(&person_uri).await - &before;
    assert_eq!(stranded.len(), 1, "the refused write left its staging");
    second_process(&uri, "branch_delete", "feature")
        .await
        .expect("the next delete finishes the tombstoned branch");
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);
    let sibling = helpers::session(Omnigraph::open(&uri).await.unwrap());
    assert_eq!(
        manifest_cleanup(&sibling).await,
        (1, 1),
        "the deleted branch's tree and its retired entry"
    );
    assert!(
        detached_versions(&person_uri).await.is_disjoint(&stranded),
        "the staging of a tombstoned chain is dead"
    );
}

/// A delete parked after its tombstone and before its retired row is finished
/// by another process's delete of the name: the parked one succeeds at the
/// retired row it finds, and the branch's history holds one block.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_delete_parked_after_its_tombstone_is_finished_by_a_second_process_delete() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    db.branch_create("feature").await.unwrap();
    insert_person(&db, "feature", "first-life").await;
    let blocks_before = history_blocks(&dir);

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_DELETE_POST_TOMBSTONE);
    let deleter = Arc::clone(&db);
    let delete = tokio::spawn(async move { deleter.branch_delete("feature").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_delete", "feature")
        .await
        .unwrap();
    parked.release();

    delete
        .await
        .unwrap()
        .expect("the retired row the other process published is this delete's");
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);
    assert_eq!(
        history_blocks(&dir),
        blocks_before + 1,
        "two settlements of one tombstoned head write one block"
    );
    assert_eq!(manifest_cleanup(&db).await, (1, 1));
}

/// A delete parked between resolving its row and its tombstone, while another
/// process deletes the branch and creates it again, is refused before effect:
/// the new lifetime keeps its row, carries no tombstone and still takes a write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_delete_parked_before_its_tombstone_leaves_a_recreated_branch_untouched() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    db.branch_create("feature").await.unwrap();
    let first = native_name_now(&uri, "feature")
        .await
        .expect("the first lifetime's row");

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_DELETE_PRE_TOMBSTONE);
    let deleter = Arc::clone(&db);
    let delete = tokio::spawn(async move { deleter.branch_delete("feature").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_recreate", "feature")
        .await
        .unwrap();
    let second = native_name_now(&uri, "feature")
        .await
        .expect("the second lifetime's row");
    assert_ne!(first, second);
    parked.release();

    let refused = delete
        .await
        .unwrap()
        .expect_err("a delete of the first lifetime ended the second");
    assert!(
        refused.to_string().contains("changed before retirement"),
        "{refused}"
    );
    assert_eq!(
        native_name_now(&uri, "feature").await.as_deref(),
        Some(second.as_str()),
        "the second lifetime's row is live"
    );
    let sibling = helpers::session(Omnigraph::open(&uri).await.unwrap());
    insert_person(&sibling, "feature", "second-life").await;
    assert_eq!(
        count_rows_branch(&sibling, "feature", "node:Person").await,
        5
    );
    assert_eq!(
        manifest_cleanup(&sibling).await,
        (1, 1),
        "the first lifetime's tree and its retired entry"
    );
    assert!(tree_exists(&dir, &second) && !tree_exists(&dir, &first));
}

/// A create parked between its row and its tree while another process
/// deletes the not-ready branch is refused as deleted at its probe of main;
/// the tree it wrote after the retirement is the collector's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_create_parked_before_its_tree_is_refused_by_a_delete_of_the_not_ready_branch() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_CREATE_POST_ROW);
    let creator = Arc::clone(&db);
    let create = tokio::spawn(async move { creator.branch_create("feature").await });
    parked.wait_until_reached().await;
    let native = native_name_now(&uri, "feature")
        .await
        .expect("the row landed before the park");
    second_process(&uri, "branch_delete", "feature")
        .await
        .unwrap();
    parked.release();

    let refused = create
        .await
        .unwrap()
        .expect_err("the row was retired under the create");
    assert!(refused.to_string().contains("deleted"), "{refused}");
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);
    assert!(tree_exists(&dir, &native), "the create wrote its tree");
    assert_eq!(
        manifest_cleanup(&db).await,
        (1, 1),
        "the tree no live row names and the retired entry"
    );
    assert!(!tree_exists(&dir, &native));
}

/// A create from a branch whose row publish is parked before its put, while
/// another process deletes that source, is refused as deleted when its reload
/// finds no live row for the source; `cleanup` reclaims the source's tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_create_from_a_source_deleted_under_it_is_refused_at_its_reload() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    db.branch_create("source").await.unwrap();
    insert_person(&db, "source", "on-source").await;
    let source_native = native_name_now(&uri, "source").await.unwrap();

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::PUBLISH_PRE_MERGE);
    let creator = Arc::clone(&db);
    let create = tokio::spawn(async move {
        creator
            .branch_create_from(ReadTarget::branch("source"), "child")
            .await
    });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_delete", "source")
        .await
        .unwrap();
    parked.release();

    let refused = create
        .await
        .unwrap()
        .expect_err("the source was retired below the parked put");
    assert!(refused.to_string().contains("deleted"), "{refused}");
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);
    assert_eq!(live_rows_now(&uri).await, 0);
    assert_eq!(
        manifest_cleanup(&db).await,
        (1, 1),
        "the source's tree and its retired entry"
    );
    assert!(!tree_exists(&dir, &source_native));
}

/// A not-ready child whose row names a deleted source keeps the source's tree
/// and its retired entry in `cleanup` until the child is deleted too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_not_ready_child_keeps_its_deleted_sources_tree() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    db.branch_create("source").await.unwrap();
    insert_person(&db, "source", "on-source").await;
    let source_native = native_name_now(&uri, "source").await.unwrap();
    {
        let _fp = catalog::BRANCH_CREATE_POST_ROW.fire_always();
        db.branch_create_from(ReadTarget::branch("source"), "child")
            .await
            .expect_err("the fault after the row leaves the child not ready");
    }
    second_process(&uri, "branch_delete", "source")
        .await
        .unwrap();

    assert_eq!(db.branch_list().await.unwrap(), vec!["main", "child"]);
    assert_eq!(
        manifest_cleanup(&db).await,
        (0, 0),
        "a not-ready row's fork point stays, with the source's retired entry"
    );
    assert!(tree_exists(&dir, &source_native));
    db.branch_delete("child").await.unwrap();
    assert_eq!(
        manifest_cleanup(&db).await,
        (1, 2),
        "the source's tree, and the entries of the source and of the child that never had a tree"
    );
    assert!(!tree_exists(&dir, &source_native));
    assert_eq!(live_rows_now(&uri).await, 0);
}

/// A not-ready row's fork point is a root: the pin main held when the row
/// landed survives `--keep 1` after main moves on, since a create still
/// writing its tree reads it; with the row retired the pin is swept.
#[tokio::test]
#[serial]
async fn branch_row_not_ready_branch_keeps_its_fork_point_a_root() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person_uri).await;
    insert_person(&db, "main", "Eve").await;
    let pinned_at_fork = staged_since(&person_uri, &before).await;
    {
        let _fp = catalog::BRANCH_CREATE_POST_ROW.fire_always();
        db.branch_create("feature")
            .await
            .expect_err("the fault after the row leaves the branch not ready");
    }
    insert_person(&db, "main", "Frank").await;

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert!(
        plan.roots.contains(&pinned_at_fork),
        "the not-ready row's fork point keeps the pin a root: {:?}",
        plan.roots
    );
    assert!(!plan.sweep.contains(&pinned_at_fork));
    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    assert!(
        detached_versions(&person_uri)
            .await
            .contains(&pinned_at_fork),
        "cleanup keeps the fork point's table version"
    );

    db.branch_delete("feature").await.unwrap();
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(
        plan.sweep.contains(&pinned_at_fork),
        "with the row retired the pin is swept: {:?}",
        plan.sweep
    );
}

/// The row of a historical fork is already visible while its tree is being
/// cloned. A release in that window protects the base the new branch will
/// select with another live branch, just as it would once the tree exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_not_ready_historical_fork_retains_its_selected_merge_base_issue_1589() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    insert_person(&db, "target", "target-only").await;
    insert_person(&db, "source", "first").await;
    let base = branch_head_commit_id(dir.path(), "source").await.unwrap();
    let fork_point = db
        .branch_merge("source", "target")
        .await
        .unwrap()
        .commit
        .unwrap();
    insert_person(&db, "source", "second").await;
    db.branch_merge("source", "target").await.unwrap();

    let create = helpers::session(Omnigraph::open(uri).await.unwrap());
    let row = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_CREATE_POST_ROW);
    let fork = tokio::spawn(async move {
        create
            .branch_create_from(
                ReadTarget::snapshot(SnapshotId::new(fork_point.graph_commit_id)),
                "fork",
            )
            .await
    });
    row.wait_until_reached().await;
    let collected = second_process(
        uri,
        "collector_advance_merge_source",
        r#"{"type":"Person","data":{"name":"third","age":3}}"#,
    )
    .await;
    row.release();
    collected.unwrap();
    fork.await.unwrap().unwrap();

    let reopened = helpers::session(Omnigraph::open(uri).await.unwrap());
    assert_eq!(
        reopened
            .merge_base("source", "fork")
            .await
            .unwrap()
            .merge_base
            .graph_commit_id,
        base
    );
    for result in [
        reopened.branch_merge_dry_run("source", "fork").await,
        reopened.branch_merge("source", "fork").await,
    ] {
        assert_eq!(result.unwrap().outcome, omnigraph::db::MergeOutcome::Merged);
    }
}

/// A claim of `main` landing between a delete's epoch read and its retired
/// row fences the retired row: the branch stays tombstoned with a live row
/// until the holder's delete finishes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_retired_row_is_fenced_by_a_claim_of_main_under_the_delete_issue_1774() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(init_and_load(&dir).await);
    db.branch_create("feature").await.unwrap();
    let native = native_name_now(&uri, "feature").await.unwrap();

    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_DELETE_POST_TOMBSTONE);
    let deleter = Arc::clone(&db);
    let delete = tokio::spawn(async move { deleter.branch_delete("feature").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_claim", "main=1")
        .await
        .unwrap();
    parked.release();

    let refused = delete
        .await
        .unwrap()
        .expect_err("the retired row asserts main's epoch");
    assert_eq!(
        refused.completion_evidence(),
        Some(CompletionEvidence::PartlyPublished {
            step_unpublished: false
        }),
        "the tombstone was published: {refused}"
    );
    let (_, _, current) = writer_fenced(refused);
    assert_eq!(current, 1, "the claim that landed under the delete");
    assert_eq!(db.branch_list().await.unwrap(), vec!["main", "feature"]);
    let read = helpers::snapshot_branch(&db, "feature").await.unwrap_err();
    assert!(read.to_string().contains("was deleted"), "{read}");
    let files = helpers::files_under(dir.path());
    let refused = db
        .cleanup_as(keep_one(), None)
        .await
        .expect_err("the deleter holds no claim on main");
    assert_eq!(
        refused.completion_evidence(),
        Some(CompletionEvidence::BeforeEffect)
    );
    assert_eq!(writer_fenced(refused), (None, None, 1));
    assert_eq!(helpers::files_under(dir.path()), files);

    assert_eq!(db.claim_branch_writer("main").await.unwrap(), 2);
    assert_eq!(
        manifest_cleanup(&db).await,
        (0, 0),
        "a tombstoned branch with a live row stops nothing and loses nothing"
    );
    assert!(tree_exists(&dir, &native));

    drop(parked);
    {
        let _fp = catalog::BRANCH_DELETE_POST_TOMBSTONE.fire_always();
        let again = db
            .branch_delete("feature")
            .await
            .expect_err("a fault after the tombstone is the delete's error");
        assert_eq!(
            again.completion_evidence(),
            None,
            "the tombstone that stands is the first delete's: {again}"
        );
    }
    db.branch_delete("feature").await.unwrap();
    assert_eq!(db.branch_list().await.unwrap(), vec!["main"]);
    assert_eq!(manifest_cleanup(&db).await, (1, 1));
    assert!(!tree_exists(&dir, &native));

    {
        let _fp = catalog::BRANCH_CREATE_POST_ROW.fire_always();
        db.branch_create("treeless")
            .await
            .expect_err("a fault before the tree leaves a row with no tree");
    }
    let parked = helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_DELETE_PRE_TOMBSTONE);
    let deleter = Arc::clone(&db);
    let delete = tokio::spawn(async move { deleter.branch_delete("treeless").await });
    parked.wait_until_reached().await;
    second_process(&uri, "branch_claim", "main=3")
        .await
        .unwrap();
    parked.release();

    let refused = delete
        .await
        .unwrap()
        .expect_err("the retired row asserts main's epoch");
    assert!(
        !matches!(
            refused.completion_evidence(),
            Some(CompletionEvidence::PartlyPublished { .. })
        ),
        "a row with no tree has no tombstone: {:?}, {refused}",
        refused.completion_evidence()
    );
    assert_eq!(writer_fenced(refused).2, 3);
    assert_eq!(db.branch_list().await.unwrap(), vec!["main", "treeless"]);
}

/// A grandchild's live row keeps its deleted parent's and grandparent's trees
/// through `cleanup`, since its data files live in them; once the grandchild
/// is deleted the three trees and the three retired entries go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn branch_row_cleanup_keeps_a_live_grandchilds_deleted_ancestors() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    db.branch_create("g").await.unwrap();
    insert_person(&db, "g", "on-g").await;
    db.branch_create_from(ReadTarget::branch("g"), "p")
        .await
        .unwrap();
    insert_person(&db, "p", "on-p").await;
    db.branch_create_from(ReadTarget::branch("p"), "c")
        .await
        .unwrap();
    let natives = [
        native_name_now(&uri, "g").await.unwrap(),
        native_name_now(&uri, "p").await.unwrap(),
        native_name_now(&uri, "c").await.unwrap(),
    ];

    db.branch_delete("p").await.unwrap();
    db.branch_delete("g").await.unwrap();
    assert_eq!(db.branch_list().await.unwrap(), vec!["main", "c"]);
    assert_eq!(count_rows_branch(&db, "c", "node:Person").await, 6);
    assert_eq!(
        manifest_cleanup(&db).await,
        (0, 0),
        "the trees a live row's data files live in stay"
    );
    assert!(natives.iter().all(|native| tree_exists(&dir, native)));
    insert_person(&db, "c", "on-c").await;
    assert_eq!(count_rows_branch(&db, "c", "node:Person").await, 7);

    db.branch_delete("c").await.unwrap();
    assert_eq!(manifest_cleanup(&db).await, (3, 3));
    assert!(natives.iter().all(|native| !tree_exists(&dir, native)));
}

/// A branch whose create or delete was interrupted moves with its graph in the state it
/// was in. At the new root a delete settles it.
async fn interrupted_branches_move_with_their_graph(source: &str, copy: &str) {
    let db = helpers::init_and_load_at(source, helpers::TEST_SCHEMA).await;
    {
        let _fp = catalog::BRANCH_CREATE_POST_ROW.fire_always();
        db.branch_create("no-ref").await.unwrap_err();
    }
    {
        let _fp = catalog::BRANCH_CREATE_POST_REF.fire_always();
        db.branch_create("no-tree").await.unwrap_err();
    }
    db.branch_create("retiring").await.unwrap();
    {
        let _fp = catalog::BRANCH_DELETE_POST_TOMBSTONE.fire_always();
        db.branch_delete("retiring").await.unwrap_err();
    }
    db.branch_create("ready").await.unwrap();
    drop(db);
    let states = async |uri: &str| {
        let db = Omnigraph::open(uri).await.unwrap();
        let listing = db.branch_list_detailed(&mut |_| true).await.unwrap();
        let state = |detail: &omnigraph::db::BranchDetail| {
            let head = detail
                .head
                .as_ref()
                .map(|head| head.graph_commit_id.clone());
            (detail.name.clone(), head, detail.retirement_pending)
        };
        listing.details.iter().map(state).collect::<Vec<_>>()
    };
    let before = states(source).await;
    let unfinished: Vec<_> = before
        .iter()
        .filter(|(_, head, _)| head.is_none())
        .map(|(name, _, pending)| (name.as_str(), *pending))
        .collect();
    assert_eq!(
        unfinished,
        [("no-ref", false), ("no-tree", false), ("retiring", true)]
    );

    helpers::moved_root::copy_root(source, copy).await;
    helpers::moved_root::empty_root(source).await;
    assert_eq!(states(copy).await, before);
    let db = Omnigraph::open(copy).await.unwrap();
    for name in ["no-ref", "no-tree", "retiring"] {
        db.branch_delete(name).await.unwrap();
    }
    assert_eq!(db.branch_list().await.unwrap(), ["main", "ready"]);
    assert_eq!(count_rows_branch(&db, "ready", "node:Person").await, 4);
}

#[tokio::test]
#[serial]
async fn interrupted_branches_move_with_their_graph_issue_1233() {
    let _scenario = FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    interrupted_branches_move_with_their_graph(&at("a.omni"), &at("b.omni")).await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn s3_interrupted_branches_move_with_their_graph_issue_1233() {
    let _scenario = FailScenario::setup();
    let Some(source) = helpers::s3_test_graph_uri("interrupted-move") else {
        eprintln!("skipping s3 move of interrupted branches: OMNIGRAPH_S3_TEST_BUCKET is not set");
        return;
    };
    interrupted_branches_move_with_their_graph(&source, &format!("{source}-moved")).await;
}
